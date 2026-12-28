package main

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/emiago/diago"
	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
)

type worker struct {
	ctx      context.Context
	dg       *diago.Diago
	capacity int
	timeout  time.Duration
	routes   map[string]route
	out      chan event

	mu       sync.Mutex
	calls    map[string]*call
	stopping bool
	active   sync.WaitGroup
}

type call struct {
	id, route, parent string
	ctx               context.Context
	stop              context.CancelFunc
	decision          chan bool
	send              chan message
	audioSlots        chan struct{}
	connected         bool // protected by worker.mu
}

// Keep one FIFO so retained media never overtakes connected, digits or ended.
// Only PCM needs a per-call credit. Control can wait for stdout or shutdown.
const audioWindow = 8

func (w *worker) emit(e event) {
	select {
	case w.out <- e:
	case <-w.ctx.Done():
	}
}

func (w *worker) emitAudio(c *call, pcm []byte) {
	select {
	case c.audioSlots <- struct{}{}:
	default:
		return
	}
	select {
	case w.out <- event{Op: "audio", ID: c.id, PCM: pcm, slots: c.audioSlots}:
	default:
		<-c.audioSlots
	}
}

// Ordinary calls cannot consume the extra slot. Only an established owner
// on the same configuration may open a transfer leg.
func (w *worker) reserve(id, route, parent string) *call {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopping || w.ctx.Err() != nil || w.calls[id] != nil || w.routes[route].ID == "" {
		return nil
	}
	regular := 0
	for _, c := range w.calls {
		if c.parent == "" {
			regular++
		} else if parent != "" {
			return nil
		}
	}
	if parent != "" {
		p := w.calls[parent]
		if p == nil || p.route != route || p.parent != "" || !p.connected || p.ctx.Err() != nil {
			return nil
		}
	} else if regular >= w.capacity {
		return nil
	}
	ctx, cancel := context.WithCancel(w.ctx)
	c := &call{
		id: id, route: route, parent: parent, ctx: ctx, stop: cancel,
		decision: make(chan bool, 1), send: make(chan message, 17),
		audioSlots: make(chan struct{}, audioWindow),
	}
	w.calls[id] = c
	w.active.Add(1)
	return c
}

func (w *worker) finish(c *call, reason string) {
	c.stop()
	w.mu.Lock()
	delete(w.calls, c.id)
	for _, child := range w.calls {
		if child.parent == c.id {
			child.stop()
		}
	}
	w.mu.Unlock()
	w.emit(event{Op: "ended", ID: c.id, Reason: reason})
	w.active.Done()
}

func (w *worker) command(m message) {
	if m.Op == "dial" {
		if !token.MatchString(m.ID) || !strings.HasPrefix(m.ID, "out-") || !number.MatchString(m.Number) || m.Port < 1 || m.Port > 65535 {
			w.emit(event{Op: "ended", ID: m.ID, Reason: "invalid"})
			return
		}
		c := w.reserve(m.ID, m.Route, m.Parent)
		if c == nil {
			w.emit(event{Op: "ended", ID: m.ID, Reason: "busy"})
			return
		}
		go func() { w.finish(c, w.dial(c, m)) }()
		return
	}
	w.mu.Lock()
	c := w.calls[m.ID]
	w.mu.Unlock()
	if c == nil {
		return
	}
	switch m.Op {
	case "accept", "reject":
		select {
		case c.decision <- m.Op == "accept":
		default:
		}
	case "hangup":
		c.stop()
	case "audio", "digit":
		if m.Op == "audio" && len(m.PCM) != 320 || m.Op == "digit" && (len(m.Digit) != 1 || !strings.Contains("0123456789*#ABCD", m.Digit)) {
			c.stop()
			return
		}
		// The bridge waits for digit-sent before issuing another digit.
		// Leave room for it even if the RTP writer falls behind on speech.
		if m.Op == "audio" && len(c.send) >= cap(c.send)-1 {
			return
		}
		select {
		case c.send <- m:
		default:
			c.stop()
		}
	}
}

func (w *worker) incoming(d *diago.DialogServerSession, r route) {
	c := w.reserve("in-"+rand.Text(), r.ID, "")
	if c == nil {
		d.Respond(486, "Busy Here", nil)
		return
	}
	reason := "rejected"
	defer func() { w.finish(c, reason) }()
	id := d.InviteRequest.CallID().Value()
	w.emit(event{Op: "incoming", ID: c.id, Route: r.ID, Number: d.FromUser(), CallID: id})
	select {
	case ok := <-c.decision:
		if !ok {
			d.Respond(480, "Unavailable", nil)
			return
		}
	case <-d.Context().Done():
		return
	case <-c.ctx.Done():
		d.Respond(480, "Unavailable", nil)
		return
	case <-time.After(w.timeout):
		d.Respond(480, "Unavailable", nil)
		return
	}
	if c.ctx.Err() != nil || len(d.InviteRequest.Body()) == 0 {
		d.Respond(488, "Not Acceptable Here", nil)
		return
	}
	m, err := d.Answer(diago.AnswerOptions{})
	if m != nil {
		defer m.Close()
	}
	if err != nil {
		reason = "failed"
		return
	}
	reason = w.stream(c, d, m, id)
}

func (w *worker) dial(c *call, msg message) string {
	r := w.routes[c.route]
	target := sip.Uri{Scheme: "sip", User: msg.Number, Host: host, Port: msg.Port}
	var opts diago.InviteClientOptions
	opts.WithCaller("", r.DID, host)
	// sipgo's generated To omits the explicit destination port.
	opts.Headers = append(opts.Headers, &sip.ToHeader{Address: target})
	ctx, cancel := context.WithTimeoutCause(context.Background(), w.timeout, sipgo.WaitAnswerForceCancelErr)
	defer cancel()
	ctx, abort := context.WithCancelCause(ctx)
	stop := context.AfterFunc(c.ctx, func() { abort(sipgo.WaitAnswerForceCancelErr) })
	defer stop()
	d, m, err := w.dg.Invite(ctx, target, diago.InviteOptions{Transport: "udp", Headers: opts.Headers, Username: r.Login, Password: r.Password})
	if err != nil {
		var reply *sipgo.ErrDialogResponse
		if errors.As(err, &reply) && reply.Res.StatusCode == 486 {
			return "busy"
		}
		if ctx.Err() != nil {
			return "timeout"
		}
		return "failed"
	}
	defer d.Close()
	defer m.Close()
	return w.stream(c, d, m, d.InviteRequest.CallID().Value())
}
