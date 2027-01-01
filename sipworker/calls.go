package main

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/emiago/diago"
	"github.com/emiago/diago/media"
	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
)

type worker struct {
	network             *network
	codec               media.Codec
	holds               map[string]time.Time
	draining            bool
	ctx                 context.Context
	dg                  *diago.Diago
	capacity            int
	timeout, ring, idle time.Duration
	routes              map[string]route
	out                 chan event

	mu       sync.Mutex
	calls    map[string]*call
	stopping bool
	active   sync.WaitGroup
}

type call struct {
	id, route, parent string
	ctx               context.Context
	stop              context.CancelFunc
	status            int
	watchdog          *time.Timer
	decision          chan bool
	send              chan message
	audioSlots        chan struct{}
	detached          atomic.Bool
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
// may open a transfer leg. An explicit outbound identity can differ from
// the inbound route; static routes must still match.
func (w *worker) reserve(id, route, parent string) *call {
	if w.routes[route].ID == "" {
		return nil
	}
	return w.reserveVerified(id, route, parent, false)
}

func (w *worker) reserveVerified(id, route, parent string, explicit bool) *call {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopping || w.ctx.Err() != nil || w.calls[id] != nil {
		return nil
	}
	held := w.holds[id].After(time.Now())
	delete(w.holds, id)
	regular := w.heldSlots()
	for _, c := range w.calls {
		if c.parent == "" {
			regular++
		} else if parent != "" {
			return nil
		}
	}
	if parent != "" {
		p := w.calls[parent]
		if p == nil || (!explicit && p.route != route) || p.parent != "" || !p.connected || p.ctx.Err() != nil {
			return nil
		}
	} else if regular >= w.capacity || (w.draining && !held) {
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
	if c.watchdog != nil {
		c.watchdog.Stop()
	}
	delete(w.calls, c.id)
	for _, child := range w.calls {
		if child.parent == c.id {
			child.stop()
		}
	}
	w.mu.Unlock()
	w.emit(event{Op: "ended", ID: c.id, Reason: reason, Status: c.status})
	w.active.Done()
}

// The absolute cutoff is computed before starting the database operation.
// A delayed command must not grant a fresh lease.
func (w *worker) arm(c *call, until int64) bool {
	if until == 0 {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	left := time.Until(time.UnixMilli(until))
	if left <= 0 || left > 20*time.Second || w.calls[c.id] != c {
		c.stop()
		return false
	}
	if c.watchdog == nil {
		c.watchdog = time.AfterFunc(left, c.stop)
	} else if !c.watchdog.Reset(left) {
		c.stop()
		return false
	}
	return true
}

// Count only short-lived reservations while holding w.mu.
func (w *worker) heldSlots() int {
	now := time.Now()
	for id, deadline := range w.holds {
		if !deadline.After(now) {
			delete(w.holds, id)
		}
	}
	return len(w.holds)
}

func (w *worker) placement(m message) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch m.Op {
	case "release":
		delete(w.holds, m.ID)
	case "drain", "resume":
		w.draining = m.Op == "drain"
	case "hold":
		used := w.heldSlots()
		for _, c := range w.calls {
			if c.parent == "" {
				used++
			}
		}
		if w.draining || w.stopping || used >= w.capacity {
			return false
		}
		if w.holds == nil {
			w.holds = make(map[string]time.Time)
		}
		w.holds[m.ID] = time.Now().Add(5 * time.Second)
	}
	return true
}

func (w *worker) command(m message) {
	switch m.Op {
	case "hold", "release", "drain", "resume":
		op := "updated"
		if !w.placement(m) {
			op = "invalid"
		}
		w.emit(event{Op: op, ID: m.ID})
		return
	}
	if m.Op == "dial" {
		if !token.MatchString(m.ID) || !strings.HasPrefix(m.ID, "out-") || !number.MatchString(m.Number) || m.Port < 1 || m.Port > 65535 || m.RingMS < 0 || m.RingMS > 45000 || m.MaxSeconds < 0 || m.MaxSeconds > 900 {
			w.emit(event{Op: "ended", ID: m.ID, Reason: "invalid"})
			return
		}
		var c *call
		if r := m.Credentials; r != nil {
			if r.ID != m.Route || !token.MatchString(r.ID) || !number.MatchString(r.DID) || !token.MatchString(r.Login) || len(r.Password) < 1 || len(r.Password) > 256 || m.Until == 0 || (m.Parent != "" && m.MaxSeconds == 0) {
				w.emit(event{Op: "ended", ID: m.ID, Reason: "invalid"})
				return
			}
			c = w.reserveVerified(m.ID, m.Route, m.Parent, true)
		} else {
			c = w.reserve(m.ID, m.Route, m.Parent)
		}
		if c == nil {
			w.emit(event{Op: "ended", ID: m.ID, Reason: "capacity"})
			return
		}
		if !w.arm(c, m.Until) {
			w.finish(c, "expired")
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
	if !w.arm(c, m.Until) {
		return
	}
	switch m.Op {
	case "accept", "reject":
		select {
		case c.decision <- m.Op == "accept":
		default:
		}
	case "detach":
		c.detached.Store(true)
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
	c := w.reserveVerified("in-"+rand.Text(), r.ID, "", false)
	if c == nil {
		d.Respond(486, "Busy Here", nil)
		return
	}
	reason := "rejected"
	defer func() { w.finish(c, reason) }()
	if err := d.Ringing(); err != nil {
		return
	}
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
	s, err := w.listenMedia()
	if err != nil {
		d.Respond(503, "Unavailable", nil)
		return
	}
	m, err := s.negotiate(d.InviteRequest.Body(), false)
	if err != nil {
		s.Close()
		d.Respond(488, "Not Acceptable Here", nil)
		return
	}
	defer m.Close()
	if err := d.RespondSDP(s.LocalSDP(true)); err != nil {
		reason = "failed"
		return
	}
	reason = w.stream(c, d, m, id)
}

// Keep WaitAnswer reading INVITE finals independently of the CANCEL
// transaction. sipgo's built-in cancellation terminates both on a 481.
func cancelRequest(invite *sip.Request) *sip.Request {
	req := sip.NewRequest(sip.CANCEL, invite.Recipient)
	for _, h := range []sip.Header{invite.Via(), invite.From(), invite.To(), invite.CallID(), invite.CSeq()} {
		req.AppendHeader(sip.HeaderClone(h))
	}
	req.CSeq().MethodName = sip.CANCEL
	sip.CopyHeaders("Route", invite, req)
	req.SetSource(invite.Source())
	req.Laddr = invite.Laddr
	return req
}

func (w *worker) dial(c *call, msg message) string {
	r := w.routes[c.route]
	if msg.Credentials != nil {
		r = *msg.Credentials
	}
	if c.ctx.Err() != nil {
		return "canceled"
	}
	target := sip.Uri{Scheme: "sip", User: msg.Number, Host: w.network.Peer, Port: msg.Port}
	var opts diago.InviteClientOptions
	opts.WithCaller("", r.DID, w.network.Address)
	// sipgo's generated To omits the explicit destination port.
	opts.Headers = append(opts.Headers, &sip.ToHeader{Address: target})
	ctx, abort := context.WithCancelCause(context.Background())
	defer abort(nil)
	limit := w.ring
	if msg.RingMS > 0 {
		limit = min(limit, time.Duration(msg.RingMS)*time.Millisecond)
	}
	ring, stop := context.WithTimeout(c.ctx, limit)
	defer stop()
	d, err := w.dg.NewDialog(target, diago.NewDialogOptions{Transport: "udp"})
	if err != nil {
		return "failed"
	}
	defer d.Close()
	opts.Username, opts.Password = r.Login, r.Password
	provisional := make(chan *sip.Request, 1)
	opts.OnResponse = func(res *sip.Response) error {
		if res.IsProvisional() {
			select {
			case provisional <- cancelRequest(d.InviteRequest):
			default:
			}
		} else if !res.IsSuccess() {
			// Digest authentication replaces the INVITE transaction. A
			// previous 100 Trying no longer authorizes its CANCEL.
			select {
			case <-provisional:
			default:
			}
			if ring.Err() != nil {
				return &sipgo.ErrDialogResponse{Res: res}
			}
		}
		return nil
	}
	finished := make(chan struct{})
	unwatch := context.AfterFunc(ring, func() {
		defer close(finished)
		wait, done := context.WithTimeout(ctx, time.Second)
		defer done()
		select {
		case req := <-provisional:
			_, _ = d.UA.Client.Do(wait, req)
			<-wait.Done()
		case <-wait.Done():
		}
		abort(sipgo.WaitAnswerForceCancelErr)
	})
	s, err := w.listenMedia()
	if err != nil {
		return "capacity"
	}
	var m *diago.DialogMedia
	defer func() {
		if m == nil {
			s.Close()
		} else {
			m.Close()
		}
	}()
	// Own negotiation here: Diago.Invite allocates unfiltered sockets and
	// independently sends ACK/BYE on some (but not all) SDP errors.
	req := d.InviteRequest
	for _, header := range opts.Headers {
		req.AppendHeader(header)
	}
	req.AppendHeader(&d.UA.ContactHDR)
	req.AppendHeader(sip.NewHeader("Content-Type", "application/sdp"))
	req.SetBody(s.LocalSDP(false))
	req.From().Params.Add("tag", sip.GenerateTagN(16))
	err = d.DialogClientSession.Invite(ctx)
	if err == nil {
		err = d.DialogClientSession.WaitAnswer(ctx, sipgo.AnswerOptions{
			OnResponse: opts.OnResponse, Username: opts.Username, Password: opts.Password,
		})
	}
	if err == nil {
		m, err = s.negotiate(d.InviteResponse.Body(), true)
	}
	abort(nil)
	if !unwatch() {
		<-finished
	}
	// CANCEL and a final 200 can cross. A successful response still needs
	// an ACK and BYE, not another INVITE or a timeout retry.
	if d.InviteResponse != nil && d.InviteResponse.IsSuccess() {
		if msg.MaxSeconds > 0 {
			// Independent of lease renewals and the Python event loop.
			deadline := time.AfterFunc(time.Duration(msg.MaxSeconds)*time.Second, c.stop)
			defer deadline.Stop()
			c.status = 200
		}
		cleanup, done := context.WithTimeout(context.Background(), time.Second)
		defer done()
		if err != nil {
			if d.DialogClientSession.Ack(cleanup) != nil || d.Bye(cleanup) != nil {
				return "cleanup-failed"
			}
			if c.ctx.Err() != nil {
				return "canceled"
			}
			return "failed"
		}
		if d.Ack(cleanup) != nil {
			m.Close()
			return "cleanup-failed"
		}
	}
	if err != nil {
		var reply *sipgo.ErrDialogResponse
		if !errors.As(err, &reply) {
			return "unconfirmed-timeout"
		}
		c.status = reply.Res.StatusCode
		if c.ctx.Err() != nil {
			return "canceled"
		}
		if c.status == 486 || c.status == 600 {
			return "busy"
		}
		if c.status == 487 && ring.Err() != nil {
			return "timeout"
		}
		return "failed"
	}
	if ring.Err() != nil {
		cleanup, done := context.WithTimeout(context.Background(), time.Second)
		defer done()
		if d.Hangup(cleanup) != nil {
			return "cleanup-failed"
		}
		return "canceled"
	}
	return w.stream(c, d, m, d.InviteRequest.CallID().Value())
}
