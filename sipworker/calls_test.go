package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
)

func TestStalledOutput(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := worker{
		ctx: ctx, capacity: 2, calls: map[string]*call{},
		routes: map[string]route{"a": {ID: "a"}}, out: make(chan event, 256+3*audioWindow),
	}
	r, dst := io.Pipe()
	defer r.Close()
	deadline := time.AfterFunc(3*time.Second, func() {
		cancel()
		r.Close()
	})
	defer deadline.Stop()
	defer dst.Close()
	done := make(chan error, 1)
	go func() { done <- w.writeEvents(dst) }()
	calls := []*call{w.reserve("one", "a", ""), w.reserve("two", "a", "")}
	// The encoder cannot complete its first write until we start reading.
	for _, c := range calls {
		w.emit(event{Op: "connected", ID: c.id})
		for i := range 500 {
			w.emitAudio(c, []byte{byte(i)})
			if i == 250 {
				w.emit(event{Op: "digit", ID: c.id, Digit: "5"})
			}
		}
		if len(c.audioSlots) != audioWindow || c.ctx.Err() != nil {
			t.Fatal("audio overflow was not isolated")
		}
	}
	w.emit(event{Op: "barrier"})
	dec := json.NewDecoder(r)
	check := func(want event) {
		t.Helper()
		var got event
		if err := dec.Decode(&got); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("want %+v, got %+v: %v", want, got, err)
		}
	}
	for _, c := range calls {
		check(event{Op: "connected", ID: c.id})
		for i := range audioWindow {
			check(event{Op: "audio", ID: c.id, PCM: []byte{byte(i)}})
		}
		check(event{Op: "digit", ID: c.id, Digit: "5"})
	}
	check(event{Op: "barrier"})
	for _, c := range calls {
		w.emitAudio(c, []byte{99})
		w.emit(event{Op: "digit", ID: c.id, Digit: "#"})
		w.finish(c, "hangup")
		check(event{Op: "audio", ID: c.id, PCM: []byte{99}})
		check(event{Op: "digit", ID: c.id, Digit: "#"})
		check(event{Op: "ended", ID: c.id, Reason: "hangup"})
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("encoder did not stop")
	}
}

func TestShutdownReleasesBlockedControl(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	w := worker{ctx: ctx, out: make(chan event, 1)}
	w.emit(event{Op: "connected"})
	done := make(chan struct{})
	go func() {
		w.emit(event{Op: "ended"})
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("control blocked shutdown")
	}
}

func TestAudioBurstLeavesRoomForDigit(t *testing.T) {
	w := worker{
		ctx: context.Background(), capacity: 1, calls: map[string]*call{},
		routes: map[string]route{"a": {ID: "a"}}, out: make(chan event, 1),
	}
	c := w.reserve("one", "a", "")
	defer w.finish(c, "hangup")
	audio := message{Op: "audio", ID: c.id, PCM: make([]byte, 320)}
	for range 100 {
		w.command(audio)
	}
	w.command(message{Op: "digit", ID: c.id, Digit: "1"})
	w.command(audio)
	if c.ctx.Err() != nil || len(c.send) != cap(c.send) {
		t.Fatal("audio exhausted the digit slot or stopped the call")
	}
	for len(c.send) > 1 {
		if msg := <-c.send; msg.Op != "audio" {
			t.Fatal("digit overtook audio")
		}
	}
	if msg := <-c.send; msg.Digit != "1" {
		t.Fatal("digit lost")
	}
}

func TestTransferRequiresActiveOwner(t *testing.T) {
	w := worker{ctx: context.Background(), capacity: 1, calls: map[string]*call{}, routes: map[string]route{"a": {ID: "a"}, "b": {ID: "b"}}, out: make(chan event, 4)}
	p := w.reserve("original", "a", "")
	if p == nil || w.reserve("busy", "a", "") != nil || w.reserve("early", "a", p.id) != nil {
		t.Fatal("unexpected admission")
	}
	p.connected = true
	if w.reserve("wrong", "b", p.id) != nil || w.reserve("unknown", "a", "other") != nil {
		t.Fatal("invalid transfer owner")
	}
	child := w.reserve("child", "a", p.id)
	if child == nil || w.reserve("extra", "a", p.id) != nil {
		t.Fatal("expected only one transfer")
	}
	w.finish(p, "hangup")
	if child.ctx.Err() == nil {
		t.Fatal("orphaned transfer")
	}
	w.finish(child, "hangup")
	w.active.Wait()
	if len(w.calls) != 0 {
		t.Fatal("leaked slot")
	}
}

func TestExplicitTransferIdentity(t *testing.T) {
	w := worker{ctx: context.Background(), capacity: 1, calls: map[string]*call{}, out: make(chan event, 2)}
	p := w.reserveVerified("root", "inbound", "", true)
	if w.reserveVerified("early", "outbound", p.id, true) != nil {
		t.Fatal("parent not connected")
	}
	p.connected = true
	c := w.reserveVerified("child", "outbound", p.id, true)
	if c == nil || w.reserveVerified("second", "outbound", p.id, true) != nil {
		t.Fatal("expected only one explicit transfer")
	}
	w.finish(p, "remote")
	if c.ctx.Err() == nil {
		t.Fatal("child still active")
	}
	w.finish(c, "hangup")
}

func TestMediaDestinations(t *testing.T) {
	for body, valid := range map[string]bool{
		"c=IN IP4 127.0.0.1\r\nm=audio 6000 RTP/AVP 0 101":                   true,
		"c=IN IP4 192.0.2.1\r\nm=audio 6000 RTP/AVP 0":                       false,
		"c=IN IP4 127.0.0.1\r\nm=audio 65535 RTP/AVP 0":                      false,
		"c=IN IP4 127.0.0.1\r\nm=audio 5000 RTP/AVP 0\r\nc=IN IP4 192.0.2.1": false,
	} {
		if allowedSDP(body, fixture(t).network.MediaSources) != valid {
			t.Errorf("unexpected admission: %q", body)
		}
	}
}

func TestMissingAckBoundsRetransmit(t *testing.T) {
	tx := answerTx{deadline: time.Now().Add(-time.Second)}
	res := sip.NewResponse(200, "OK")
	if !errors.Is(tx.Respond(res), context.DeadlineExceeded) {
		t.Fatal("retried an expired answer")
	}
}
