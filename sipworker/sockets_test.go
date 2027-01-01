package main

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
)

func TestPlacementBarrier(t *testing.T) {
	w := worker{ctx: context.Background(), capacity: 1, calls: map[string]*call{}, out: make(chan event, 4)}
	if !w.placement(message{Op: "hold", ID: "out-a"}) || w.reserveVerified("in", "route", "", false) != nil {
		t.Fatal("inbound stole the held slot")
	}
	w.placement(message{Op: "drain"})
	p := w.reserveVerified("out-a", "route", "", true)
	if p == nil || w.placement(message{Op: "hold", ID: "out-b"}) {
		t.Fatal("unexpected placement during drain")
	}
	p.connected = true
	child := w.reserveVerified("out-child", "route", p.id, true)
	if child == nil {
		t.Fatal("lost transfer slot")
	}
	w.finish(child, "remote")
	w.finish(p, "remote")
	if w.reserveVerified("in", "route", "", false) != nil {
		t.Fatal("admitted while draining")
	}
	w.placement(message{Op: "resume"})
	w.holds["stale"] = time.Now().Add(-time.Second)
	if !w.placement(message{Op: "hold", ID: "next"}) {
		t.Fatal("leaked slot")
	}
}

func TestSourceBeforeSIP(t *testing.T) {
	g := fixture(t)
	data := packet(target, toLine(target), "127.0.0.1:5061", "test", 1, "")
	props := sip.TransportReadProps{
		LocalAddr:  &net.UDPAddr{IP: net.ParseIP(host)},
		RemoteAddr: &net.UDPAddr{IP: net.ParseIP("10.0.0.1")},
	}
	if got, _ := g.filter(props, data); got != nil {
		t.Fatal("trusted spoofed SIP headers")
	}
}

func TestPinnedPair(t *testing.T) {
	cfg, err := (settings{}).networking()
	if err != nil {
		t.Fatal(err)
	}
	w := worker{network: cfg}
	pair, err := w.listenMedia()
	if err != nil {
		t.Fatal(err)
	}
	defer pair.Close()
	cfg.Start, cfg.End = pair.Laddr.Port, pair.Laddr.Port+1
	if _, err := w.listenMedia(); err == nil {
		t.Fatal("reused busy pair")
	}
	sender := func() *net.UDPConn {
		conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP(host)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	peer, spoof := sender(), sender()
	for _, conn := range []*pinnedConn{pair.rtp, pair.rtcp} {
		conn.remote = netip.MustParseAddrPort(peer.LocalAddr().String())
		conn.SetReadDeadline(time.Now().Add(time.Second))
		for _, bad := range [][]byte{{0}, {128, 101, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 5, 128, 0, 160}} {
			spoof.WriteTo(bad, conn.LocalAddr())
		}
		peer.WriteTo([]byte("ok"), conn.LocalAddr())
		buf := make([]byte, 128)
		n, _, err := conn.ReadFrom(buf)
		if err != nil || string(buf[:n]) != "ok" {
			t.Fatal("packet from non-negotiated source")
		}
	}
}
