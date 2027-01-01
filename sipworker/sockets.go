package main

import (
	"errors"
	"net"
	"net/netip"

	"github.com/emiago/diago"
	"github.com/emiago/diago/media"
)

type network struct {
	Bind, Address, Media, Peer  string
	SignalSources, MediaSources []netip.Prefix
	Start, End                  int
}

func (cfg settings) networking() (*network, error) {
	if cfg.Network == nil {
		local := []netip.Prefix{netip.MustParsePrefix(host + "/32")}
		return &network{host, host, host, host, local, local, 20000, 20999}, nil
	}
	n := cfg.Network
	invalid := errors.New("invalid network")
	for _, addr := range []string{n.Bind, n.Address, n.Media, n.Peer} {
		ip, err := netip.ParseAddr(addr)
		if err != nil || !ip.Is4() || !ip.IsGlobalUnicast() {
			return nil, invalid
		}
	}
	for _, sources := range [][]netip.Prefix{n.SignalSources, n.MediaSources} {
		if len(sources) == 0 {
			return nil, invalid
		}
		for _, prefix := range sources {
			if !prefix.Addr().Is4() || prefix.Bits() < 8 {
				return nil, invalid
			}
		}
	}
	if !contains(n.SignalSources, n.Peer) || cfg.Port < 1 || n.Start < 1024 || n.End > 65535 ||
		n.Start%2 != 0 || n.End%2 != 1 || n.End-n.Start+1 < 2*(cfg.Capacity+1) ||
		(cfg.Port >= n.Start && cfg.Port <= n.End) {
		return nil, invalid
	}
	return n, nil
}

func contains(sources []netip.Prefix, host string) bool {
	addr, err := netip.ParseAddr(host)
	if err != nil || !addr.Is4() {
		return false
	}
	for _, prefix := range sources {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

// Both RTP and RTCP readers are started only after negotiation. Pin the
// source before even malformed packets reach the library's decoders.
type pinnedConn struct {
	net.PacketConn
	remote netip.AddrPort
}

func (c *pinnedConn) ReadFrom(buf []byte) (int, net.Addr, error) {
	for {
		n, addr, err := c.PacketConn.ReadFrom(buf)
		if err != nil {
			return 0, nil, err
		}
		udp := addr.(*net.UDPAddr)
		if udp.AddrPort().Addr().Unmap() == c.remote.Addr() && udp.Port == int(c.remote.Port()) {
			return n, addr, nil
		}
	}
}

type sockets struct {
	*media.MediaSession
	rtp, rtcp *pinnedConn
	sources   []netip.Prefix
}

func (w *worker) listenMedia() (*sockets, error) {
	n := w.network
	addr := net.UDPAddr{IP: net.ParseIP(n.Bind)}
	for port := n.Start; port < n.End; port += 2 {
		addr.Port = port
		rtp, err := net.ListenUDP("udp4", &addr)
		if err != nil {
			continue
		}
		addr.Port++
		rtcp, err := net.ListenUDP("udp4", &addr)
		if err != nil {
			rtp.Close()
			continue
		}
		ms := &media.MediaSession{
			Codecs:     []media.Codec{w.codec, media.CodecTelephoneEvent8000},
			ExternalIP: net.ParseIP(n.Media),
		}
		s := &sockets{ms, &pinnedConn{PacketConn: rtp}, &pinnedConn{PacketConn: rtcp}, n.MediaSources}
		ms.InitWithListeners(s.rtp, s.rtcp, &net.UDPAddr{})
		// Diago initializes Laddr from the second (RTCP) listener.
		ms.Laddr = *rtp.LocalAddr().(*net.UDPAddr)
		return s, nil
	}
	return nil, errors.New("no available RTP pair")
}

func (s *sockets) negotiate(body []byte, answer bool) (*diago.DialogMedia, error) {
	if !allowedSDP(string(body), s.sources) || s.RemoteSDP(body, answer) != nil ||
		!contains(s.sources, s.Raddr.IP.String()) || s.Raddr.Port < 1 || s.Raddr.Port >= 65535 {
		return nil, errors.New("invalid remote SDP")
	}
	addr := s.Raddr.AddrPort().Addr().Unmap()
	s.rtp.remote = netip.AddrPortFrom(addr, uint16(s.Raddr.Port))
	s.rtcp.remote = netip.AddrPortFrom(addr, uint16(s.Raddr.Port+1))
	session := media.NewRTPSession(s.MediaSession)
	m := &diago.DialogMedia{}
	m.InitMediaSession(s.MediaSession, media.NewRTPPacketReaderSession(session), media.NewRTPPacketWriterSession(session))
	m.OnClose(session.MonitorClose)
	if err := session.MonitorBackground(); err != nil {
		m.Close()
		return nil, err
	}
	return m, nil
}
