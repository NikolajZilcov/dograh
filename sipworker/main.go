// dograh-sip is a supervised SIP endpoint. Its only control
// interface is inherited stdin/stdout, one JSON object per line.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/emiago/diago"
	"github.com/emiago/diago/media"
	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
)

type settings struct {
	Network               *network
	Port                  int
	Codec                 string
	Capacity              int
	TimeoutMS             int
	RingMS, IdleMS, AckMS int
	Routes                []route
	Proxy                 bool
}

type message struct {
	Op          string
	ID          string
	Route       string
	Parent      string
	Number      string
	Port        int
	PCM         []byte
	Digit       string
	Credentials *route
	Routes      []route
	Until       int64
	RingMS      int
	MaxSeconds  int
	Bridged     bool
}

type event struct {
	slots  chan struct{}
	Op     string
	ID     string `json:",omitempty"`
	Route  string `json:",omitempty"`
	Number string `json:",omitempty"`
	CallID string `json:",omitempty"`
	Port   int    `json:",omitempty"`
	PCM    []byte `json:",omitempty"`
	Digit  string `json:",omitempty"`
	Status int    `json:",omitempty"`
	Reason string `json:",omitempty"`
}

type listener struct {
	net.PacketConn
	ready chan struct{}
	once  sync.Once
}

func (s *listener) ReadFrom(p []byte) (int, net.Addr, error) {
	s.once.Do(func() { close(s.ready) })
	return s.PacketConn.ReadFrom(p)
}

func configure(cfg settings, addr string) (*gate, map[string]route, media.Codec, error) {
	invalid := errors.New("invalid SIP settings")
	codec := media.CodecAudioUlaw
	if cfg.Codec == "pcma" {
		codec = media.CodecAudioAlaw
	} else if cfg.Codec != "pcmu" {
		return nil, nil, codec, invalid
	}
	if cfg.Capacity < 1 || cfg.Capacity > 32 || cfg.TimeoutMS < 300 || cfg.TimeoutMS > 60000 || len(cfg.Routes) > 64 {
		return nil, nil, codec, invalid
	}
	network, err := cfg.networking()
	if err != nil {
		return nil, nil, codec, err
	}
	g := &gate{network: network, timeout: time.Duration(cfg.TimeoutMS) * time.Millisecond, proxy: cfg.Proxy, routes: map[string][]route{}, issued: map[string]challenge{}}
	byID := map[string]route{}
	if cfg.AckMS > 0 {
		g.timeout = time.Duration(cfg.AckMS) * time.Millisecond
	}
	for _, r := range cfg.Routes {
		target := "sip:" + r.DID + "@" + addr
		if !token.MatchString(r.ID) || !number.MatchString(r.DID) || !token.MatchString(r.Login) || len(r.Password) < 1 || len(r.Password) > 256 ||
			byID[r.ID].ID != "" {
			return nil, nil, codec, invalid
		}
		g.routes[target] = append(g.routes[target], r)
		if strings.HasSuffix(target, ":5060") {
			g.routes[strings.TrimSuffix(target, ":5060")] = g.routes[target]
		}
		byID[r.ID] = r
	}
	return g, byID, codec, nil
}

func (w *worker) writeEvents(dst io.Writer) error {
	enc := json.NewEncoder(dst)
	for {
		select {
		case <-w.ctx.Done():
			return nil
		case e := <-w.out:
			if err := enc.Encode(e); err != nil {
				return err
			}
			if e.slots != nil {
				<-e.slots
			}
		}
	}
}

// sipgo's in-dialog request builders can bypass WithClientConnectionAddr.
// Pin the socket without replacing the remote Contact with the INVITE peer.
type boundRequester struct {
	ua    *sipgo.UserAgent
	local sip.Addr
}

func (b boundRequester) Request(ctx context.Context, req *sip.Request) (sip.ClientTransaction, error) {
	b.local.Copy(&req.Laddr)
	if req.IsAck() {
		return nil, b.ua.TransportLayer().WriteMsg(req)
	}
	return b.ua.TransactionLayer().Request(ctx, req)
}

func run() error {
	scan := bufio.NewScanner(os.Stdin)
	var cfg settings
	if !scan.Scan() || json.Unmarshal(scan.Bytes(), &cfg) != nil || cfg.Port < 0 || cfg.Port > 65535 {
		return errors.New("configuration required")
	}
	n, err := cfg.networking()
	if err != nil {
		return err
	}
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP(n.Bind), Port: cfg.Port})
	if err != nil {
		return err
	}
	defer conn.Close()
	addr := conn.LocalAddr().(*net.UDPAddr)
	advertised := (&net.UDPAddr{IP: net.ParseIP(n.Address), Port: addr.Port}).String()
	g, routes, codec, err := configure(cfg, advertised)
	if err != nil {
		return err
	}
	ua, err := sipgo.NewUA(sipgo.WithUserAgentTransportLayerOptions(sip.WithTransportLayerReadFilter(g.filter)))
	if err != nil {
		return err
	}
	defer ua.Close()
	srv, err := sipgo.NewServer(ua)
	if err != nil {
		return err
	}
	client, err := sipgo.NewClient(ua, sipgo.WithClientNAT(), sipgo.WithClientAddr(advertised))
	if err != nil {
		return err
	}
	client.TxRequester = boundRequester{ua, sip.Addr{IP: addr.IP, Port: addr.Port}}
	dg := diago.NewDiago(ua, diago.WithServer(srv), diago.WithClient(client),
		diago.WithTransport(diago.Transport{Transport: "udp", BindHost: n.Bind, BindPort: addr.Port, ExternalHost: n.Address, ExternalPort: addr.Port}),
		diago.WithMediaConfig(diago.MediaConfig{Codecs: []media.Codec{codec, media.CodecTelephoneEvent8000}}),
		diago.WithServerRequestMiddleware(g.wrap))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &worker{network: n, codec: codec, ctx: ctx, dg: dg, capacity: cfg.Capacity, timeout: time.Duration(cfg.TimeoutMS) * time.Millisecond,
		calls: map[string]*call{}, routes: routes, out: make(chan event, 256+(cfg.Capacity+1)*audioWindow)}
	w.ring, w.idle = w.timeout, w.timeout
	if cfg.RingMS > 0 {
		w.ring = time.Duration(cfg.RingMS) * time.Millisecond
	}
	if cfg.IdleMS > 0 {
		w.idle = time.Duration(cfg.IdleMS) * time.Millisecond
	}
	dg.HandleFunc(func(d *diago.DialogServerSession) {
		verified := d.InviteRequest.GetHeader("X-Dograh-Verified")
		if verified == nil {
			d.Respond(403, "Denied", nil)
			return
		}
		w.incoming(d, route{ID: verified.Value()})
	})
	sock := &listener{PacketConn: conn, ready: make(chan struct{})}
	go func() { srv.ServeUDP(sock); cancel() }()
	go func() {
		if w.writeEvents(os.Stdout) != nil {
			cancel()
		}
	}()
	select {
	case <-sock.ready:
	case <-ctx.Done():
		return errors.New("listener failed")
	}
	w.emit(event{Op: "ready", Port: addr.Port})
	go func() {
		defer cancel()
		for scan.Scan() {
			var msg message
			if json.Unmarshal(scan.Bytes(), &msg) != nil || msg.Op == "stop" {
				return
			}
			if msg.Op == "routes" {
				cfg.Routes = msg.Routes
				next, _, _, err := configure(cfg, advertised)
				if err != nil {
					w.emit(event{Op: "invalid", ID: msg.ID})
					continue
				}
				g.mu.Lock()
				g.routes = next.routes
				g.mu.Unlock()
				w.emit(event{Op: "updated", ID: msg.ID})
				continue
			}
			w.command(msg)
		}
	}()
	<-ctx.Done()
	// No Add after the shutdown barrier. Keep the listener for BYE responses.
	w.mu.Lock()
	w.stopping = true
	w.mu.Unlock()
	done := make(chan struct{})
	go func() { w.active.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-time.After(2 * time.Second):
		return errors.New("drain deadline")
	}
}

func main() {
	// Python owns group shutdown. EOF still stops an orphaned helper.
	signal.Ignore(syscall.SIGTERM, os.Interrupt)
	// The library logs entire SIP datagrams on parse failure, including credentials.
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	if run() != nil {
		os.Exit(1)
	}
}
