package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"net"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
	"github.com/icholy/digest"
)

const host = "127.0.0.1"

var number = regexp.MustCompile(`^\+?[0-9]{1,15}$`)
var token = regexp.MustCompile("^[a-zA-Z0-9_-]{1,64}$")

type route struct {
	ID       string
	DID      string
	Login    string
	Password string
}
type challenge struct {
	uri, id  string
	deadline time.Time
}
type gate struct {
	network *network
	routes  map[string][]route
	timeout time.Duration
	proxy   bool
	mu      sync.Mutex
	issued  map[string]challenge
}

func (g *gate) filter(info sip.TransportReadProps, data []byte) ([]byte, error) {
	if info.LocalAddr.(*net.UDPAddr).IP.String() != g.network.Bind || !contains(g.network.SignalSources, info.RemoteAddr.(*net.UDPAddr).IP.String()) || !g.allowed(data) {
		return nil, nil
	}
	return data, nil
}

// The parsed URI normalizes ports. Check the original UDP request line and
// every To alias before sipgo creates a transaction or Diago allocates media.
func (g *gate) allowed(data []byte) bool {
	if len(data) >= int(sip.TransportBufferReadSize) {
		return false
	}
	head, body, ok := strings.Cut(string(data), "\r\n\r\n")
	if !ok {
		return false
	}
	lines := strings.Split(head, "\r\n")
	fields := strings.SplitN(lines[0], " ", 3)
	if len(fields) != 3 {
		return false
	}
	switch fields[0] {
	case "SIP/2.0":
	case "ACK", "BYE", "CANCEL", "INVITE":
		if fields[2] != "SIP/2.0" {
			return false
		}
	default:
		return false
	}
	to := 0
	for _, line := range lines[1:] {
		name, v, ok := strings.Cut(line, ":")
		if !ok || name == "" || strings.TrimSpace(name) != name || strings.ContainsAny(line, "\r\n\x00") {
			return false
		}
		switch strings.ToLower(name) {
		case "to", "t":
			to++
			if fields[0] == "INVITE" && strings.TrimSpace(v) != "<"+fields[1]+">" {
				return false
			}
		case "diversion", "history-info", "p-called-party-id", "route", "record-route", "refer-to", "replaces":
			return false
		}
	}
	if to != 1 {
		return false
	}
	if fields[0] == "INVITE" {
		g.mu.Lock()
		_, known := g.routes[fields[1]]
		g.mu.Unlock()
		if !known {
			return false
		}
	}
	msg, err := sip.ParseMessage(data)
	if err != nil || msg.Via() == nil || len(msg.GetHeaders("Via")) != 1 ||
		msg.From() == nil || msg.To() == nil || msg.CSeq() == nil || msg.CallID() == nil ||
		len(msg.GetHeaders("Content-Length")) != 1 || len(body) != len(msg.Body()) {
		return false
	}
	if fields[0] == "SIP/2.0" {
		if msg.Via().Host != g.network.Address {
			return false
		}
	} else if !contains(g.network.SignalSources, msg.Via().Host) {
		return false
	}
	if req, ok := msg.(*sip.Request); ok && req.Method == sip.INVITE {
		if req.Recipient.String() != fields[1] || !number.MatchString(req.From().Address.User) || req.Contact() == nil {
			return false
		}
	}
	if contacts := msg.GetHeaders("Contact"); len(contacts) > 0 {
		c, ok := contacts[0].(*sip.ContactHeader)
		if !ok {
			return false
		}
		if len(contacts) != 1 || !contains(g.network.SignalSources, c.Address.Host) || c.Address.Port < 0 || c.Address.Port > 65535 || c.Address.Scheme != "sip" || len(c.Address.Headers) > 0 {
			return false
		}
		for _, p := range c.Address.UriParams {
			if p.K != "transport" || p.V != "udp" {
				return false
			}
		}
	}
	// A 2xx establishes a dialog even with unusable SDP. The dialer
	// validates it before opening media and owns ACK/BYE on failure.
	return body == "" || fields[0] == "SIP/2.0" || allowedSDP(body, g.network.MediaSources)
}

func allowedSDP(body string, sources []netip.Prefix) bool {
	connections, streams := 0, 0
	for _, line := range strings.Split(body, "\r\n") {
		if strings.ContainsAny(line, "\n\r\x00") {
			return false
		}
		switch {
		case strings.HasPrefix(line, "c="):
			connections++
			if !strings.HasPrefix(line, "c=IN IP4 ") || !contains(sources, strings.TrimPrefix(line, "c=IN IP4 ")) {
				return false
			}
		case strings.HasPrefix(line, "m="):
			streams++
			f := strings.Fields(line)
			if len(f) < 4 || f[0] != "m=audio" || f[2] != "RTP/AVP" {
				return false
			}
			port, err := strconv.Atoi(f[1])
			if err != nil || port < 1 || port >= 65535 {
				return false
			}
		case strings.HasPrefix(line, "a=candidate:"), strings.HasPrefix(line, "a=rtcp:"):
			return false
		}
	}
	return connections == 1 && streams == 1
}

func profile(nonce string) *digest.Challenge {
	return &digest.Challenge{Realm: "dograh", Nonce: nonce, Algorithm: "MD5", QOP: []string{"auth"}}
}
func (g *gate) authenticate(req *sip.Request) (int, sip.Header) {
	uri := req.Recipient.String()
	g.mu.Lock()
	defer g.mu.Unlock()
	candidates, ok := g.routes[uri]
	if !ok || len(req.GetHeaders("To")) != 1 || req.To().Address.String() != uri || len(req.GetHeaders("Call-ID")) != 1 || len(req.GetHeaders("From")) != 1 {
		return 403, nil
	}
	id := req.CallID().Value()
	code, name, auth, other := 401, "WWW-Authenticate", "Authorization", "Proxy-Authorization"
	if g.proxy {
		code, name, auth, other = 407, "Proxy-Authenticate", other, auth
	}
	hs := req.GetHeaders(auth)
	if len(hs) > 1 || len(req.GetHeaders(other)) > 0 {
		return 403, nil
	}
	now := time.Now()
	for n, v := range g.issued {
		if !now.Before(v.deadline) {
			delete(g.issued, n)
		}
	}
	if len(hs) == 0 {
		if len(g.issued) >= 32 {
			return 503, nil
		}
		nonce := rand.Text()
		g.issued[nonce] = challenge{uri, id, now.Add(5 * time.Second)}

		return code, sip.NewHeader(name, profile(nonce).String())
	}
	c, err := digest.ParseCredentials(hs[0].Value())
	if err != nil || c.String() != hs[0].Value() {
		return 403, nil
	}
	ch, ok := g.issued[c.Nonce]
	delete(g.issued, c.Nonce)
	if !ok || ch.uri != uri || ch.id != id || c.Cnonce == "" {
		return 403, nil
	}
	var matches []route
	for _, r := range candidates {
		expected, err := digest.Digest(profile(c.Nonce), digest.Options{Method: "INVITE", URI: uri, Username: r.Login, Password: r.Password, Cnonce: c.Cnonce, Count: 1})
		// Intentionally accept only the offline peer's canonical Digest format.
		if err == nil && subtle.ConstantTimeCompare([]byte(hs[0].Value()), []byte(expected.String())) == 1 {
			matches = append(matches, r)
		}
	}
	if len(matches) != 1 || len(req.GetHeaders("X-Dograh-Verified")) != 0 {
		return 403, nil
	}
	req.RemoveHeader(auth)
	req.AppendHeader(sip.NewHeader("X-Dograh-Verified", matches[0].ID))
	return 0, nil
}

// sipgo waits for ACK inside Answer. Its retransmit loop restarts its
// time.After on each retry, so also bound retries at the transaction seam.
type answerTx struct {
	sip.ServerTransaction
	timeout  time.Duration
	deadline time.Time
}

func (tx *answerTx) Respond(res *sip.Response) error {
	if res.IsSuccess() {
		if tx.deadline.IsZero() {
			tx.deadline = time.Now().Add(tx.timeout)
		} else if time.Now().After(tx.deadline) {
			return context.DeadlineExceeded
		}
	}
	return tx.ServerTransaction.Respond(res)
}

func (g *gate) wrap(next sipgo.RequestHandler) sipgo.RequestHandler {
	return func(req *sip.Request, tx sip.ServerTransaction) {
		if req.Method == sip.INVITE {
			// The transaction can still read its request to generate 100 Trying.
			req = req.Clone()
			if code, h := g.authenticate(req); code != 0 {
				res := sip.NewResponseFromRequest(req, code, "Denied", nil)
				if h != nil {
					res.AppendHeader(h)
				}
				tx.Respond(res)
				return
			}
			tx = &answerTx{ServerTransaction: tx, timeout: g.timeout}
		}
		next(req, tx)
	}
}
