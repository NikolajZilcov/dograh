package main

import (
	"crypto/rand"
	"fmt"
	"github.com/emiago/sipgo/sip"
	"github.com/icholy/digest"
	"strings"
	"testing"
	"time"
)

const cli = "12025550199"
const target = "sip:1001@127.0.0.1:5060"
const other = "sip:1002@127.0.0.1:5060"

func fixture(t *testing.T) *gate {
	t.Helper()
	g, _, _, err := configure(settings{Capacity: 2, TimeoutMS: 1000, Codec: "pcmu", Routes: []route{
		{"a", "1001", "alice", "probe-a"}, {"b", "1002", "bob", "probe-b"},
	}}, "127.0.0.1:5060")
	if err != nil {
		t.Fatal(err)
	}
	return g
}
func packet(target, to, from, id string, seq int, extra string) []byte {
	return []byte(fmt.Sprintf("INVITE %s SIP/2.0\r\nVia: SIP/2.0/UDP %s;branch=z9hG4bK%s;rport\r\nFrom: <sip:%s@%s>;tag=test\r\n%sCall-ID: %s\r\nCSeq: %d INVITE\r\nContact: <sip:%s@%s>\r\nMax-Forwards: 1\r\n%sContent-Length: 0\r\n\r\n", target, from, rand.Text(), cli, from, to, id, seq, cli, from, extra))
}
func toLine(uri string) string { return "To: <" + uri + ">\r\n" }

func TestRawDestinations(t *testing.T) {
	g := fixture(t)
	u, v := target, other
	a, b := toLine(u), toLine(v)
	compact := "t: <" + v + ">\r\n"
	allowed := func(uri, headers string) bool {
		return g.allowed(packet(uri, headers, "127.0.0.1:5061", "test", 1, ""))
	}
	if !allowed(u, a) || !allowed(v, compact) {
		t.Fatal("expected valid destination")
	}
	for _, tc := range []struct{ name, target, headers string }{
		{"unknown", "sip:1003@127.0.0.1:5060", a},
		{"other-host", strings.Replace(u, host, "other.invalid", 1), a},
		{"other-port", u + "1", a},
		{"leading-zero-port", strings.Replace(u, host+":", host+":0", 1), a},
		{"parameter", u + ";transport=udp", a},
		{"escaped", strings.Replace(u, "1001", "%31001", 1), a},
		{"missing", u, ""}, {"conflicting", u, b},
		{"duplicate", u, a + b}, {"duplicate-same", u, a + a},
		{"compact", u, a + compact}, {"compact-first", u, compact + a},
		{"mixed-case", u, a + strings.ToUpper(b)},
		{"folded", u, a + " t: <" + v + ">\r\n"},
		{"diversion", u, a + "Diversion: <" + v + ">\r\n"},
	} {

		t.Run(tc.name, func(t *testing.T) {
			if allowed(tc.target, tc.headers) {
				t.Error("accepted ambiguous request")
			}
		})
	}
}
func TestDigest(t *testing.T) {
	for _, name := range []string{"valid-replay", "other-account", "wrong-secret", "wrong-uri", "changed-id", "moved-to-other-route", "expired", "duplicate-auth", "spoofed-from-only", "wrong-qop", "duplicate-field"} {
		t.Run(name, func(t *testing.T) {
			e := fixture(t)
			uri, id := target, rand.Text()
			check := func(seq, want int, h string) sip.Header {
				msg, err := sip.ParseMessage(packet(uri, toLine(uri), "127.0.0.1:5061", id, seq, h))
				if err != nil {
					t.Fatal(err)
				}
				req := msg.(*sip.Request)
				code, header := e.authenticate(req)
				if code != want {
					t.Fatalf("expected %d, received %d", want, code)
				}
				if code == 0 && req.GetHeader("Authorization") != nil {
					t.Fatal("credentials retained")
				}
				return header
			}
			header := check(1, 401, "")
			if name == "spoofed-from-only" {
				return
			}
			chal, err := digest.ParseChallenge(header.Value())
			if err != nil {
				t.Fatal(err)
			}
			if name == "changed-id" {
				id = rand.Text()
			}
			if name == "moved-to-other-route" {
				uri = other
			}
			r := e.routes[uri][0]
			if name == "other-account" {
				r = e.routes[other][0]
			}
			if name == "wrong-secret" {
				r.Password = "incorrect"
			}
			if name == "expired" {

				ch := e.issued[chal.Nonce]
				ch.deadline = time.Now().Add(-time.Second)
				e.issued[chal.Nonce] = ch

			}
			signed := uri
			if name == "wrong-uri" {
				signed = other
			}
			auth, err := digest.Digest(chal, digest.Options{URI: signed, Method: "INVITE", Username: r.Login, Password: r.Password})
			if err != nil {
				t.Fatal(err)
			}
			value := auth.String()
			if name == "duplicate-field" {
				value = strings.Replace(value, "Digest ", "Digest username=\"other\", ", 1)
			}
			if name == "wrong-qop" {
				value = strings.Replace(value, "qop=auth", "qop=auth-int", 1)
			}
			h := "Authorization: " + value + "\r\n"
			if name == "duplicate-auth" {
				h += h
			}
			if name == "valid-replay" {
				check(2, 0, h)
				check(3, 403, h)
			} else {
				check(2, 403, h)
			}
		})
	}
}
