package main

import (
	"testing"

	"github.com/emiago/diago/media"
	"github.com/pion/rtp"
)

type capture struct{ events []uint32 }

func (c *capture) WriteRTP(p *rtp.Packet) error {
	if p.Marker {
		c.events = append(c.events, p.Timestamp)
	}
	return nil
}

func TestRepeatedDigitsAdvanceRTPClock(t *testing.T) {
	dst := &capture{}
	packets := media.NewRTPPacketWriter(dst, media.CodecAudioUlaw)
	writer := media.NewRTPDTMFWriter(media.CodecTelephoneEvent8000, packets, packets)
	for _, digit := range "5500#" {
		if err := writeDigit(writer, packets, digit); err != nil {
			t.Fatal(err)
		}
	}
	if len(dst.events) != 5 {
		t.Fatal(dst.events)
	}
	for i, stamp := range dst.events[1:] {
		if stamp-dst.events[i] != 1120 {
			t.Fatal(dst.events)
		}
	}
}
