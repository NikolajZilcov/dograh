package main

import (
	"context"
	"time"

	"github.com/emiago/diago"
	"github.com/emiago/diago/audio"
	"github.com/emiago/diago/media"
)

type dialog interface {
	Context() context.Context
	Hangup(context.Context) error
}

func writeDigit(writer interface{ WriteDTMF(rune) error }, packets *media.RTPPacketWriter, digit rune) error {
	if err := writer.WriteDTMF(digit); err != nil {
		return err
	}
	// Diago sends seven 20 ms packets with a fixed timestamp,
	// including two redundant end packets (40 ms inter-digit gap).
	packets.DelayTimestamp(7 * 160)
	return nil
}

func (w *worker) stream(c *call, d dialog, m *diago.DialogMedia, id string) (reason string) {
	defer func() {
		if d.Context().Err() != nil {
			reason = "remote"
		} else {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			// A transfer's reservation can only be released on confirmed teardown.
			if err := d.Hangup(ctx); err != nil && (c.parent != "" || reason == "hangup") {
				reason = "cleanup-failed"
			}
		}
	}()
	ms := m.MediaSession()
	codec, ok := media.CodecAudioFromList(ms.CommonCodecs())
	if !ok || ms.Laddr.IP.String() != w.network.Bind || !contains(w.network.MediaSources, ms.Raddr.IP.String()) || ms.Raddr.Port < 1 || ms.Raddr.Port >= 65535 {
		return "invalid-media"
	}
	reader, err := m.AudioReaderDTMF()
	if err != nil {
		return "no-dtmf"
	}
	writer, err := m.AudioWriterDTMF()
	if err != nil {
		return "no-dtmf"
	}
	decoder, err := audio.NewPCMDecoder(codec.PayloadType)
	if err != nil {
		return "codec"
	}
	encoder, err := audio.NewPCMEncoder(codec.PayloadType)
	if err != nil {
		return "codec"
	}
	w.mu.Lock()
	c.connected = true
	w.mu.Unlock()
	w.emit(event{Op: "connected", ID: c.id, CallID: id, Port: ms.Laddr.Port})

	activity := make(chan struct{}, 1)
	done := make(chan struct{})
	reader.OnDTMF(func(key rune) error {
		select {
		case activity <- struct{}{}:
		default:
		}
		w.emit(event{Op: "digit", ID: c.id, Digit: string(key)})
		return nil
	})
	go func() {
		defer close(done)
		packet := make([]byte, 2048)
		for c.ctx.Err() == nil {
			n, err := reader.Read(packet)
			if err != nil {
				return
			}
			if m.RTPPacketReader.PacketHeader.PayloadType != codec.PayloadType {
				continue
			}
			if n != 160 {
				return
			}
			pcm := make([]byte, 320)
			size, err := decoder.DecoderTo(pcm, packet[:n])
			if err != nil || size != len(pcm) {
				return
			}
			w.emitAudio(c, pcm)
			select {
			case activity <- struct{}{}:
			default:
			}
		}
	}()
	defer func() {
		c.stop()
		m.Close()
		<-done
	}()
	idle := time.NewTimer(w.idle)
	defer idle.Stop()
	encoded := make([]byte, 160)
	for {
		select {
		case <-c.ctx.Done():
			return "hangup"
		case <-d.Context().Done():
			return "remote"
		case <-done:
			if c.ctx.Err() != nil {
				return "hangup"
			}
			return "closed"
		case <-idle.C:
			return "missing-rtp"
		case <-activity:
			idle.Reset(w.idle)
		case msg := <-c.send:
			if c.detached.Load() && !msg.Bridged {
				if msg.Op == "digit" {
					w.emit(event{Op: "digit-sent", ID: c.id})
				}
				continue
			}
			if msg.Op == "digit" {
				if writeDigit(writer, m.RTPPacketWriter, rune(msg.Digit[0])) != nil {
					return "write"
				}
				w.emit(event{Op: "digit-sent", ID: c.id})
				continue
			}
			n, err := encoder.EncoderTo(encoded, msg.PCM)
			if err != nil || n != len(encoded) {
				return "codec"
			}
			if _, err = writer.Write(encoded); err != nil {
				return "write"
			}
		}
	}
}
