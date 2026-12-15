package twime_test

import (
	"context"
	"encoding/binary"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/tonymontanov/go-moex/internal/sbe"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// Только для локального имитатора. Сохраняем порядок TCP в обе стороны,
// включая ответы, которые Session обрабатывает без вызова Handler.
type certWire struct {
	net.Conn
	mu      sync.Mutex
	pending [2][]byte
	frames  []certFrame
}

type certFrame struct {
	client bool
	frame  twime.Frame
}

func (w *certWire) dial(ctx context.Context, addr string) (net.Conn, error) {
	c, err := new(net.Dialer).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	w.Conn = c
	return w, nil
}

func (w *certWire) Read(p []byte) (int, error) {
	n, err := w.Conn.Read(p)
	w.mu.Lock()
	w.record(0, p[:n])
	w.mu.Unlock()
	return n, err
}

func (w *certWire) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.Conn.Write(p)
	w.record(1, p[:n])
	return n, err
}

func (w *certWire) record(direction int, p []byte) {
	b := append(w.pending[direction], p...)
	for len(b) >= sbe.HeaderSize {
		h, _ := sbe.DecodeHeader(b)
		size := sbe.HeaderSize + int(h.BlockLength)
		if size > len(b) {
			break
		}
		f := twime.Frame{Header: h, Body: append([]byte(nil), b[sbe.HeaderSize:size]...)}
		w.frames = append(w.frames, certFrame{direction == 1, f})
		b = b[size:]
	}
	w.pending[direction] = b
}

// Прикладные сообщения сверяем с командами и декодированными ответами
// репетиции. Служебные сообщения проверяем независимо по обоим направлениям.
func (w *certWire) verify(t *testing.T, expected []twime.Marshaler) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.pending[0])+len(w.pending[1]) != 0 || len(w.frames) < 4 {
		t.Fatal("incomplete TCP journal")
	}
	var start uint64
	var request twime.RetransmitRequest
	var remaining uint32
	var lines []string
	for i, item := range w.frames {
		f := item.frame
		var m twime.Marshaler
		var client bool
		le := binary.LittleEndian
		switch f.Template() {
		case twime.TemplateEstablish:
			if i != 0 || len(f.Body) != twime.BlockLengthEstablish {
				t.Fatal("invalid establish")
			}
			start = le.Uint64(f.Body)
			client = true
			m = twime.Establish{Timestamp: start, KeepaliveInterval: le.Uint32(f.Body[8:]), Credentials: "TEST"}
		case twime.TemplateEstablishmentAck:
			ack, e := f.EstablishmentAck()
			if i != 1 || e != nil || ack.RequestTimestamp != start || ack.NextSeqNo == 0 {
				t.Fatal("invalid ack")
			}
			m = ack
		case twime.TemplateSequence:
			q, e := f.Sequence()
			if e != nil || item.client != (q.NextSeqNo == twime.NullUint64) {
				t.Fatal("invalid heartbeat")
			}
			client = item.client
			m = q
		case twime.TemplateTerminate:
			client = i == len(w.frames)-2
			if !client && i != len(w.frames)-1 {
				t.Fatal("premature termination")
			}
			m = twime.Terminate{Code: twime.TerminationFinished}
		case twime.TemplateRetransmitRequest:
			if len(f.Body) != twime.BlockLengthRetransmitRequest || request.Count != 0 || remaining != 0 {
				t.Fatal("invalid request")
			}
			client = true
			request = twime.RetransmitRequest{Timestamp: le.Uint64(f.Body), FromSeqNo: le.Uint64(f.Body[8:]), Count: le.Uint32(f.Body[16:])}
			if request.Count == 0 || request.FromSeqNo == 0 {
				t.Fatal("empty request")
			}
			m = request
		case twime.TemplateRetransmission:
			r, e := f.Retransmission()
			if e != nil || request.Count == 0 || r.NextSeqNo != request.FromSeqNo || r.RequestTimestamp != request.Timestamp || r.Count != request.Count {
				t.Fatal("mismatched replay header")
			}
			remaining = r.Count
			request = twime.RetransmitRequest{}
			m = r
		default:
			if len(expected) == 0 {
				t.Fatal("unexpected message")
			}
			m, expected = expected[0], expected[1:]
			client = twime.IsTradingTemplate(m.Template())
			if remaining > 0 {
				if client || twime.IsSessionTemplate(f.Template()) {
					t.Fatal("invalid replay body")
				}
				remaining--
			}
		}
		if item.client != client {
			t.Fatalf("wrong direction at %d", i)
		}
		line, err := twime.CertificationLine(f, m)
		if err != nil || strings.Contains(line, "5000061") || strings.Contains(line, "TEST") {
			t.Fatalf("unsafe or malformed frame at %d", i)
		}
		lines = append(lines, line)
	}
	last := len(w.frames) - 1
	if w.frames[0].frame.Template() != twime.TemplateEstablish || w.frames[1].frame.Template() != twime.TemplateEstablishmentAck || w.frames[last-1].frame.Template() != twime.TemplateTerminate || w.frames[last].frame.Template() != twime.TemplateTerminate {
		t.Fatal("incomplete session boundaries")
	}
	if len(expected) != 0 || remaining != 0 || request.Count != 0 {
		t.Fatal("incomplete journal")
	}
	for _, line := range lines {
		t.Log(line)
	}
}
