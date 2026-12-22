package twime_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/moexmet"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func historyEvent(seq uint64) twime.SystemEvent {
	return twime.SystemEvent{EventID: int64(seq), TradingSessionID: 12, TradSesEvent: twime.TradSesEventSessionDataReady}
}

func TestHistoryCoverage(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		server, expected, confirmed uint64
		limit                       int
		ok                          bool
	}{
		{"999", 1000, 1000, 0, 0, true},
		{"1000", 1001, 1001, 0, 0, true},
		{"1001", 1002, 1002, 0, 0, false},
		{"1001-checkpoint", 1002, 1002, 2, 0, true},
		{"checkpoint-too-old", 1003, 1003, 2, 2000, false},
		{"small-limit", 15, 15, 4, 10, false},
		{"empty-certification", 1, 0, 0, 0, false},
		{"empty-checkpoint", 1, 1, 1, 0, true},
		{"caught-up", 1002, 1002, 1002, 0, true},
		{"changed", 14, 13, 3, 0, false},
		{"reset", 1, 13, 3, 0, false},
		{"large-cursor", 1<<32 + 20, 1<<32 + 20, 1<<32 + 8, 0, true},
		{"truncated-count", 1<<32 + 2, 1<<32 + 2, 1, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, cfg := recoveryPipe(t, 0)
			cfg.Journal, cfg.MaxRecoverMessages = twime.NewGuardedJournal(io.Discard), tc.limit
			g.SetKeepalive(60000)
			first := max(tc.confirmed, 1)
			if tc.ok {
				g.SetNextSeq(first)
				for i := first; i < tc.server; i++ {
					g.Record(historyEvent(i))
				}
			} else {
				g.SetNextSeq(tc.server)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var h twime.History
			var err error
			if tc.confirmed == 0 {
				h, err = twime.ReadHistory(ctx, cfg, tc.expected, false)
			} else {
				h, err = twime.ReadHistoryFrom(ctx, cfg, tc.expected, tc.confirmed)
			}
			g.Expect(twime.TemplateEstablish, time.Second)
			if !tc.ok {
				if !errors.Is(err, twime.ErrRecovery) || h.Next != 0 || len(h.Hashes) != 0 {
					t.Fatalf("unsafe result: next=%d count=%d err=%v", h.Next, len(h.Hashes), err)
				}
			} else {
				if err != nil || h.First != first || h.Next != tc.server || h.ServerNext != tc.server || h.ConfirmedNext != tc.confirmed ||
					uint64(len(h.Hashes)) != tc.server-first || h.SystemEvents != len(h.Hashes) {
					t.Fatalf("range [%d,%d) server=%d confirmed=%d count=%d err=%v", h.First, h.Next, h.ServerNext, h.ConfirmedNext, len(h.Hashes), err)
				}
				for i, got := range h.Hashes {
					if got != sha256.Sum256(historyEvent(first+uint64(i)).Append(nil)) {
						t.Fatalf("wrong bytes at %d", first+uint64(i))
					}
				}
				for pos := first; pos < tc.server; {
					req := g.Expect(twime.TemplateRetransmitRequest, time.Second)
					from := binary.LittleEndian.Uint64(req.Body[8:])
					count := binary.LittleEndian.Uint32(req.Body[16:])
					if from != pos || uint64(count) != min(10, tc.server-pos) {
						t.Fatalf("expected block at %d, got %d + %d", pos, from, count)
					}
					pos += uint64(count)
				}
			}
			g.Expect(twime.TemplateTerminate, time.Second)
			if len(g.Inbound()) != 0 {
				t.Fatal("extra request")
			}
		})
	}
}

func TestHistoryInterrupt(t *testing.T) {
	for _, mode := range []string{"disconnect", "advance", "reset", "reject", "extra"} {
		t.Run(mode, func(t *testing.T) {
			g, cfg := recoveryPipe(t, 0)
			cfg.Journal = twime.NewGuardedJournal(io.Discard)
			for i := uint64(1); i <= 21; i++ {
				g.Record(historyEvent(i))
			}
			g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
				if f.Template() != twime.TemplateRetransmitRequest || binary.LittleEndian.Uint64(f.Body[8:]) != 12 {
					return false
				}
				b := twime.Retransmission{RequestTimestamp: binary.LittleEndian.Uint64(f.Body), NextSeqNo: 12, Count: 10}.Append(nil)
				for i := uint64(12); i < 17; i++ {
					b = historyEvent(i).Append(b)
				}
				switch mode {
				case "disconnect":
					g.Write(b)
					g.Drop()
					return true
				case "advance":
					b = twime.Sequence{NextSeqNo: 23}.Append(b)
				case "reset":
					b = twime.Sequence{NextSeqNo: 1}.Append(b)
				case "reject":
					b = twime.BusinessMessageReject{ClOrdID: 1}.Append(b)
				}
				for i := uint64(17); i < 22; i++ {
					b = historyEvent(i).Append(b)
				}
				if mode == "extra" {
					b = historyEvent(22).Append(b)
				}
				g.Write(b)
				return true
			})
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			h, err := twime.ReadHistoryFrom(ctx, cfg, 22, 2)
			if err == nil || ctx.Err() != nil || h.First != 0 || h.Next != 0 || len(h.Hashes) != 0 {
				t.Fatal("partial history or stalled reader", h.Next, err)
			}
			g.Expect(twime.TemplateEstablish, time.Second)
			for _, pos := range []uint64{2, 12} {
				f := g.Expect(twime.TemplateRetransmitRequest, time.Second)
				if binary.LittleEndian.Uint64(f.Body[8:]) != pos {
					t.Fatal("wrong recovery block")
				}
			}
			for len(g.Inbound()) > 0 {
				if (<-g.Inbound()).Template() == twime.TemplateRetransmitRequest {
					t.Fatal("reader followed a moving server cursor")
				}
			}
		})
	}
}

func TestRecoveryServerFence(t *testing.T) {
	g, cfg := recoveryPipe(t, 5)
	g.SetNextSeq(9)
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() != twime.TemplateRetransmitRequest {
			return false
		}
		b := twime.Retransmission{RequestTimestamp: binary.LittleEndian.Uint64(f.Body), NextSeqNo: 5, Count: 4}.Append(nil)
		g.Write(historyEvent(6).Append(historyEvent(5).Append(b)))
		g.Drop()
		return true
	})
	s, frames := dialTest(t, g, cfg)
	select {
	case <-s.Done():
	case <-time.After(time.Second):
		t.Fatal("no disconnect")
	}
	p, server, active := s.SequenceState()
	if s.Err() == nil || active || server != 9 || p.Applied != 6 || s.NextSeqNo() != 7 {
		t.Fatal(p, server, s.Err())
	}
	for i := uint64(5); i < 7; i++ {
		if f := frames.next(t, time.Second); !f.Retransmitted || f.SeqNo != i {
			t.Fatal("wrong prefix", f.SeqNo)
		}
	}
	for _, next := range []uint64{8, 9} {
		g, cfg = recoveryPipe(t, p.Applied+1)
		cfg.PreviousServerNext = server
		g.SetNextSeq(7)
		for i := uint64(7); i < next; i++ {
			g.Record(historyEvent(i))
		}
		if next < server {
			reset, err := twime.Dial(t.Context(), cfg)
			if reset != nil || !errors.Is(err, twime.ErrRecovery) {
				t.Fatal("accepted reset inside the unfinished interval", err)
			}
			g.Expect(twime.TemplateEstablish, time.Second)
			if len(g.Inbound()) != 0 {
				t.Fatal("replayed across reset")
			}
			continue
		}
		resumed, more := dialTest(t, g, cfg)
		for i := uint64(7); i < next; i++ {
			if f := more.next(t, time.Second); !f.Retransmitted || f.SeqNo != i {
				t.Fatal("wrong suffix", f.SeqNo)
			}
		}
		select {
		case <-resumed.Recovered():
		case <-time.After(time.Second):
			t.Fatal("incomplete replay")
		}
		if resumed.Err() != nil || resumed.Progress().Applied != 8 {
			t.Fatal(resumed.Progress(), resumed.Err())
		}
	}
}

func TestRecoveryReplayScope(t *testing.T) {
	g, cfg := recoveryPipe(t, 0)
	cfg.MaxRecoverMessages = 2000
	g.SetNextSeq(1000)
	g.Record(historyEvent(1000))
	g.Record(historyEvent(1001))
	s, frames := dialTest(t, g, cfg)
	before := s.Progress()
	for _, q := range []struct {
		from  uint64
		count uint32
	}{{1, 1001}, {0, 1}, {1002, 1}, {1, 0}, {twime.NullUint64 - 1, 5}} {
		if !errors.Is(s.Replay(q.from, q.count), twime.ErrRecovery) {
			t.Fatal("accepted invalid range", q)
		}
	}
	if err := s.Replay(1000, 1); err != nil {
		t.Fatal(err)
	}
	if f := frames.next(t, time.Second); !f.Retransmitted || f.SeqNo != 1000 {
		t.Fatal(f.SeqNo)
	}
	select {
	case <-s.Recovered():
	case <-time.After(time.Second):
		t.Fatal("incomplete replay")
	}
	if p, server, active := s.SequenceState(); s.Err() != nil || p != before || server != 1002 || active {
		t.Fatal(p, server, active, s.Err())
	}
}

func TestRecoveryLimitAndCursors(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		confirmed, previous, server uint64
		limit                       int
	}{
		{"missing-confirmation", 0, 7, 7, 0},
		{"invalid-order", 8, 7, 9, 0},
		{"null", 5, twime.NullUint64, 9, 0},
		{"over-limit", 1, 1, 1002, 2000},
		{"disabled", 1, 1, 2, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, cfg := recoveryPipe(t, tc.confirmed)
			g.SetNextSeq(tc.server)
			cfg.PreviousServerNext, cfg.MaxRecoverMessages = tc.previous, tc.limit
			s, err := twime.Dial(t.Context(), cfg)
			if s != nil || !errors.Is(err, twime.ErrRecovery) {
				t.Fatal("admitted unsafe recovery", err)
			}
			for len(g.Inbound()) != 0 {
				if f := <-g.Inbound(); f.Template() != twime.TemplateEstablish {
					t.Fatal("request after invalid recovery", f.Template())
				}
			}
		})
	}
	g, cfg := recoveryPipe(t, 1)
	cfg.MaxRecoverMessages = 2000
	s, _ := dialTest(t, g, cfg)
	g.Expect(twime.TemplateEstablish, time.Second)
	g.Push(twime.Sequence{NextSeqNo: 1002})
	select {
	case <-s.Done():
	case <-time.After(time.Second):
		t.Fatal("over-limit heartbeat admitted")
	}
	if p, server, active := s.SequenceState(); server != 1002 || p.Applied != 0 || active ||
		!errors.Is(s.Err(), twime.ErrRecovery) || len(g.Inbound()) != 0 {
		t.Fatal("over-limit heartbeat advanced application", p, server, s.Err())
	}
}

func TestRecoveryServerAdvance(t *testing.T) {
	for _, tc := range []struct {
		name            string
		heartbeat, want uint64
	}{
		{"advance", 12, 12},
		{"backward", 8, 9},
		{"null", twime.NullUint64, 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, cfg := recoveryPipe(t, 5)
			g.SetNextSeq(9)
			g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool { return f.Template() == twime.TemplateRetransmitRequest })
			s, _ := dialTest(t, g, cfg)
			g.Expect(twime.TemplateEstablish, time.Second)
			req := g.Expect(twime.TemplateRetransmitRequest, time.Second)
			b := twime.Retransmission{RequestTimestamp: binary.LittleEndian.Uint64(req.Body), NextSeqNo: 5, Count: 4}.Append(nil)
			b = historyEvent(5).Append(b)
			g.Write(twime.Sequence{NextSeqNo: tc.heartbeat}.Append(b))
			select {
			case <-s.Done():
			case <-time.After(time.Second):
				t.Fatal("continued recovery after cursor change")
			}
			p, server, active := s.SequenceState()
			if !errors.Is(s.Err(), twime.ErrRecovery) || active || server != tc.want || p.Applied != 5 || s.NextSeqNo() != 6 || len(g.Inbound()) != 0 {
				t.Fatal("wrong recovery boundary", p, server, active, s.Err())
			}
			next, resume := recoveryPipe(t, p.Applied+1)
			resume.PreviousServerNext = server
			next.SetNextSeq(tc.want - 1)
			if leg, err := twime.Dial(t.Context(), resume); leg != nil || !errors.Is(err, twime.ErrRecovery) {
				t.Fatal("reconnected below observed server position", err)
			}
		})
	}
}

type mismatchCounter struct{ count atomic.Uint64 }

func (m *mismatchCounter) Inc()          { m.count.Add(1) }
func (m *mismatchCounter) Add(n float64) { m.count.Add(uint64(n)) }
func (m *mismatchCounter) Counter(name string, labels ...string) moexmet.Counter {
	if name == "moex_twime_seq_mismatch_total" {
		return m
	}
	return moexmet.Noop().Counter(name, labels...)
}

func TestRecoveryMismatchAccounting(t *testing.T) {
	for _, mode := range []string{"heartbeat", "local", "login"} {
		t.Run(mode, func(t *testing.T) {
			var m mismatchCounter
			g, cfg := recoveryPipe(t, 1)
			cfg.Metrics = &m
			if mode == "login" {
				g.SetNextSeq(1002)
				if s, err := twime.Dial(t.Context(), cfg); s != nil || !errors.Is(err, twime.ErrRecovery) || m.count.Load() != 1 {
					t.Fatal("login mismatch", m.count.Load(), err)
				}
				return
			}
			s, _ := dialTest(t, g, cfg)
			if mode == "local" {
				if err := s.Replay(1, 1); !errors.Is(err, twime.ErrRecovery) || m.count.Load() != 0 {
					t.Fatal("local replay mismatch", m.count.Load(), err)
				}
				return
			}
			g.Push(twime.Sequence{NextSeqNo: 1002})
			select {
			case <-s.Done():
			case <-time.After(time.Second):
				t.Fatal("heartbeat gap not rejected")
			}
			if !errors.Is(s.Err(), twime.ErrRecovery) || m.count.Load() != 1 {
				t.Fatal("heartbeat mismatch", m.count.Load(), s.Err())
			}
		})
	}
}
