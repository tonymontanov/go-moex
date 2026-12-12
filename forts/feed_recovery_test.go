package forts

import (
	"encoding/binary"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tonymontanov/go-moex/internal/simba"
)

func TestFeedSuccessiveGaps(t *testing.T) {
	packet := func(seq uint32) []byte {
		return incPacket(seq, simba.FlagLastFragment, upd(42, seq-1, int64(seq), 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid))
	}
	for _, mode := range []string{"skip", "replay", "partial"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := FeedConfig{GapTimeout: time.Second}
				replay := &fakeReplayer{packets: map[uint32][]byte{3: packet(3), 5: packet(5)}}
				if mode != "skip" {
					cfg.Replayer = replay
				}
				if mode == "partial" {
					delete(replay.packets, 3)
				}
				s, e := liveSession(t, cfg)
				for _, seq := range []uint32{2, 4, 6} {
					s.HandleIncrementalPacket(packet(seq))
				}
				time.Sleep(3 * time.Second)
				synctest.Wait()
				st := s.Stats()
				next, _ := s.FeedExpected()
				if next != 7 || s.FeedPending() != 0 {
					t.Fatalf("next=%d pending=%d stats=%s", next, s.FeedPending(), st)
				}
				if mode == "skip" {
					if st.IncGaps != 2 || st.IncMissing != 2 {
						t.Fatal(st)
					}
					return
				}
				if len(replay.calls) != 2 || replay.calls[0] != [2]uint32{3, 3} || replay.calls[1] != [2]uint32{5, 5} {
					t.Fatalf("calls=%v stats=%s", replay.calls, st)
				}
				if mode == "replay" && (st.IncGaps != 0 || st.ReplayedPackets != 2 || e.OrderCount() != 5) {
					t.Fatal(st)
				}
				if mode == "partial" && (st.IncMissing != 1 || st.ReplayedPackets != 1) {
					t.Fatal(st)
				}
			})
		})
	}
}

func TestFeedSnapshotRecoveryCycle(t *testing.T) {
	for _, mode := range []string{"duplicate", "gap", "late", "tail", "old"} {
		t.Run(mode, func(t *testing.T) {
			s, e := liveSession(t, FeedConfig{GapTimeout: time.Hour, MaxPending: 1})
			for _, seq := range []uint32{3, 4} {
				s.HandleIncrementalPacket(incPacket(seq, simba.FlagLastFragment, upd(43, seq, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid)))
			}
			send := func(seq uint32, sent uint64, sec int32) {
				p := snapPacket(seq, simba.FlagStartOfSnapshot|simba.FlagEndOfSnapshot, sec, 4, 2, simba.OrderBookSnapshotEntry{MDEntryID: 1, MDEntryPx: 100, MDEntrySize: 1, MDEntryType: simba.MDEntryTypeBid})
				binary.LittleEndian.PutUint64(p[8:], sent)
				s.HandleSnapshotPacket(p)
			}
			send(1, 10, 43)
			switch mode {
			case "tail":
				send(1, 20, 43)
			case "old":
				stale := snapPacket(2, simba.FlagStartOfSnapshot|simba.FlagEndOfSnapshot, 42, 1, 1)
				binary.LittleEndian.PutUint64(stale[8:], 11)
				s.HandleSnapshotPacket(stale)
				send(1, 20, 43)
				if s.Stats().SnapshotsDeferred != 1 {
					t.Fatal(s.Stats())
				}
			case "duplicate":
				send(1, 10, 43)
			case "gap":
				send(3, 12, 43)
				send(1, 20, 43)
			case "late":
				send(2, 11, 43)
				send(1, 10, 43)
				send(3, 12, 42)
			}
			if !s.lossWindow {
				t.Fatalf("premature end of loss window: %s", s.Stats())
			}
			if mode != "late" {
				send(2, 21, 42)
			}
			if s.Stats().SnapshotRepairs != 1 || e.OrderCount() != 1 {
				t.Fatal(s.Stats())
			}
			send(1, 30, 43)
			if s.lossWindow {
				t.Fatal("complete cycle must end loss window")
			}
		})
	}
}

func TestFeedNextGapHasOwnTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := liveSession(t, FeedConfig{GapTimeout: time.Second})
		send := func(seq uint32) {
			s.HandleIncrementalPacket(incPacket(seq, simba.FlagLastFragment, upd(43, seq, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid)))
		}
		send(2)
		send(4)
		time.Sleep(990 * time.Millisecond)
		send(6)
		send(3)
		time.Sleep(20 * time.Millisecond)
		send(5)
		if next, _ := s.FeedExpected(); next != 7 || s.Stats().IncGaps != 0 {
			t.Fatal(s.Stats())
		}
	})
}

func TestFeedOverflowWithEarlierPacket(t *testing.T) {
	s, _ := liveSession(t, FeedConfig{MaxPending: 1, GapTimeout: time.Hour})
	for _, seq := range []uint32{5, 3, 4} {
		s.HandleIncrementalPacket(incPacket(seq, simba.FlagLastFragment, upd(43, seq, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid)))
	}
	if next, _ := s.FeedExpected(); next != 6 || s.Stats().IncMissing != 1 || s.FeedPending() != 0 {
		t.Fatalf("next=%d pending=%d stats=%s", next, s.FeedPending(), s.Stats())
	}
}

func TestFeedResetDuringReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := incPacket(2, simba.FlagLastFragment, upd(42, 1, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid))
		replay := &fakeReplayer{packets: map[uint32][]byte{2: p}, delay: time.Second}
		s, e := liveSession(t, FeedConfig{GapTimeout: time.Second, Replayer: replay})
		s.HandleIncrementalPacket(incPacket(3, simba.FlagLastFragment, emptyBookMsg()))
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		if s.Stats().Replays != 1 {
			t.Fatal(s.Stats())
		}
		s.HandleIncrementalPacket(incPacket(1, simba.FlagLastFragment, seqResetMsg(1)))
		s.HandleIncrementalPacket(incPacket(1, simba.FlagLastFragment, emptyBookMsg()))
		time.Sleep(time.Second)
		synctest.Wait()
		if next, _ := s.FeedExpected(); next != 2 || e.OrderCount() != 0 || s.Stats().ReplayedPackets != 0 {
			t.Fatal(s.Stats())
		}
	})
}

func TestFeedCollectingWaitsForCoveredSnapshot(t *testing.T) {
	s := NewBookSession(BookSessionConfig{Feed: FeedConfig{MaxPending: 1, GapTimeout: time.Hour}})
	s.Subscribe(42)
	for _, seq := range []uint32{1, 3, 4} {
		s.HandleIncrementalPacket(incPacket(seq, simba.FlagLastFragment, upd(43, seq, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid)))
	}
	send := func(seq uint32, sent uint64, sec int32, L uint32) {
		p := snapPacket(seq, simba.FlagStartOfSnapshot|simba.FlagEndOfSnapshot, sec, L, 1)
		binary.LittleEndian.PutUint64(p[8:], sent)
		s.HandleSnapshotPacket(p)
	}
	send(1, 10, 43, 4)
	send(1, 20, 43, 4)
	send(2, 21, 42, 1)
	if st, _ := s.State(42); st != BookCollecting {
		t.Fatalf("устаревший снимок: %s", s.Stats())
	}
	send(3, 22, 42, 2)
	send(1, 30, 43, 4)
	if st, _ := s.State(42); st != BookLive || s.lossWindow {
		t.Fatal(s.Stats())
	}
}

func TestFeedDelayedResetCopy(t *testing.T) {
	s, e := liveSession(t, FeedConfig{})
	reset := incPacket(1, simba.FlagLastFragment, seqResetMsg(1))
	binary.LittleEndian.PutUint64(reset[8:], 100)
	empty := incPacket(1, simba.FlagLastFragment, emptyBookMsg())
	binary.LittleEndian.PutUint64(empty[8:], 101)
	s.HandleIncrementalPacket(reset)
	s.HandleIncrementalPacket(empty)
	update := incPacket(2, simba.FlagLastFragment, upd(42, 1, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid))
	binary.LittleEndian.PutUint64(update[8:], 102)
	s.HandleIncrementalPacket(update)
	s.HandleIncrementalPacket(reset)
	s.HandleIncrementalPacket(empty)
	if next, _ := s.FeedExpected(); next != 3 || e.OrderCount() != 1 || s.Stats().SequenceResets != 1 {
		t.Fatal(s.Stats())
	}
	binary.LittleEndian.PutUint64(reset[8:], 200)
	binary.LittleEndian.PutUint64(empty[8:], 201)
	s.HandleIncrementalPacket(reset)
	s.HandleIncrementalPacket(empty)
	if e.OrderCount() != 0 || s.Stats().SequenceResets != 2 {
		t.Fatal(s.Stats())
	}
}

func TestFeedPartialRangeReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		packet := func(seq uint32) []byte {
			return incPacket(seq, simba.FlagLastFragment, upd(43, seq, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid))
		}
		r := &fakeReplayer{packets: map[uint32][]byte{3: packet(3), 5: packet(5)}}
		s, _ := liveSession(t, FeedConfig{GapTimeout: time.Second, Replayer: r})
		s.HandleIncrementalPacket(packet(2))
		s.HandleIncrementalPacket(packet(6))
		time.Sleep(2 * time.Second)
		synctest.Wait()
		st := s.Stats()
		if next, _ := s.FeedExpected(); next != 7 || s.FeedPending() != 0 || st.IncMissing != 1 || st.ReplayedPackets != 2 || len(r.calls) != 1 || r.calls[0] != [2]uint32{3, 5} {
			t.Fatalf("next=%d calls=%v stats=%s", next, r.calls, st)
		}
	})
}

func BenchmarkFeedInOrder(b *testing.B) {
	s := NewBookSession(BookSessionConfig{})
	p := incPacket(1, simba.FlagLastFragment, upd(43, 1, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid))
	b.ReportAllocs()
	for i := uint32(1); b.Loop(); i++ {
		binary.LittleEndian.PutUint32(p, i)
		s.HandleIncrementalPacket(p)
	}
}

func TestDelayedDeltaFromBeforeReset(t *testing.T) {
	s, e := liveSession(t, FeedConfig{})
	emit := func(packet []byte, stamp uint64) {
		binary.LittleEndian.PutUint64(packet[8:], stamp)
		s.HandleIncrementalPacket(packet)
	}
	emit(incPacket(1, simba.FlagLastFragment, seqResetMsg(1)), 100)
	emit(incPacket(1, simba.FlagLastFragment, emptyBookMsg()), 101)
	bid := func(px int64) []byte {
		return incPacket(2, simba.FlagLastFragment, upd(42, 1, 1, px, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid))
	}
	emit(bid(90), 90)
	emit(bid(102), 102)
	if px, _, ok := e.BestBid(); !ok || px != 102 {
		t.Errorf("после Reset bid=%v ok=%v, ожидали 102", px, ok)
	}
}
