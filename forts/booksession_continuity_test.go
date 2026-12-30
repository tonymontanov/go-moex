package forts

import (
	"encoding/binary"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tonymontanov/go-moex/internal/simba"
	"github.com/tonymontanov/go-moex/orderbook"
)

const fullSnapshot = simba.FlagStartOfSnapshot | simba.FlagEndOfSnapshot

func bidPacket(seq, rpt uint32, id int64) []byte {
	return incPacket(seq, simba.FlagLastFragment, upd(42, rpt, id, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid))
}

func requireBook(t *testing.T, s *BookSession, id int32, want BookState, orders int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var state = s.readinessLocked(s.books[id])
	if state != want || s.books[id].engine.OrderCount() != orders {
		t.Fatalf("instrument %d: %v, %d orders, want %v, %d orders, %s", id, state, s.books[id].engine.OrderCount(), want, orders, s.stats)
	}
}

func TestBookSessionVolumeOverflow(t *testing.T) {
	var s, changes, states = newTestSession(t)
	var e = s.Subscribe(42)
	var first = simba.OrderBookSnapshotEntry{MDEntryID: 1, MDEntryPx: 100, MDEntrySize: math.MaxInt64, MDEntryType: simba.MDEntryTypeBid}
	var second = simba.OrderBookSnapshotEntry{MDEntryID: 2, MDEntryPx: 100, MDEntrySize: 1, MDEntryType: simba.MDEntryTypeBid}
	s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 100, 7, first, second))
	requireBook(t, s, 42, BookCollecting, 0)
	if len(*changes) != 0 || len(*states) != 0 || s.Stats().SnapshotsDiscarded != 1 {
		t.Fatal(*changes, *states, s.Stats())
	}

	first.MDEntrySize--
	s.HandleSnapshotPacket(snapPacket(2, fullSnapshot, 42, 100, 7, first, second))
	requireBook(t, s, 42, BookLive, 2)
	if _, size, ok := e.BestBid(); !ok || size != math.MaxInt64 {
		t.Fatalf("boundary bid size = %d, ok = %v", size, ok)
	}

	s.HandleIncrementalPacket(bidPacket(101, 8, 3))
	requireBook(t, s, 42, BookCollecting, 0)
	s.HandleSnapshotPacket(snapPacket(3, fullSnapshot, 42, 100, 7, first))
	requireBook(t, s, 42, BookCollecting, 0)
	s.HandleSnapshotPacket(snapPacket(4, fullSnapshot, 42, 101, 8, second))
	requireBook(t, s, 42, BookLive, 1)
}

func TestBookSessionInvalidTransaction(t *testing.T) {
	for _, test := range []struct {
		name string
		tail []byte
	}{
		{"unknown delete", upd(42, 3, 99, 0, 0, simba.MDUpdateActionDelete, simba.MDEntryTypeBid)},
		{"unknown change", upd(42, 3, 99, 100, 1, simba.MDUpdateActionChange, simba.MDEntryTypeBid)},
		{"truncated header", []byte{1, 2}},
		{"short root", sbeHeader(simba.TemplateOrderUpdate, 0)},
		{"unknown template", sbeHeader(65535, 0)},
		{"bad side", upd(42, 3, 3, 100, 1, simba.MDUpdateActionNew, 'X')},
	} {
		t.Run(test.name, func(t *testing.T) {
			var s, changes, states = newTestSession(t)
			var e = s.Subscribe(42)
			s.HandleIncrementalPacket(incPacket(1, simba.FlagLastFragment, emptyBookMsg()))
			s.HandleIncrementalPacket(bidPacket(2, 1, 1))
			s.HandleIncrementalPacket(incPacket(3, simba.FlagLastFragment,
				upd(42, 2, 2, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid), test.tail))
			requireBook(t, s, 42, BookCollecting, 0)
			if !slices.Equal(*states, []BookState{BookLive, BookCollecting}) || len(*changes) != 3 {
				t.Fatal(*states, *changes)
			}
			if _, ok := e.LastSeq(); ok {
				t.Fatal("invalid sequence still published")
			}
		})
	}
}

func TestBookSessionBufferedTailBeforeLive(t *testing.T) {
	var seen []uint64
	var e *orderbook.Engine
	var s = NewBookSession(BookSessionConfig{OnState: func(id int32, state BookState) {
		if state == BookLive {
			var last, _ = e.LastSeq()
			seen = append(seen, last)
		}
	}})
	e = s.Subscribe(42)
	s.HandleIncrementalPacket(bidPacket(100, 7, 7))
	s.HandleIncrementalPacket(bidPacket(101, 9, 9))
	s.HandleIncrementalPacket(bidPacket(102, 10, 10))
	s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 99, 6))
	requireBook(t, s, 42, BookCollecting, 0)
	if len(seen) != 0 || s.Stats().Syncs != 0 {
		t.Fatalf("premature Live: %v, %s", seen, s.Stats())
	}
	s.HandleSnapshotPacket(snapPacket(2, fullSnapshot, 42, 100, 8))
	requireBook(t, s, 42, BookLive, 2)
	if !slices.Equal(seen, []uint64{10}) {
		t.Fatal(seen)
	}
}

func TestFeedConflictRevokes(t *testing.T) {
	for _, seq := range []uint32{2, 3} {
		var s, _ = liveSession(t, FeedConfig{GapTimeout: time.Hour})
		var p = bidPacket(seq, seq-1, 1)
		s.HandleIncrementalPacket(p)
		s.HandleIncrementalPacket(p)
		requireBook(t, s, 42, BookLive, int(3-seq))
		p[len(p)-1] = byte(simba.MDEntryTypeOffer)
		s.HandleIncrementalPacket(p)
		requireBook(t, s, 42, BookCollecting, 0)
	}
}

func TestFeedLostTailRevokesQuietInstrument(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s, _ = liveSession(t, FeedConfig{GapTimeout: time.Second})
		s.HandleIncrementalPacket(bidPacket(2, 1, 1))
		s.HandleIncrementalPacket(incPacket(4, simba.FlagLastFragment, upd(43, 1, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid)))
		time.Sleep(2 * time.Second)
		synctest.Wait()
		requireBook(t, s, 42, BookCollecting, 0)
		s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 2, 1))
		requireBook(t, s, 42, BookCollecting, 0)
		s.HandleSnapshotPacket(snapPacket(2, fullSnapshot, 42, 3, 2))
		requireBook(t, s, 42, BookLive, 0)
	})
}

func TestBookSessionFragmentCommit(t *testing.T) {
	var s, changes, _ = newTestSession(t)
	s.cfg.Feed.GapTimeout = time.Hour
	s.Subscribe(42)
	s.HandleIncrementalPacket(incPacket(1, simba.FlagLastFragment, emptyBookMsg()))
	var start = incPacket(2, 0, upd(42, 1, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid))
	s.HandleIncrementalPacket(start)
	clear(start)
	if len(*changes) != 1 || s.books[42].engine.OrderCount() != 0 {
		t.Fatal("published incomplete transaction")
	}
	s.HandleIncrementalPacket(bidPacket(3, 2, 2))
	requireBook(t, s, 42, BookLive, 2)
	if len(*changes) != 2 {
		t.Fatal(*changes)
	}
}

func TestBookSessionGeneration(t *testing.T) {
	var s, _ = liveSession(t, FeedConfig{})
	s.HandleIncrementalPacket(bidPacket(2, 1, 1))
	var reset = incPacket(1, simba.FlagLastFragment, seqResetMsg(1))
	binary.LittleEndian.PutUint64(reset[8:], 100)
	s.HandleIncrementalPacket(reset)
	requireBook(t, s, 42, BookCollecting, 0)
	var stale = snapPacket(1, fullSnapshot, 42, 2, 1)
	binary.LittleEndian.PutUint64(stale[8:], 99)
	s.HandleSnapshotPacket(stale)
	requireBook(t, s, 42, BookCollecting, 0)
	var empty = incPacket(1, simba.FlagLastFragment, emptyBookMsg())
	binary.LittleEndian.PutUint64(empty[8:], 101)
	s.HandleIncrementalPacket(empty)
	requireBook(t, s, 42, BookLive, 0)
}

func TestBookSessionSnapshotIdentity(t *testing.T) {
	for _, mode := range []string{"wrong session", "interleaved", "trailing bytes", "conflict"} {
		t.Run(mode, func(t *testing.T) {
			var s, _, _ = newTestSession(t)
			s.Subscribe(42)
			s.HandleIncrementalPacket(bidPacket(5, 1, 1))
			var first = snapPacket(1, simba.FlagStartOfSnapshot, 42, 5, 1)
			binary.LittleEndian.PutUint64(first[8:], 1)
			s.HandleSnapshotPacket(first)
			var last = snapPacket(2, simba.FlagEndOfSnapshot, 42, 5, 1)
			switch mode {
			case "wrong session":
				binary.LittleEndian.PutUint32(last[36:], 9000)
			case "interleaved":
				s.HandleSnapshotPacket(snapPacket(2, fullSnapshot, 43, 5, 1))
				binary.LittleEndian.PutUint32(last, 3)
			case "trailing bytes":
				last = append(last, 1)
				binary.LittleEndian.PutUint16(last[4:], uint16(len(last)))
			case "conflict":
				first[24]++
				s.HandleSnapshotPacket(first)
			}
			binary.LittleEndian.PutUint64(last[8:], 3)
			s.HandleSnapshotPacket(last)
			requireBook(t, s, 42, BookCollecting, 0)
		})
	}
}

func TestBookSessionRawFilteredTail(t *testing.T) {
	var inc, _ = loadRawFixture(t, "tech-break-2instr.pcap.gz")
	synctest.Test(t, func(t *testing.T) {
		var s = NewBookSession(BookSessionConfig{Feed: FeedConfig{GapTimeout: time.Second}})
		s.Subscribe(7559029)
		for _, p := range inc {
			s.HandleIncrementalPacket(p.payload)
		}
		requireBook(t, s, 7559029, BookLive, 0)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		requireBook(t, s, 7559029, BookCollecting, 0)
	})
}

func TestFeedReplaySuspendsReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var replay = &fakeReplayer{packets: map[uint32][]byte{3: bidPacket(3, 2, 2)}, delay: time.Second}
		var states []BookState
		var published []int
		var s = NewBookSession(BookSessionConfig{
			Feed:    FeedConfig{GapTimeout: time.Second, Replayer: replay},
			OnState: func(_ int32, st BookState) { states = append(states, st) },
			OnBook:  func(_ int32, e *orderbook.Engine) { published = append(published, e.OrderCount()) },
		})
		s.Subscribe(42)
		s.HandleIncrementalPacket(incPacket(1, simba.FlagLastFragment, emptyBookMsg()))
		s.HandleIncrementalPacket(bidPacket(2, 1, 1))
		s.HandleIncrementalPacket(bidPacket(4, 3, 3))
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		requireBook(t, s, 42, BookCollecting, 1)
		time.Sleep(time.Second)
		synctest.Wait()
		requireBook(t, s, 42, BookLive, 3)
		if !slices.Equal(states, []BookState{BookLive, BookCollecting, BookLive}) || !slices.Equal(published, []int{0, 1, 3}) {
			t.Fatal(states, published)
		}
	})
}

func TestFeedRejectedPacketCannotRestoreLive(t *testing.T) {
	t.Run("header length", func(t *testing.T) {
		var s, _ = liveSession(t, FeedConfig{})
		s.HandleIncrementalPacket(bidPacket(2, 1, 1))
		var p = bidPacket(3, 2, 2)
		s.HandleIncrementalPacket(p[:len(p)-1])
		s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 2, 1))
		requireBook(t, s, 42, BookCollecting, 0)
	})
	t.Run("conflicting queued empty", func(t *testing.T) {
		var s, _ = liveSession(t, FeedConfig{GapTimeout: time.Hour})
		s.HandleIncrementalPacket(incPacket(3, simba.FlagLastFragment, emptyBookMsg()))
		s.HandleIncrementalPacket(bidPacket(3, 2, 2))
		s.HandleIncrementalPacket(bidPacket(2, 1, 1))
		requireBook(t, s, 42, BookCollecting, 0)
		if s.Stats().EmptyBooks != 1 {
			t.Fatal(s.Stats())
		}
	})
	t.Run("clear before conflict", func(t *testing.T) {
		var s, _ = liveSession(t, FeedConfig{GapTimeout: time.Hour})
		s.HandleIncrementalPacket(bidPacket(4, 2, 1))
		s.HandleIncrementalPacket(bidPacket(4, 2, 2))
		s.HandleIncrementalPacket(incPacket(2, simba.FlagLastFragment, emptyBookMsg()))
		requireBook(t, s, 42, BookCollecting, 0)
		s.HandleIncrementalPacket(bidPacket(3, 1, 1))
		s.HandleIncrementalPacket(incPacket(5, simba.FlagLastFragment, emptyBookMsg()))
		requireBook(t, s, 42, BookLive, 0)
	})
	t.Run("unverifiable late copy", func(t *testing.T) {
		var s, _ = liveSession(t, FeedConfig{})
		for i := uint32(2); i <= 2+uint32(len(s.feed.copies)); i++ {
			s.HandleIncrementalPacket(bidPacket(i, i-1, int64(i)))
		}
		s.HandleIncrementalPacket(bidPacket(2, 1, 99))
		requireBook(t, s, 42, BookCollecting, 0)
	})
}

func TestBookSessionWatermark(t *testing.T) {
	var s = NewBookSession(BookSessionConfig{})
	s.Subscribe(42)
	s.HandleIncrementalPacket(incPacket(100, 0, upd(42, 1, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid)))
	s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 99, 0))
	requireBook(t, s, 42, BookCollecting, 0)
	s.HandleIncrementalPacket(bidPacket(101, 2, 2))
	s.HandleSnapshotPacket(snapPacket(2, fullSnapshot, 42, 100, 1))
	requireBook(t, s, 42, BookCollecting, 0)
	s.HandleSnapshotPacket(snapPacket(3, fullSnapshot, 42, 99, 0))
	requireBook(t, s, 42, BookLive, 2)
}

func TestBookSessionZeroCursorAndOverflow(t *testing.T) {
	var s = NewBookSession(BookSessionConfig{LateJoinBufferMessages: 1})
	s.Subscribe(42)
	s.HandleIncrementalPacket(bidPacket(100, 7, 7))
	s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 99, 0))
	requireBook(t, s, 42, BookCollecting, 0)
	s.HandleIncrementalPacket(bidPacket(101, 8, 8))
	s.HandleSnapshotPacket(snapPacket(2, fullSnapshot, 42, 99, 7))
	requireBook(t, s, 42, BookCollecting, 0)
	s.HandleSnapshotPacket(snapPacket(3, fullSnapshot, 42, 100, 7))
	requireBook(t, s, 42, BookLive, 1)
	if s.Stats().BufferOverflows != 1 {
		t.Fatal(s.Stats())
	}
}

func TestBookSessionTransactionIdentity(t *testing.T) {
	for _, mode := range []string{"timestamp", "session", "missing end", "missing session"} {
		t.Run(mode, func(t *testing.T) {
			var s, _ = liveSession(t, FeedConfig{GapTimeout: time.Hour})
			var start = incPacket(2, 0, upd(42, 1, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid))
			var last = bidPacket(3, 2, 2)
			switch mode {
			case "timestamp":
				binary.LittleEndian.PutUint64(last[16:], 100)
			case "session":
				binary.LittleEndian.PutUint32(last[24:], 111)
			case "missing session":
				binary.LittleEndian.PutUint32(last[24:], simba.NullUint32)
			case "missing end":
				binary.LittleEndian.PutUint64(last[28+8+24:], 1)
			}
			s.HandleIncrementalPacket(start)
			s.HandleIncrementalPacket(last)
			requireBook(t, s, 42, BookCollecting, 0)
		})
	}
}

func TestBookSessionGapIsInstrumentLocal(t *testing.T) {
	var s = NewBookSession(BookSessionConfig{})
	s.Subscribe(42)
	s.Subscribe(43)
	s.HandleIncrementalPacket(incPacket(1, simba.FlagLastFragment, emptyBookMsg()))
	s.HandleIncrementalPacket(bidPacket(2, 1, 1))
	s.HandleIncrementalPacket(incPacket(3, simba.FlagLastFragment,
		upd(42, 3, 3, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid),
		upd(43, 1, 9, 101, 2, simba.MDUpdateActionNew, simba.MDEntryTypeOffer)))
	requireBook(t, s, 42, BookCollecting, 0)
	requireBook(t, s, 43, BookLive, 1)
	if n, _ := s.FeedExpected(); n != 4 || s.Stats().IncGaps != 0 {
		t.Fatal(n, s.Stats())
	}
}

// Both sessions see the original bytes. Leg B covers every packet, A
// delivers only the second of each pair (ahead of the first on B).
func TestFeedFullBPartialAAgainstRawCapture(t *testing.T) {
	var inc, snaps = loadRawFixture(t, "main-session-2instr.pcap.gz")
	var control = NewBookSession(BookSessionConfig{Feed: FeedConfig{GapTimeout: time.Hour}})
	var merged = NewBookSession(BookSessionConfig{Feed: FeedConfig{GapTimeout: time.Hour}})
	var ids = []int32{7299709, 3416766}
	for _, id := range ids {
		control.Subscribe(id)
		merged.Subscribe(id)
	}
	for _, sp := range snaps {
		control.HandleSnapshotPacket(sp.payload)
		merged.HandleSnapshotPacket(sp.payload)
		if control.collecting == 0 {
			break
		}
	}
	var next, ok = control.FeedExpected()
	if !ok || merged.collecting != 0 {
		t.Fatal("missing initial snapshots")
	}
	var checks int
	for i := 0; i+1 < len(inc); i++ {
		if inc[i].seq < next {
			continue
		}
		var first, second = inc[i].payload, inc[i+1].payload
		control.HandleIncrementalPacket(first)
		control.HandleIncrementalPacket(second)
		merged.HandleIncrementalPacket(second) // A
		merged.HandleIncrementalPacket(first)  // B
		merged.HandleIncrementalPacket(second) // B
		if control.Stats().ParseErrors != 0 {
			// The extractor dropped a transaction terminator. Neither
			// session may publish more updates from this incomplete base.
			for _, id := range ids {
				requireBook(t, merged, id, BookCollecting, 0)
			}
			break
		}
		if n, _ := merged.FeedExpected(); n != inc[i+1].seq+1 {
			t.Fatal(n)
		}
		for _, id := range ids {
			var a, b = control.books[id].engine, merged.books[id].engine
			var x, xok = a.LastSeq()
			var y, yok = b.LastSeq()
			if state, _ := merged.State(id); state != BookLive || !xok || !yok || x != y {
				t.Fatal(id, x, y, merged.Stats())
			}
			for _, side := range []orderbook.Side{orderbook.SideBid, orderbook.SideAsk} {
				if !slices.Equal(a.Levels(side, 0), b.Levels(side, 0)) {
					t.Fatalf("packet %d: levels differ for %d side %d", inc[i+1].seq, id, side)
				}
			}
		}
		checks++
		i++
	}
	var st = merged.Stats()
	t.Logf("raw capture: %d pairs checked, %s", checks, st)
	if checks == 0 || st.IncGaps != 0 || st.IncDuplicates != uint64(checks+1) || st.ParseErrors == 0 {
		t.Fatal(st)
	}
}

func TestBookSessionResetDiscardsBufferedAndPartial(t *testing.T) {
	var s = NewBookSession(BookSessionConfig{})
	s.Subscribe(42)
	s.HandleIncrementalPacket(bidPacket(50, 5, 5))
	s.HandleSnapshotPacket(snapPacket(1, simba.FlagStartOfSnapshot, 42, 49, 4))
	var reset = incPacket(1, simba.FlagLastFragment, seqResetMsg(1))
	binary.LittleEndian.PutUint64(reset[8:], 100)
	s.HandleIncrementalPacket(reset)
	var current = bidPacket(1, 1, 1)
	binary.LittleEndian.PutUint64(current[8:], 101)
	s.HandleIncrementalPacket(current)
	var candidate = snapPacket(1, fullSnapshot, 42, 1, 1,
		simba.OrderBookSnapshotEntry{MDEntryID: 1, MDEntryPx: 100, MDEntrySize: 1, MDEntryType: simba.MDEntryTypeBid})
	binary.LittleEndian.PutUint64(candidate[8:], 99)
	s.HandleSnapshotPacket(candidate)
	requireBook(t, s, 42, BookCollecting, 0)
	binary.LittleEndian.PutUint64(candidate[8:], 102)
	s.HandleSnapshotPacket(candidate)
	requireBook(t, s, 42, BookLive, 1)
}

func TestBookSessionEmptyBookDropsPartialRebroadcast(t *testing.T) {
	var s, _ = liveSession(t, FeedConfig{GapTimeout: time.Hour})
	s.HandleIncrementalPacket(incPacket(2, simba.FlagPossDupFlag, upd(42, 0, 9, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid)))
	s.HandleIncrementalPacket(incPacket(3, simba.FlagLastFragment, emptyBookMsg()))
	s.HandleIncrementalPacket(bidPacket(4, 1, 1))
	requireBook(t, s, 42, BookLive, 1)
	s.Subscribe(43)
	requireBook(t, s, 43, BookCollecting, 0)
}
