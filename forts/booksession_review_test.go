package forts

import (
	"encoding/binary"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tonymontanov/go-moex/internal/simba"
	"github.com/tonymontanov/go-moex/orderbook"
)

func TestBookSessionCorruptCursor(t *testing.T) {
	for _, mode := range []string{"ahead", "first", "short header", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			var s = NewBookSession(BookSessionConfig{})
			s.Subscribe(42)
			var bad = bidPacket(5, 1, 1)
			switch mode {
			case "ahead":
				s.HandleIncrementalPacket(incPacket(2, simba.FlagLastFragment, emptyBookMsg()))
			case "short header":
				bad = bad[:5]
			case "unknown":
				bad = bad[:3]
			}
			s.HandleIncrementalPacket(bad[:len(bad)-1])
			s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 4, 0))
			requireBook(t, s, 42, BookCollecting, 0)
			s.HandleIncrementalPacket(incPacket(3, simba.FlagLastFragment, sbeHeader(simba.TemplateHeartbeat, 0)))
			s.HandleIncrementalPacket(incPacket(4, simba.FlagLastFragment, sbeHeader(simba.TemplateHeartbeat, 0)))
			if mode != "unknown" {
				s.HandleSnapshotPacket(snapPacket(2, fullSnapshot, 42, 4, 0))
				requireBook(t, s, 42, BookCollecting, 0)
			}
			s.HandleIncrementalPacket(bidPacket(5, 1, 1))
			s.HandleSnapshotPacket(snapPacket(3, fullSnapshot, 42, 5, 1))
			requireBook(t, s, 42, BookLive, 0)
		})
	}
}

func TestBookSessionRetainsRptFloor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s = NewBookSession(BookSessionConfig{Feed: FeedConfig{GapTimeout: time.Second}})
		s.Subscribe(42)
		s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 2, 10))
		requireBook(t, s, 42, BookLive, 0)
		s.HandleIncrementalPacket(incPacket(4, simba.FlagLastFragment, upd(43, 1, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid)))
		time.Sleep(2 * time.Second)
		synctest.Wait()
		requireBook(t, s, 42, BookCollecting, 0)
		s.HandleSnapshotPacket(snapPacket(2, fullSnapshot, 42, 3, 9))
		requireBook(t, s, 42, BookCollecting, 0)
		s.HandleSnapshotPacket(snapPacket(3, fullSnapshot, 42, 3, 10))
		requireBook(t, s, 42, BookLive, 0)
		s.HandleIncrementalPacket(incPacket(1, simba.FlagLastFragment, seqResetMsg(1)))
		s.HandleIncrementalPacket(incPacket(1, simba.FlagLastFragment, sbeHeader(simba.TemplateHeartbeat, 0)))
		s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 1, 1))
		requireBook(t, s, 42, BookLive, 0)
	})
}

func TestBookSessionSnapshotReorderIsLocal(t *testing.T) {
	var s = NewBookSession(BookSessionConfig{})
	s.Subscribe(42)
	s.Subscribe(43)
	s.HandleSnapshotPacket(snapPacket(4, fullSnapshot, 42, 2, 10))
	s.HandleSnapshotPacket(snapPacket(5, simba.FlagStartOfSnapshot, 43, 2, 5))
	var end = snapPacket(7, simba.FlagEndOfSnapshot, 43, 2, 5)
	s.HandleSnapshotPacket(end)
	s.HandleSnapshotPacket(snapPacket(6, 0, 43, 2, 5))
	requireBook(t, s, 42, BookLive, 0)
	requireBook(t, s, 43, BookCollecting, 0)
	if st := s.Stats(); st.SnapGaps != 1 || st.SnapshotsDiscarded != 1 || st.ParseErrors != 0 {
		t.Fatal(st)
	}
	s.HandleSnapshotPacket(end)
	requireBook(t, s, 42, BookLive, 0)
	s.HandleSnapshotPacket(snapPacket(7, simba.FlagEndOfSnapshot, 43, 2, 6))
	requireBook(t, s, 42, BookCollecting, 0)
}

func TestBookSessionLostClearingEmptyBook(t *testing.T) {
	var inc, snaps = loadRawFixture(t, "clearing-emptybook-2instr.pcap.gz")
	synctest.Test(t, func(t *testing.T) {
		var s = NewBookSession(BookSessionConfig{Feed: FeedConfig{GapTimeout: time.Second}})
		for _, id := range []int32{7878394, 6631439} {
			s.Subscribe(id)
		}
		var next int
		var lost bool
		var recovered int
		for _, sp := range snaps {
			var h, v, ok = snapshotOf(t, sp.payload)
			if ok {
				for next < len(inc) && inc[next].seq <= v.LastMsgSeqNumProcessed {
					var p = inc[next]
					next++
					if p.seq == 6 {
						if s.sessionID != 7562 || s.collecting != 0 || binary.LittleEndian.Uint16(p.payload[30:]) != simba.TemplateEmptyBook {
							t.Fatal("expected live books before clearing")
						}
						lost = true
						continue
					}
					s.HandleIncrementalPacket(p.payload)
					if p.seq == 7 {
						time.Sleep(2 * time.Second)
						synctest.Wait()
						requireBook(t, s, 7878394, BookCollecting, 0)
						requireBook(t, s, 6631439, BookCollecting, 0)
					}
				}
			}
			s.HandleSnapshotPacket(sp.payload)
			if ok && lost && h.IsEndOfSnapshot() && v.ExchangeTradingSessionID == 7563 {
				requireBook(t, s, v.SecurityID, BookLive, 0)
				if rpt, known := s.books[v.SecurityID].engine.LastSeq(); !known || rpt != uint64(v.RptSeq) {
					t.Fatalf("RptSeq %d, want %d", rpt, v.RptSeq)
				}
				recovered++
				if recovered == 2 {
					break
				}
			}
		}
		if recovered != 2 || s.collecting != 0 || s.sessionID != 7563 || s.Stats().IncMissing != 1 || s.Stats().EmptyBooks != 0 {
			t.Fatal(s.Stats())
		}
	})
}

func TestBookSessionEndOfInput(t *testing.T) {
	for _, mode := range []string{"complete", "fragment", "offline fragment", "gap", "replay"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var feed = FeedConfig{GapTimeout: time.Second}
				if mode == "replay" {
					feed.Replayer = &fakeReplayer{packets: map[uint32][]byte{2: bidPacket(2, 1, 1)}, delay: time.Second}
				}
				var calls int
				var s = NewBookSession(BookSessionConfig{
					Feed: feed, Offline: mode == "offline fragment",
					OnBook:  func(_ int32, _ *orderbook.Engine) { calls++ },
					OnState: func(_ int32, _ BookState) { calls++ },
				})
				s.Subscribe(42)
				s.HandleIncrementalPacket(incPacket(1, simba.FlagLastFragment, emptyBookMsg()))
				switch mode {
				case "complete":
					s.HandleIncrementalPacket(bidPacket(2, 1, 1))
				case "fragment", "offline fragment":
					s.HandleIncrementalPacket(incPacket(2, 0, upd(42, 1, 1, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid)))
					if mode == "offline fragment" {
						time.Sleep(2 * time.Second)
						synctest.Wait()
						requireBook(t, s, 42, BookLive, 0)
					}
				default:
					s.HandleIncrementalPacket(bidPacket(3, 2, 2))
					if mode == "replay" {
						time.Sleep(1500 * time.Millisecond)
						synctest.Wait()
						if s.Stats().Replays != 1 {
							t.Fatal("replay did not start")
						}
					}
				}
				s.EndOfInput()
				if mode == "complete" {
					requireBook(t, s, 42, BookLive, 1)
				} else {
					requireBook(t, s, 42, BookCollecting, 0)
				}
				var before, stats = calls, s.Stats()
				s.EndOfInput()
				time.Sleep(5 * time.Second)
				synctest.Wait()
				if calls != before || stats != s.Stats() || s.FeedPending() != 0 {
					t.Fatalf("late activity: %d -> %d, %s", before, calls, s.Stats())
				}
			})
		})
	}
}

func TestBookSessionPostLossGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s = NewBookSession(BookSessionConfig{Feed: FeedConfig{GapTimeout: time.Second}})
		s.Subscribe(42)
		s.Subscribe(43)
		s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 2, 10))
		s.HandleSnapshotPacket(snapPacket(2, fullSnapshot, 43, 2, 10))
		var heartbeat = incPacket(4, simba.FlagLastFragment, sbeHeader(simba.TemplateHeartbeat, 0))
		binary.LittleEndian.PutUint64(heartbeat[8:], 100)
		binary.LittleEndian.PutUint32(heartbeat[24:], simba.NullUint32)
		s.HandleIncrementalPacket(heartbeat)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		var offer = func(seq, watermark uint32, sent uint64, id int32, session uint32) {
			var p = snapPacket(seq, fullSnapshot, id, watermark, 1)
			binary.LittleEndian.PutUint64(p[8:], sent)
			binary.LittleEndian.PutUint32(p[36:], session)
			s.HandleSnapshotPacket(p)
		}
		offer(3, 4, 99, 42, 7563)
		offer(4, 3, 101, 42, 7563)
		offer(5, 4, 102, 42, 7562)
		requireBook(t, s, 42, BookCollecting, 0)
		offer(6, 4, 103, 42, 7563)
		requireBook(t, s, 42, BookLive, 0)
		offer(7, 4, 104, 43, 7562)
		requireBook(t, s, 43, BookCollecting, 0)
		offer(8, 4, 105, 43, 7563)
		requireBook(t, s, 43, BookLive, 0)
	})
}

func TestBookSessionDiscardedRptFloor(t *testing.T) {
	var s, _ = liveSession(t, FeedConfig{})
	s.HandleIncrementalPacket(bidPacket(2, 1, 1))
	s.HandleIncrementalPacket(incPacket(3, simba.FlagLastFragment,
		upd(42, 2, 99, 0, 0, simba.MDUpdateActionDelete, simba.MDEntryTypeBid),
		upd(42, 3, 3, 100, 1, simba.MDUpdateActionNew, simba.MDEntryTypeBid)))
	s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 3, 2))
	requireBook(t, s, 42, BookCollecting, 0)
	s.HandleSnapshotPacket(snapPacket(2, fullSnapshot, 42, 3, 3))
	requireBook(t, s, 42, BookLive, 0)
}

func TestBookSessionExplicitHeartbeatAfterGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s = NewBookSession(BookSessionConfig{Feed: FeedConfig{GapTimeout: time.Second}})
		s.Subscribe(42)
		s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 2, 10))
		var heartbeat = incPacket(4, simba.FlagLastFragment, sbeHeader(simba.TemplateHeartbeat, 0))
		binary.LittleEndian.PutUint64(heartbeat[8:], 100)
		binary.LittleEndian.PutUint32(heartbeat[24:], simba.NullUint32)
		s.HandleIncrementalPacket(heartbeat)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		s.HandleIncrementalPacket(incPacket(5, simba.FlagLastFragment, sbeHeader(simba.TemplateHeartbeat, 0)))
		var foreign = snapPacket(2, fullSnapshot, 42, 4, 1)
		binary.LittleEndian.PutUint64(foreign[8:], 110)
		binary.LittleEndian.PutUint32(foreign[36:], 7563)
		s.HandleSnapshotPacket(foreign)
		requireBook(t, s, 42, BookCollecting, 0)
		s.HandleSnapshotPacket(snapPacket(3, fullSnapshot, 42, 5, 10))
		requireBook(t, s, 42, BookLive, 0)
	})
}

func TestBookSessionEvictedSnapshotCopy(t *testing.T) {
	var s = NewBookSession(BookSessionConfig{})
	s.Subscribe(42)
	s.Subscribe(43)
	s.HandleSnapshotPacket(snapPacket(1, fullSnapshot, 42, 2, 10))
	s.HandleSnapshotPacket(snapPacket(2, simba.FlagStartOfSnapshot, 43, 2, 5))
	var last = 2 + uint32(len(s.snapCopies))
	for seq := uint32(3); seq <= last; seq++ {
		s.HandleSnapshotPacket(snapPacket(seq, 0, 43, 2, 5))
	}
	s.HandleSnapshotPacket(snapPacket(2, simba.FlagStartOfSnapshot, 43, 2, 6))
	s.HandleSnapshotPacket(snapPacket(last+1, simba.FlagEndOfSnapshot, 43, 2, 5))
	requireBook(t, s, 42, BookLive, 0)
	requireBook(t, s, 43, BookCollecting, 0)
}
