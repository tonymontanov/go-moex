package forts

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/internal/simba"
	"github.com/tonymontanov/go-moex/orderbook"
)

type firstReplayFailure struct{ fixtureReplayer }

func (r *firstReplayFailure) Replay(ctx context.Context, beg, end uint32, h func([]byte)) (simba.ReplayResult, error) {
	if r.calls == 0 {
		r.calls++
		return simba.ReplayResult{}, errors.New("нет ответа Replay")
	}
	return r.fixtureReplayer.Replay(ctx, beg, end, h)
}

// В записи одна линия. Вторую моделируем точной копией пакета.
// После первого пропуска на обеих линиях Replay недоступен. Второй
// пропуск проверяет, что после снимка Replay снова работает.
func TestFeedLossAndSnapshotAgainstCapture(t *testing.T) {
	inc, snaps := loadFixture(t, "main-session-2instr.pcap.gz")
	r := &firstReplayFailure{fixtureReplayer{packets: make(map[uint32][]byte)}}
	for _, p := range inc {
		r.packets[p.seq] = p.payload
	}
	ref := NewBookSession(BookSessionConfig{})
	got := NewBookSession(BookSessionConfig{Feed: FeedConfig{GapTimeout: time.Millisecond, Replayer: r}})
	type pair struct{ a, b *orderbook.Engine }
	books := map[int32]pair{}
	for _, id := range []int32{7299709, 3416766} {
		books[id] = pair{ref.Subscribe(id), got.Subscribe(id)}
	}
	compare := func(seq uint32) {
		t.Helper()
		for id, b := range books {
			x, xok := b.a.LastSeq()
			y, yok := b.b.LastSeq()
			state, _ := got.State(id)
			if state != BookLive || !xok || !yok || x != y || !maps.Equal(bookOrders(b.a), bookOrders(b.b)) {
				t.Fatalf("пакет %d, инструмент %d, RptSeq %d/%d, %s", seq, id, x, y, got.Stats())
			}
		}
	}
	var next, stage, single, repaired, replayed int
	var lost uint32
	deliver := func(limit uint32) {
		for next < len(inc) && (limit == 0 || inc[next].seq <= limit) {
			p := inc[next]
			next++
			_, eot := bestPricesAndEOT(t, p.payload)
			before, _ := books[7299709].a.LastSeq()
			ref.HandleIncrementalPacket(p.payload)
			after, _ := books[7299709].a.LastSeq()
			if (stage == 1 && single > 0 || stage == 3 && repaired > 0) && after != before {
				lost = p.seq
				stage++
				continue
			}
			got.HandleIncrementalPacket(p.payload)
			if stage == 1 && eot {
				single++
			} else {
				got.HandleIncrementalPacket(p.payload)
			}
			if p.seq == lost+1 && lost != 0 {
				waitFor(t, func() bool { return got.FeedPending() == 0 })
				st := got.Stats()
				if st.ReplayFailures != 1 || st.IncGaps != 1 || st.IncMissing != 1 {
					t.Fatal(st)
				}
				if stage == 2 && !got.lossWindow {
					t.Fatal("пропуск скрыт до снимка")
				}
				if stage == 4 {
					waitFor(t, func() bool { return got.Stats().ReplayedPackets == 1 })
					stage = 5
				}
			}
			if !eot || stage == 0 || stage == 2 {
				continue
			}
			compare(p.seq)
			if stage == 3 {
				repaired++
			}
			if stage == 5 {
				replayed++
			}
		}
	}
	for _, p := range snaps {
		_, v, ok := snapshotOf(t, p.payload)
		if ok {
			deliver(v.LastMsgSeqNumProcessed)
		}
		ref.HandleSnapshotPacket(p.payload)
		got.HandleSnapshotPacket(p.payload)
		if stage == 0 && got.collecting == 0 {
			stage = 1
		}
		if stage == 2 && got.Stats().IncGaps == 1 && !got.lossWindow {
			compare(inc[next-1].seq)
			stage = 3
		}
	}
	deliver(0)
	st := got.Stats()
	t.Logf("одна линия %d, после снимка %d, после Replay %d, %s", single, repaired, replayed, st)
	if single == 0 || repaired == 0 || replayed == 0 || st.Replays != 2 || st.Resyncs+st.SnapshotRepairs == 0 {
		t.Fatal("не все ветви восстановления пройдены")
	}
}
