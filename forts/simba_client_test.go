package forts

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tonymontanov/go-moex/internal/simba"
)

func clientUpdate(seq uint32) []byte {
	raw := bidPacket(seq, seq-10, int64(seq))
	le := binary.LittleEndian
	le.PutUint16(raw[34:], simba.SchemaVersion10)
	le.PutUint64(raw[8:], uint64(seq)*10)
	le.PutUint64(raw[16:], uint64(seq)*10-1)
	return raw
}

func clientSnapshot(seq, watermark, rpt uint32) []byte {
	raw := snapPacket(seq, fullSnapshot, 42, watermark, rpt, simba.OrderBookSnapshotEntry{
		MDEntryID: 1, MDEntryPx: 110, MDEntrySize: 2, MDEntryType: simba.MDEntryTypeOffer,
	})
	binary.LittleEndian.PutUint16(raw[22:], simba.SchemaVersion10)
	binary.LittleEndian.PutUint64(raw[8:], uint64(watermark)*10+1)
	return raw
}

func deliverClient(t *testing.T, c *SIMBAClient, channel SIMBAChannel, raw []byte) {
	t.Helper()
	p := SIMBAPacket{Channel: channel, Line: 'A', Data: raw, Received: time.Unix(0, int64(binary.LittleEndian.Uint64(raw[8:]))+1)}
	if err := c.HandlePacket(p); err != nil {
		t.Fatal(err)
	}
}

func seededClient(t *testing.T, cfg SIMBAClientConfig) *SIMBAClient {
	t.Helper()
	c := NewSIMBAClient(cfg)
	t.Cleanup(c.EndOfInput)
	c.Subscribe(42)
	deliverClient(t, c, SIMBAOrdersSnapshot, clientSnapshot(1, 10, 0))
	deliverClient(t, c, SIMBAOrderLog, clientUpdate(11))
	if v := c.Snapshot(42, time.Unix(0, 111)); !v.Valid || v.Generation != 1 || v.Session != 7562 || v.BidSize != 1 || v.AskSize != 2 {
		t.Fatal(v)
	}
	return c
}

func independentPair(first, last uint32) [2][][]byte {
	var pair [2][][]byte
	for i := range pair {
		for n := first; n <= last; n++ {
			pair[i] = append(pair[i], clientUpdate(n))
		}
	}
	return pair
}

func TestSIMBAClientNegativeSpread(t *testing.T) {
	c := seededClient(t, SIMBAClientConfig{Offline: true})
	at := time.Unix(0, 200)
	// Cross the resting ask at 110, then move the same bid back to 110.
	raw := clientUpdate(12)
	binary.LittleEndian.PutUint64(raw[44:], 111)
	deliverClient(t, c, SIMBAOrderLog, raw)
	v := c.Snapshot(42, at)
	if v.Valid || v.Reason != "crossed_book" || v.HasBid || v.HasAsk || v.Bid != 0 || v.Ask != 0 || v.BidSize != 0 || v.AskSize != 0 {
		t.Fatalf("crossed book: %+v", v)
	}

	raw = clientUpdate(13)
	binary.LittleEndian.PutUint64(raw[36:], 12)
	binary.LittleEndian.PutUint64(raw[44:], 110)
	raw[84] = byte(simba.MDUpdateActionChange)
	deliverClient(t, c, SIMBAOrderLog, raw)
	v = c.Snapshot(42, at)
	if !v.Valid || v.Reason != "" || !v.HasBid || !v.HasAsk || v.Bid != 110 || v.Ask != 110 || v.Generation != 1 || v.RptSeq != 3 {
		t.Fatalf("zero spread after update: %+v", v)
	}
}

func TestSIMBAClientReplay(t *testing.T) {
	for _, tc := range []struct {
		name   string
		ranges [][2]uint32
	}{
		{"short_gap", [][2]uint32{{11, 13}}},
		{"multiple_over_64", [][2]uint32{{11, 52}, {52, 93}}},
		{"exact_limit", [][2]uint32{{11, 76}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls [][2]uint32
			replay := func(ctx context.Context, left, right uint32) ([2][][]byte, error) {
				calls = append(calls, [2]uint32{left, right})
				return independentPair(left, right), nil
			}
			c := seededClient(t, SIMBAClientConfig{Offline: true, Replay: replay})
			at := time.Unix(0, 1000)
			first := c.Snapshot(42, at)
			for _, r := range tc.ranges {
				raw := clientUpdate(r[1])
				deliverClient(t, c, SIMBAOrderLog, raw)
				clear(raw)
			}
			if v := c.Snapshot(42, at); v.Valid || v.HasBid || v.Reason != "packet_gap" {
				t.Fatal(v)
			}
			if err := c.Recover(t.Context()); err != nil {
				t.Fatal(err)
			}
			c.EndOfInput()
			last := tc.ranges[len(tc.ranges)-1][1]
			v := c.Snapshot(42, at)
			if !slices.Equal(calls, tc.ranges) || !v.Valid || v.Packet != last || v.Watermark != 10 || v.RptSeq != last-10 || v.BidSize != int64(last-10) || v.Age != time.Duration(1000-10*last) || v.Generation != first.Generation || c.Stats().ReplayedPackets != uint64(last-11)-uint64(len(calls)) {
				t.Fatal(calls, v, c.Stats())
			}
			v.BidSize = 0
			if first.BidSize != 1 || first.Packet != 11 || c.Snapshot(42, at).BidSize == 0 {
				t.Fatal("view aliases book")
			}
		})
	}
}

func TestSIMBAClientRejectsReplayBeforeApply(t *testing.T) {
	unavailable := errors.New("secondary unavailable")
	for _, tc := range []struct {
		name   string
		change func(*[2][][]byte)
		err    error
		reason string
	}{
		{"conflict", func(p *[2][][]byte) { p[1][2][44]++ }, nil, "replay_conflict"},
		{"partial", func(p *[2][][]byte) { p[1] = p[1][:3] }, nil, "replay_partial"},
		{"wrong_left", func(p *[2][][]byte) {
			for i := range p {
				p[i][0][44]++
			}
		}, nil, "replay_conflict"},
		{"wrong_right", func(p *[2][][]byte) {
			for i := range p {
				p[i][3][44]++
			}
		}, nil, "replay_conflict"},
		{"session", func(p *[2][][]byte) {
			for i := range p {
				p[i][2][24]++
			}
		}, nil, "replay_conflict"},
		{"time", func(p *[2][][]byte) {
			for i := range p {
				p[i][2][8] = 150
			}
		}, nil, "replay_conflict"},
		{"wrong_sequence", func(p *[2][][]byte) {
			for i := range p {
				p[i][2] = p[i][1]
			}
		}, nil, "replay_conflict"},
		{"busy", nil, ErrReplayBusy, "replay_busy"},
		{"unavailable", nil, unavailable, "replay_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replay := func(ctx context.Context, first, last uint32) ([2][][]byte, error) {
				pair := independentPair(first, last)
				if tc.change != nil {
					tc.change(&pair)
				}
				return pair, tc.err
			}
			c := seededClient(t, SIMBAClientConfig{Offline: true, Replay: replay})
			at := time.Unix(0, 200)
			deliverClient(t, c, SIMBAOrderLog, clientUpdate(14))
			err := c.Recover(t.Context())
			if err == nil || tc.err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("err=%v", err)
			}
			v, st := c.Snapshot(42, at), c.Stats()
			// Only UDP 11 and 14 may have reached the engine path.
			if v.Valid || v.HasBid || v.Reason != tc.reason || st.IncPackets != 2 || st.ReplayedPackets != 0 || st.ReplayFailures != 1 || st.IncMissing != 2 {
				t.Fatal(v, st)
			}
			deliverClient(t, c, SIMBAOrdersSnapshot, clientSnapshot(2, 12, 2))
			if c.Snapshot(42, at).Valid {
				t.Fatal("snapshot does not cover loss")
			}
			deliverClient(t, c, SIMBAOrdersSnapshot, clientSnapshot(3, 14, 4))
			v = c.Snapshot(42, at)
			if !v.Valid || v.Reason != "" || v.Generation != 2 || v.Watermark != 14 || v.RptSeq != 4 || v.HasBid || !v.HasAsk || c.Stats().SnapshotRepairs != 1 {
				t.Fatal(v, c.Stats())
			}
		})
	}
}

func TestSIMBAClientRecoverRejectedUpdate(t *testing.T) {
	zeroSize := func(raw []byte) { clear(raw[52:60]) }
	for _, tc := range []struct {
		name   string
		change func([]byte)
		reason string
		udp    bool
	}{
		{"zero_size", zeroSize, "feed_loss", false},
		{"zero_size_udp_first", zeroSize, "feed_loss", true},
		{"unknown_change", func(raw []byte) { raw[84] = byte(simba.MDUpdateActionChange) }, "invalid_update", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c *SIMBAClient
			replay := func(ctx context.Context, first, last uint32) ([2][][]byte, error) {
				pair := independentPair(first, last)
				for _, packets := range pair {
					tc.change(packets[1])
				}
				if tc.udp {
					deliverClient(t, c, SIMBAOrderLog, pair[0][1])
				}
				return pair, nil
			}
			c = seededClient(t, SIMBAClientConfig{Offline: true, Replay: replay})
			deliverClient(t, c, SIMBAOrderLog, clientUpdate(13))
			err := c.Recover(t.Context())
			at := time.Unix(0, 200)
			v, st := c.Snapshot(42, at), c.Stats()
			if err == nil || v.Valid || v.HasBid || v.HasAsk || v.Reason != tc.reason || st.ReplayFailures != 1 || st.ReplayedPackets != 0 {
				t.Fatalf("Recover=%v view=%+v stats=%s", err, v, st)
			}
			deliverClient(t, c, SIMBAOrdersSnapshot, clientSnapshot(2, 13, 3))
			if v := c.Snapshot(42, at); !v.Valid || v.RptSeq != 3 || v.Generation != 2 {
				t.Fatal(v)
			}
		})
	}
}

// Packets 12–14 share one transaction that ends beyond the UDP boundary at 13.
func clientFragment(seq uint32) []byte {
	raw := clientUpdate(seq)
	binary.LittleEndian.PutUint64(raw[16:], 119)
	if seq < 14 {
		binary.LittleEndian.PutUint16(raw[6:], simba.FlagIncrementalPacket)
		binary.LittleEndian.PutUint64(raw[60:], 1) // No EndOfTransaction yet.
	}
	return raw
}

func TestSIMBAClientRecoverRejectedFragment(t *testing.T) {
	replay := func(ctx context.Context, first, last uint32) ([2][][]byte, error) {
		pair := independentPair(first, last)
		for _, packets := range pair {
			packets[1], packets[2] = clientFragment(12), clientFragment(13)
			packets[1][84] = byte(simba.MDUpdateActionChange) // Unknown order at commit.
		}
		return pair, nil
	}
	badTail := clientFragment(14)
	binary.LittleEndian.PutUint16(badTail[28:], 51) // Block exceeds the datagram.
	for _, tc := range []struct {
		tail    []byte
		reason  string
		unknown uint64
	}{
		{clientFragment(14), "invalid_update", 1},
		{badTail, "feed_loss", 0},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			c := seededClient(t, SIMBAClientConfig{Offline: true, Replay: replay})
			deliverClient(t, c, SIMBAOrderLog, clientFragment(13))
			deliverClient(t, c, SIMBAOrderLog, tc.tail)
			err := c.Recover(t.Context())
			v, st := c.Snapshot(42, time.Unix(0, 200)), c.Stats()
			if err == nil || v.Valid || v.Reason != tc.reason || st.UnknownOrders != tc.unknown || st.ReplayFailures != 1 || st.ReplayedPackets != 0 {
				t.Fatalf("Recover=%v view=%+v stats=%s", err, v, st)
			}
		})
	}
}

func TestSIMBAClientRecoverCorruptUDPHeader(t *testing.T) {
	for _, tc := range []struct {
		name     string
		channel  SIMBAChannel
		packet   []byte
		failures uint64
	}{
		{"incremental", SIMBAOrderLog, clientFragment(14), 1},
		{"snapshot", SIMBAOrdersSnapshot, clientSnapshot(2, 14, 4), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c *SIMBAClient
			replay := func(ctx context.Context, first, last uint32) ([2][][]byte, error) {
				pair := independentPair(first, last)
				for _, packets := range pair {
					packets[1], packets[2] = clientFragment(12), clientFragment(13)
				}
				// The second leg fills the gap and drains 13 while Replay is in flight.
				if err := c.HandlePacket(SIMBAPacket{Channel: SIMBAOrderLog, Line: 'B', Data: clientFragment(12)}); err != nil {
					t.Fatal(err)
				}
				binary.LittleEndian.PutUint16(tc.packet[4:], 0) // Invalid MsgSize.
				deliverClient(t, c, tc.channel, tc.packet)
				return pair, nil
			}
			c = seededClient(t, SIMBAClientConfig{Offline: true, Replay: replay})
			deliverClient(t, c, SIMBAOrderLog, clientFragment(13))
			err := c.Recover(t.Context())
			v, st := c.Snapshot(42, time.Unix(0, 200)), c.Stats()
			if (err != nil) != (tc.failures != 0) || v.Valid || v.Packet != 13 || v.Reason != "feed_loss" ||
				st.ParseErrors != 1 || st.ReplayFailures != tc.failures || st.ReplayedPackets != 0 {
				t.Fatalf("Recover=%v view=%+v stats=%s", err, v, st)
			}
		})
	}
}

func TestSIMBAClientReplayConcurrentUDP(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		replay := func(ctx context.Context, first, last uint32) ([2][][]byte, error) {
			close(started)
			<-release
			return independentPair(first, last), nil
		}
		c := seededClient(t, SIMBAClientConfig{GapTimeout: time.Millisecond, Replay: replay})
		deliverClient(t, c, SIMBAOrderLog, clientUpdate(14))
		<-started
		if v := c.Snapshot(42, time.Now()); v.Valid || v.Reason != "replaying" || !errors.Is(c.Recover(t.Context()), ErrReplayBusy) {
			t.Fatal(v)
		}
		conflicting := incPacket(13, simba.FlagLastFragment, emptyBookMsg())
		binary.LittleEndian.PutUint64(conflicting[8:], 130)
		binary.LittleEndian.PutUint16(conflicting[34:], simba.SchemaVersion10)
		deliverClient(t, c, SIMBAOrderLog, conflicting)
		close(release)
		synctest.Wait()
		if v := c.Snapshot(42, time.Now()); v.Valid || v.Reason != "replay_conflict" || c.Stats().ReplayedPackets != 0 {
			t.Fatal(v, c.Stats())
		}
	})
}

func TestSIMBAClientReplayReset(t *testing.T) {
	started := make(chan struct{})
	replay := func(ctx context.Context, first, last uint32) ([2][][]byte, error) {
		close(started)
		<-ctx.Done()
		return independentPair(first, last), nil
	}
	c := seededClient(t, SIMBAClientConfig{Offline: true, Replay: replay})
	deliverClient(t, c, SIMBAOrderLog, clientUpdate(13))
	done := make(chan error, 1)
	go func() { done <- c.Recover(t.Context()) }()
	<-started
	reset := incPacket(1, simba.FlagLastFragment, seqResetMsg(1))
	binary.LittleEndian.PutUint64(reset[8:], 200)
	deliverClient(t, c, SIMBAOrderLog, reset)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if v := c.Snapshot(42, time.Now()); v.Valid || v.Packet != 0 || c.Stats().ReplayedPackets != 0 {
		t.Fatal(v)
	}
}

func TestSIMBARepairRejectsSplitBeforeRequest(t *testing.T) {
	foreign := clientUpdate(52)
	foreign[24]++
	early := clientUpdate(52)
	binary.LittleEndian.PutUint64(early[8:], 100)
	binary.LittleEndian.PutUint64(early[16:], 99)
	late := clientUpdate(52)
	binary.LittleEndian.PutUint64(late[8:], 940)
	for _, tc := range []struct {
		name string
		seq  uint32
		raw  []byte
		want error
	}{
		{"truncated", 52, clientUpdate(52)[:4], ErrSIMBARange},
		{"wrong_sequence", 52, clientUpdate(53), ErrSIMBARange},
		{"foreign_session", 52, foreign, ErrSIMBAConflict},
		{"before_left", 52, early, ErrSIMBAConflict},
		{"after_right", 52, late, ErrSIMBAConflict},
		{"adjacent", 12, clientUpdate(12)[:4], ErrSIMBAConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			var replay SIMBAReplay = func(context.Context, uint32, uint32) ([2][][]byte, error) {
				calls++
				return [2][][]byte{}, ErrReplayBusy
			}
			udp := map[uint32][]byte{tc.seq: tc.raw}
			pair, err := replay.Repair(t.Context(), 7562, clientUpdate(11), clientUpdate(93), udp)
			if !errors.Is(err, tc.want) || calls != 0 || pair[0] != nil || pair[1] != nil {
				t.Fatalf("err = %v, want %v, calls = %d, pair = %v", err, tc.want, calls, pair)
			}
		})
	}
}

func TestSIMBARepairBatch(t *testing.T) {
	var calls [][2]uint32
	var replay SIMBAReplay = func(ctx context.Context, first, last uint32) ([2][][]byte, error) {
		calls = append(calls, [2]uint32{first, last})
		return independentPair(first, last), nil
	}
	if _, err := replay.Repair(t.Context(), 7562, clientUpdate(11)[:4], clientUpdate(77), map[uint32][]byte{12: clientUpdate(12)}); err == nil || len(calls) != 0 {
		t.Fatal("malformed boundary accepted")
	}
	udp := map[uint32][]byte{52: clientUpdate(52), 80: clientUpdate(80)}
	pair, err := replay.Repair(t.Context(), 7562, clientUpdate(11), clientUpdate(93), udp)
	if err != nil || len(pair[0]) != 81 || !slices.Equal(calls, [][2]uint32{{11, 52}, {52, 93}}) || !bytes.Equal(pair[1][80], clientUpdate(92)) {
		t.Fatal(err, calls)
	}
	udp[80][44]++
	pair, err = replay.Repair(t.Context(), 7562, clientUpdate(11), clientUpdate(93), udp)
	if !errors.Is(err, ErrSIMBAConflict) || pair[0] != nil {
		t.Fatal(err, pair)
	}
	if _, err = replay.Repair(t.Context(), 7562, clientUpdate(11), clientUpdate(77), nil); err == nil {
		t.Fatal("unbounded single loss")
	}
}

func TestSIMBAClientAgeAndRpt(t *testing.T) {
	c := seededClient(t, SIMBAClientConfig{Offline: true, MaxAge: 10 * time.Nanosecond})
	deliverClient(t, c, SIMBAOrderLog, clientUpdate(11))
	if v := c.Snapshot(42, time.Unix(0, 120)); !v.Valid || v.Age != 10 {
		t.Fatal(v)
	}
	if v := c.Snapshot(42, time.Unix(0, 121)); v.Valid || v.Reason != "stale" || v.HasBid {
		t.Fatal(v)
	}
	bad := clientUpdate(12)
	binary.LittleEndian.PutUint32(bad[80:], 3)
	deliverClient(t, c, SIMBAOrderLog, bad)
	if v := c.Snapshot(42, time.Unix(0, 121)); v.Valid || v.Reason != "rpt_gap" || v.Packet != 12 {
		t.Fatal(v)
	}
}

func TestSIMBAClientLostTailRetainsRptFloor(t *testing.T) {
	for _, mode := range []string{"timeout", "packet gap", "new session"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var c = seededClient(t, SIMBAClientConfig{GapTimeout: time.Second})
				var start = clientUpdate(12) // RptSeq 2 follows the committed RptSeq 1.
				binary.LittleEndian.PutUint16(start[6:], simba.FlagIncrementalPacket)
				binary.LittleEndian.PutUint64(start[28+8+24:], 1) // No EndOfTransaction.
				var heartbeat = incPacket(14, simba.FlagLastFragment, sbeHeader(simba.TemplateHeartbeat, 0))
				binary.LittleEndian.PutUint64(heartbeat[8:], 140)
				var stale, covering = clientSnapshot(2, 13, 1), clientSnapshot(3, 13, 2)
				if mode == "new session" {
					binary.LittleEndian.PutUint32(start[24:], 7563)
					binary.LittleEndian.PutUint32(heartbeat[24:], 7563)
					binary.LittleEndian.PutUint32(stale[36:], 7563)
					binary.LittleEndian.PutUint32(covering[36:], 7563)
				}
				deliverClient(t, c, SIMBAOrderLog, start)

				if mode == "packet gap" {
					deliverClient(t, c, SIMBAOrderLog, heartbeat)
				}
				time.Sleep(2 * time.Second)
				synctest.Wait()
				if mode != "packet gap" {
					binary.LittleEndian.PutUint32(heartbeat, 13)
					deliverClient(t, c, SIMBAOrderLog, heartbeat)
				}

				var at = time.Unix(0, 150)
				var lost = c.Snapshot(42, at)
				if lost.Valid || lost.HasRptSeq || lost.Packet < 13 {
					t.Fatal(lost)
				}
				// Both snapshots cover packet 13, but only the second covers the fragment.
				deliverClient(t, c, SIMBAOrdersSnapshot, stale)
				if v := c.Snapshot(42, at); v.Valid || v.HasBid || v.HasAsk {
					t.Fatalf("stale snapshot published: %+v", v)
				}
				deliverClient(t, c, SIMBAOrdersSnapshot, covering)
				if v := c.Snapshot(42, at); !v.Valid || v.RptSeq != 2 || v.Generation != 2 {
					t.Fatal(v)
				}
			})
		})
	}
}

func TestSIMBAClientMalformedFirstPacketRptFloor(t *testing.T) {
	var bad = clientUpdate(12) // RptSeq 2, LastFragment without EndOfTransaction.
	binary.LittleEndian.PutUint32(bad[24:], 7563)
	binary.LittleEndian.PutUint64(bad[28+8+24:], 1)
	var at = time.Unix(0, 150)

	t.Run("new session confirmed by heartbeat", func(t *testing.T) {
		var c = seededClient(t, SIMBAClientConfig{Offline: true})
		deliverClient(t, c, SIMBAOrderLog, bad)
		if v := c.Snapshot(42, at); v.Valid || v.Reason != "incomplete_transaction" {
			t.Fatal(v)
		}
		var heartbeat = incPacket(13, simba.FlagLastFragment, sbeHeader(simba.TemplateHeartbeat, 0))
		binary.LittleEndian.PutUint32(heartbeat[24:], 7563)
		binary.LittleEndian.PutUint64(heartbeat[8:], 130)
		deliverClient(t, c, SIMBAOrderLog, heartbeat)
		for _, rpt := range []uint32{1, 2} {
			var snap = clientSnapshot(rpt+1, 13, rpt)
			binary.LittleEndian.PutUint32(snap[36:], 7563)
			deliverClient(t, c, SIMBAOrdersSnapshot, snap)
			var v = c.Snapshot(42, at)
			if v.Session != 7563 || v.Valid != (rpt == 2) || v.Valid && v.RptSeq != rpt {
				t.Fatalf("snapshot RptSeq %d: %+v", rpt, v)
			}
		}
	})

	t.Run("other session before initial binding", func(t *testing.T) {
		var c = NewSIMBAClient(SIMBAClientConfig{Offline: true})
		t.Cleanup(c.EndOfInput)
		c.Subscribe(42)
		deliverClient(t, c, SIMBAOrderLog, bad)
		deliverClient(t, c, SIMBAOrdersSnapshot, clientSnapshot(1, 12, 1))
		if v := c.Snapshot(42, at); !v.Valid || v.Session != 7562 || v.RptSeq != 1 {
			t.Fatal(v)
		}
	})
}

func TestSIMBAClientPhases(t *testing.T) {
	halted := true
	resolver := func(p SIMBAPacket, index int) (SIMBAGroupStatus, error) {
		return SIMBAGroupStatus{Session: 7562, SecurityIDs: []int32{42}, Halted: halted}, nil
	}
	c := seededClient(t, SIMBAClientConfig{Offline: true, DecodeGroup: resolver})
	c.Subscribe(43)
	at := time.Unix(0, 200)
	var seq uint32
	status := func(sent uint64, code simba.SecurityTradingStatus) {
		var body [86]byte
		binary.LittleEndian.PutUint32(body[:], 42)
		body[29] = byte(code)
		seq++
		data := incPacket(seq, simba.FlagLastFragment, append(sbeHeader(simba.TemplateSecurityStatus, 86), body[:]...))
		binary.LittleEndian.PutUint64(data[8:], sent)
		deliverClient(t, c, SIMBAInstrumentsIncremental, data)
	}
	group := func(client *SIMBAClient, sent uint64) {
		seq++
		data := incPacket(seq, simba.FlagLastFragment, sbeHeader(simba.TemplateSecurityGroupStatus, 0))
		binary.LittleEndian.PutUint64(data[8:], sent)
		deliverClient(t, client, SIMBAInstrumentsIncremental, data)
	}
	status(130, simba.TradingStatusDiscreteAuctionOpen)
	if v := c.Snapshot(42, at); v.Phase != SIMBAPhaseAuction || v.PhaseAge != 70 || !v.Valid {
		t.Fatal(v)
	}
	status(120, simba.TradingStatusReadyToTrade)
	if v := c.Snapshot(42, at); v.Phase != SIMBAPhaseAuction || v.LatePhases != 1 || v.PhaseTime != 130 {
		t.Fatal(v)
	}
	group(c, 140)
	status(150, simba.TradingStatusReadyToTrade)
	if v := c.Snapshot(42, at); v.Phase != SIMBAPhaseGroupHalted || c.Snapshot(43, at).Phase == v.Phase {
		t.Fatal(v)
	}
	halted = false
	group(c, 135)
	if v := c.Snapshot(42, at); v.Phase != SIMBAPhaseGroupHalted || v.LatePhases != 2 {
		t.Fatal(v)
	}
	group(c, 160)
	if v := c.Snapshot(42, time.Unix(0, 155)); v.PhaseReason != "future_phase" || v.Phase == SIMBAPhaseTrading {
		t.Fatal(v)
	}
	if v := c.Snapshot(42, at); v.Phase != SIMBAPhaseTrading {
		t.Fatal(v)
	}
	unresolved := seededClient(t, SIMBAClientConfig{Offline: true})
	group(unresolved, 170)
	if v := unresolved.Snapshot(42, at); v.Phase != SIMBAPhaseUnknown || v.PhaseReason != "unresolved_group" {
		t.Fatal(v)
	}
}

func TestSIMBAClientBufferedTime(t *testing.T) {
	c := NewSIMBAClient(SIMBAClientConfig{Offline: true, MaxAge: 5 * time.Nanosecond})
	defer c.EndOfInput()
	c.Subscribe(42)
	deliverClient(t, c, SIMBAOrderLog, clientUpdate(11))
	deliverClient(t, c, SIMBAOrdersSnapshot, clientSnapshot(1, 10, 0))
	if v := c.Snapshot(42, time.Unix(0, 105)); v.Valid || v.Reason != "invalid_time" {
		t.Fatal(v)
	}
	if v := c.Snapshot(42, time.Unix(0, 113)); !v.Valid || v.TransactionTime != 109 || v.Age != 3 || v.BidSize != 1 {
		t.Fatal(v)
	}
}

func TestSIMBAClientRecoveryAfterUDPWins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		replay := func(ctx context.Context, first, last uint32) ([2][][]byte, error) {
			if first == 11 {
				close(started)
				<-release
				return [2][][]byte{}, ErrReplayBusy
			}
			return independentPair(first, last), nil
		}
		c := seededClient(t, SIMBAClientConfig{GapTimeout: time.Millisecond, Replay: replay})
		deliverClient(t, c, SIMBAOrderLog, clientUpdate(14))
		<-started
		for _, n := range []uint32{12, 13, 16} {
			deliverClient(t, c, SIMBAOrderLog, clientUpdate(n))
		}
		close(release)
		synctest.Wait()
		time.Sleep(2 * time.Millisecond)
		synctest.Wait()
		if v := c.Snapshot(42, time.Now()); !v.Valid || v.Packet != 16 || v.RptSeq != 6 || c.Stats().ReplayedPackets != 1 {
			t.Fatal(v, c.Stats())
		}
	})
}

func TestSIMBAClientPhaseContinuity(t *testing.T) {
	c := seededClient(t, SIMBAClientConfig{Offline: true})
	status := func(n uint32, code simba.TradSesStatus) []byte {
		var body [48]byte
		binary.LittleEndian.PutUint32(body[17:], 7562)
		body[21] = byte(code)
		data := incPacket(n, simba.FlagLastFragment, append(sbeHeader(simba.TemplateTradingSessionStatus, 48), body[:]...))
		binary.LittleEndian.PutUint64(data[8:], uint64(n)*10)
		return data
	}
	at := time.Unix(0, 200)
	deliverClient(t, c, SIMBAInstrumentsIncremental, status(12, simba.TradSesStatusOpen))
	delayed := status(14, simba.TradSesStatusHalted)
	deliverClient(t, c, SIMBAInstrumentsIncremental, delayed)
	clear(delayed)
	if v := c.Snapshot(42, at); !v.Valid || v.Phase != SIMBAPhaseUnknown || v.PhaseReason != "phase_gap" {
		t.Fatal(v)
	}
	deliverClient(t, c, SIMBAInstrumentsIncremental, status(13, simba.TradSesStatusPreOpen))
	if v := c.Snapshot(42, at); v.Phase != SIMBAPhaseSessionHalted || v.PhaseTime != 140 {
		t.Fatal(v)
	}
	bad := append(status(15, simba.TradSesStatusOpen), 1)
	binary.LittleEndian.PutUint16(bad[4:], uint16(len(bad)))
	if err := c.HandlePacket(SIMBAPacket{Channel: SIMBAInstrumentsIncremental, Line: 'A', Data: bad}); err == nil {
		t.Fatal("truncated phase tail")
	}
	if v := c.Snapshot(42, at); v.Phase != SIMBAPhaseUnknown || v.PhaseReason != "invalid_phase" || c.sessionPhase[7562].phase != SIMBAPhaseSessionHalted {
		t.Fatal(v)
	}
}

func TestSIMBAClientSteadyStateAllocs(t *testing.T) {
	c := seededClient(t, SIMBAClientConfig{Offline: true})
	p := SIMBAPacket{Channel: SIMBAOrderLog, Line: 'A', Data: clientUpdate(12)}
	// Reuse a single order ID and price level.
	binary.LittleEndian.PutUint64(p.Data[36:], 11)
	var seq uint32 = 12
	if n := testing.AllocsPerRun(1000, func() {
		binary.LittleEndian.PutUint32(p.Data, seq)
		binary.LittleEndian.PutUint32(p.Data[80:], seq-10)
		if err := c.HandlePacket(p); err != nil {
			t.Fatal(err)
		}
		if v := c.Snapshot(42, time.Unix(0, 200)); !v.Valid || v.Packet != seq {
			t.Fatal(v)
		}
		seq++
	}); n != 0 {
		t.Fatalf("allocations per packet and view: %v", n)
	}
}
