package forts

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/internal/pcap"
	"github.com/tonymontanov/go-moex/internal/simba"
)

func phasePacket(seq, session uint32, halt bool) []byte {
	var msg []byte
	if halt {
		var body [48]byte
		binary.LittleEndian.PutUint32(body[17:], session)
		body[21] = byte(simba.TradSesStatusHalted)
		msg = append(sbeHeader(simba.TemplateTradingSessionStatus, 48), body[:]...)
	} else {
		var body [86]byte
		binary.LittleEndian.PutUint32(body[:], 42)
		body[29] = byte(simba.TradingStatusReadyToTrade)
		msg = append(sbeHeader(simba.TemplateSecurityStatus, 86), body[:]...)
	}
	raw := incPacket(seq, simba.FlagLastFragment, msg)
	binary.LittleEndian.PutUint32(raw[24:], session)
	binary.LittleEndian.PutUint64(raw[8:], uint64(seq)*10)
	return raw
}

func TestSIMBAReviewInfoReplayGap(t *testing.T) {
	resolver := func(SIMBAPacket, int) (SIMBAGroupStatus, error) {
		return SIMBAGroupStatus{Session: 7562, SecurityIDs: []int32{42}, Halted: true}, nil
	}
	c := seededClient(t, SIMBAClientConfig{Offline: true, DecodeGroup: resolver})
	deliverClient(t, c, SIMBAInstrumentsIncremental, phasePacket(11, 7562, false))
	if v := c.Snapshot(42, futureNow); v.Phase != SIMBAPhaseTrading {
		t.Fatal(v)
	}
	feed := func(frames ...SIMBAPacket) {
		for _, p := range frames {
			if err := c.HandlePacket(p); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, line := range []byte{'A', 'B'} {
		frames := futureFrames(t, line, futureGeneration)
		feed(frames[0], frames[2])
	}
	deliverClient(t, c, SIMBAInstrumentsIncremental, phasePacket(12, 7562, false))
	checkGap := func() {
		t.Helper()
		if v := c.Snapshot(42, futureNow); !v.Valid || v.Phase != SIMBAPhaseUnknown || v.PhaseReason != "phase_gap" {
			t.Fatal(v)
		}
	}
	checkGap()
	// A status can still follow the last definition.
	for _, line := range []byte{'A', 'B'} {
		frames := futureFrames(t, line, futureGeneration+1e9)
		feed(frames...)
		last := frames[len(frames)-1]
		raw := append(last.Data[:16:16], sbeHeader(simba.TemplateSecurityGroupStatus, 0)...)
		binary.LittleEndian.PutUint32(raw, simba.PacketHeaderSeq(last.Data)+1)
		binary.LittleEndian.PutUint16(raw[4:], uint16(len(raw)))
		copy(raw[22:], last.Data[22:24])
		last.Data = raw
		feed(last)
	}
	checkGap()
	for _, line := range []byte{'A', 'B'} {
		reset := futureFrames(t, line, futureGeneration+2e9)[0]
		// Close the synthetic four definitions and one group status.
		binary.LittleEndian.PutUint32(reset.Data, 6)
		feed(reset)
		if line == 'A' {
			checkGap()
		}
	}
	if v := c.Snapshot(42, futureNow); v.Phase != SIMBAPhaseGroupHalted {
		t.Fatal(v)
	}
}

func TestSIMBAInfoReplayLostTail(t *testing.T) {
	for _, tc := range []struct {
		name        string
		definitions int
		resetSeq    uint32
	}{
		{"missing_definition", 3, 4}, // Consecutive numbers alone are insufficient.
		{"missing_status", 4, 6},     // Packet 5 after the final definition was lost.
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := seededClient(t, SIMBAClientConfig{Offline: true})
			deliverClient(t, c, SIMBAInstrumentsIncremental, phasePacket(11, futureSession, false))
			feed := func(frames ...SIMBAPacket) {
				t.Helper()
				for _, p := range frames {
					if err := c.HandlePacket(p); err != nil {
						t.Fatal(err)
					}
				}
			}
			check := func(phase SIMBAPhase, reason string) {
				t.Helper()
				v := c.Snapshot(42, futureNow)
				got := c.Phase(futureSession, 42, futureNow)
				if !v.Valid || v.Phase != phase || v.PhaseReason != reason || got != v.SIMBAPhaseView {
					t.Fatalf("snapshot=%+v phase=%+v", v, got)
				}
			}
			cycle := func(generation uint64, resetB uint32) ([]SIMBAPacket, []SIMBAPacket) {
				a := futureFrames(t, 'A', generation)
				b := futureFrames(t, 'B', generation)
				binary.LittleEndian.PutUint32(a[0].Data, 5)
				binary.LittleEndian.PutUint32(b[0].Data, resetB)
				return a, b
			}
			feed(futureFrames(t, 'A', futureGeneration)...)
			feed(futureFrames(t, 'B', futureGeneration)[:1+tc.definitions]...)
			a, b := cycle(futureGeneration+1e9, tc.resetSeq)
			feed(a[0])
			check(SIMBAPhaseTrading, "")
			feed(b[0])
			check(SIMBAPhaseUnknown, "phase_gap")
			deliverClient(t, c, SIMBAInstrumentsIncremental, phasePacket(12, futureSession, false))
			feed(a[1:]...)
			feed(b[1:]...)
			check(SIMBAPhaseUnknown, "phase_gap")

			// A second lost tail must invalidate the recovery cycle itself.
			a, b = cycle(futureGeneration+2e9, 6)
			feed(a[0], b[0])
			check(SIMBAPhaseUnknown, "phase_gap")
			feed(a[1:]...)
			feed(b[1:]...)
			a, b = cycle(futureGeneration+3e9, 5)
			feed(a[0])
			check(SIMBAPhaseUnknown, "phase_gap")
			feed(b[0])
			check(SIMBAPhaseTrading, "")
		})
	}
}

func TestSIMBAReviewNextSessionHalt(t *testing.T) {
	for _, reset := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "with_reset"}[reset], func(t *testing.T) {
			c := seededClient(t, SIMBAClientConfig{Offline: true})
			at := time.Unix(0, 200)
			deliverClient(t, c, SIMBAInstrumentsIncremental, phasePacket(10, 7562, false))
			deliverClient(t, c, SIMBAInstrumentsIncremental, phasePacket(11, 7563, true))
			if v := c.Snapshot(42, at); v.Phase != SIMBAPhaseTrading {
				t.Fatal(v)
			}
			if reset {
				marker := incPacket(1, simba.FlagLastFragment, seqResetMsg(12))
				binary.LittleEndian.PutUint64(marker[8:], 115)
				deliverClient(t, c, SIMBAOrderLog, marker)
			}
			update, snap := clientUpdate(12), clientSnapshot(2, 12, 2)
			binary.LittleEndian.PutUint32(update[24:], 7563)
			binary.LittleEndian.PutUint32(snap[36:], 7563)
			deliverClient(t, c, SIMBAOrderLog, update)
			deliverClient(t, c, SIMBAOrdersSnapshot, snap)
			deliverClient(t, c, SIMBAInstrumentsIncremental, phasePacket(12, 7563, false))
			deliverClient(t, c, SIMBAInstrumentsIncremental, phasePacket(13, 7562, true))
			if v := c.Snapshot(42, at); !v.Valid || v.Session != 7563 || v.Phase != SIMBAPhaseSessionHalted || v.PhaseTime != 110 {
				t.Fatal(v)
			}
		})
	}
}

func TestSIMBAReviewBeforeFirstPhase(t *testing.T) {
	c := seededClient(t, SIMBAClientConfig{Offline: true})
	deliverClient(t, c, SIMBAInstrumentsIncremental, phasePacket(101, 7562, false))
	p := SIMBAPacket{Line: 'B', Channel: SIMBAInstrumentsIncremental, Data: phasePacket(100, 7562, true)}
	if err := c.HandlePacket(p); err != nil {
		t.Fatal(err)
	}
	if v := c.Snapshot(42, futureNow); v.Phase != SIMBAPhaseTrading {
		t.Fatal(v)
	}
	p.Data = phasePacket(101, 7562, true)
	if err := c.HandlePacket(p); !errors.Is(err, ErrSIMBAConflict) {
		t.Fatal(err)
	}
}

func TestSIMBAReviewReplayWindow(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(map[bool]string{false: "match", true: "interior_conflict"}[conflict], func(t *testing.T) {
			var c *SIMBAClient
			replay := func(ctx context.Context, left, right uint32) ([2][][]byte, error) {
				// The second leg fills the hole and wraps the copy ring
				// before the two TCP replies arrive.
				for n := uint32(12); n <= 300; n++ {
					if n == right {
						continue
					}
					raw := clientUpdate(n)
					deliverClient(t, c, SIMBAOrderLog, raw)
					clear(raw)
				}
				pair := independentPair(left, right)
				if conflict {
					for _, packets := range pair {
						packets[1][44]++
					}
				}
				return pair, nil
			}
			c = seededClient(t, SIMBAClientConfig{Offline: true, Replay: replay})
			deliverClient(t, c, SIMBAOrderLog, clientUpdate(14))
			err := c.Recover(t.Context())
			v := c.Snapshot(42, futureNow)
			if conflict {
				if !errors.Is(err, ErrSIMBAConflict) || v.Valid || v.Reason != "replay_conflict" {
					t.Fatal(err, v)
				}
			} else if err != nil || !v.Valid || v.Packet != 300 || v.RptSeq != 290 || v.Generation != 1 {
				t.Fatal(err, v)
			}
		})
	}
}

func TestSIMBAReviewClearing(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(map[bool]string{false: "received", true: "lost"}[lost], func(t *testing.T) {
			src, err := pcap.Open("../internal/simba/testdata/clearing-emptybook-2instr.pcap.gz", "")
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			c := NewSIMBAClient(SIMBAClientConfig{Offline: true})
			defer c.EndOfInput()
			c.Subscribe(7878394)
			c.Subscribe(6631439)
			at := futureNow.Add(24 * time.Hour)
			var cleared bool
			var confirmed = make(map[int32]bool)
			for len(confirmed) < 2 {
				p, err := src.Reader.Next()
				if err == io.EOF {
					t.Fatalf("confirmed %v", confirmed)
				}
				if err != nil {
					t.Fatal(err)
				}
				switch pcap.FormatAddr(p.DstIP, p.DstPort) {
				case fixtureIncGroup:
					seq := simba.PacketHeaderSeq(p.Payload)
					if seq == 6 {
						if v := c.Snapshot(7878394, at); !v.Valid || v.Session != 7562 {
							t.Fatal(v)
						}
						cleared = true
						if lost {
							continue
						}
					}
					deliverClient(t, c, SIMBAOrderLog, p.Payload)
					if seq == 7 && lost {
						if err := c.Recover(t.Context()); !errors.Is(err, ErrSIMBARange) {
							t.Errorf("ineligible anchor: %v", err)
						}
					}
				case fixtureSnapGroup:
					deliverClient(t, c, SIMBAOrdersSnapshot, p.Payload)
					h, s, ok := snapshotOf(t, p.Payload)
					if ok && cleared && h.IsEndOfSnapshot() && s.ExchangeTradingSessionID == 7563 {
						v := c.Snapshot(s.SecurityID, at)
						if !v.Valid || v.Session != 7563 || v.HasBid || v.HasAsk || v.HasRptSeq != lost || lost && (v.RptSeq != s.RptSeq || v.Watermark != 9) || !lost && v.Watermark != 6 {
							t.Fatal(v)
						}
						confirmed[s.SecurityID] = true
					}
				}
				if cleared && !lost && len(confirmed) == 0 {
					if v := c.Snapshot(7878394, at); v.Valid || v.Session != 0 || v.Reason != "unknown_session" {
						t.Fatal(v)
					}
				}
			}
		})
	}
}

func TestSIMBAReviewClearingRebroadcast(t *testing.T) {
	for _, confirm := range []bool{false, true} {
		t.Run(map[bool]string{false: "incremental", true: "snapshot"}[confirm], func(t *testing.T) {
			c := seededClient(t, SIMBAClientConfig{Offline: true})
			le := binary.LittleEndian
			clearPacket := incPacket(12, simba.FlagLastFragment, emptyBookMsg())
			le.PutUint64(clearPacket[8:], 120)
			deliverClient(t, c, SIMBAOrderLog, clearPacket)
			if confirm {
				snap := snapPacket(2, fullSnapshot, 42, 12, 100)
				le.PutUint64(snap[8:], 121)
				le.PutUint32(snap[36:], 7563)
				deliverClient(t, c, SIMBAOrdersSnapshot, snap)
				if v := c.Snapshot(42, futureNow); !v.Valid || v.Session != 7563 || v.SendingTime != 120 || v.HasRptSeq {
					t.Fatal(v)
				}
			}
			for seq := uint32(13); seq <= 14; seq++ {
				raw := clientUpdate(seq)
				le.PutUint32(raw[24:], 7563)
				le.PutUint32(raw[80:], seq-13)
				if seq == 13 {
					le.PutUint16(raw[6:], le.Uint16(raw[6:])|simba.FlagPossDupFlag)
				}
				deliverClient(t, c, SIMBAOrderLog, raw)
			}
			if v := c.Snapshot(42, futureNow); !v.Valid || v.Session != 7563 || v.Generation != 2 || v.Watermark != 12 || v.BidSize != 2 || !v.HasRptSeq || v.RptSeq != 1 {
				t.Fatal(v)
			}
		})
	}
}

func TestSIMBAReviewSessionlessAnchor(t *testing.T) {
	c := seededClient(t, SIMBAClientConfig{Offline: true, Replay: func(context.Context, uint32, uint32) ([2][][]byte, error) {
		t.Fatal("sessionless boundary reached Replay")
		return [2][][]byte{}, nil
	}})
	le := binary.LittleEndian
	heartbeat := incPacket(13, simba.FlagLastFragment, sbeHeader(simba.TemplateHeartbeat, 0))
	le.PutUint32(heartbeat[24:], simba.NullUint32)
	le.PutUint64(heartbeat[8:], 130)
	le.PutUint16(heartbeat[34:], simba.SchemaVersion10)
	deliverClient(t, c, SIMBAOrderLog, heartbeat)
	if err := c.Recover(t.Context()); !errors.Is(err, ErrSIMBARange) || errors.Is(err, ErrSIMBAConflict) {
		t.Fatal(err)
	}
	for i, sent := range []uint64{129, 131} {
		snap := clientSnapshot(uint32(i+2), 13, 4)
		le.PutUint32(snap[36:], 7563)
		le.PutUint64(snap[8:], sent)
		deliverClient(t, c, SIMBAOrdersSnapshot, snap)
		if v := c.Snapshot(42, futureNow); v.Valid != (i == 1) || v.Valid && v.Session != 7563 {
			t.Fatal(v)
		}
	}
}
