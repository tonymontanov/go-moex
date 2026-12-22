package main

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts"
	"github.com/tonymontanov/go-moex/internal/pcap"
	"github.com/tonymontanov/go-moex/internal/simba"
)

// The fixtures under internal/simba/testdata/ are cut from MOEX's public production
// captures (ftp.moex.com/pub/SIMBA/Spectra/prod/pcap/, 2026-05-15) with
// `simba-replay extract`. The reference model must reproduce every
// snapshot and every BestPrices message on them exactly — this is the
// regression gate for the real client's decoder and order-book logic.

func openFixture(t *testing.T, name string) *pcap.Source {
	t.Helper()
	var src *pcap.Source
	var err error
	src, err = pcap.Open("../../internal/simba/testdata/"+name, "")
	if err != nil {
		t.Fatalf("open fixture %s: %v", name, err)
	}
	return src
}

func defaultOpts() runOptions {
	return runOptions{inc: defaultIncA, incB: defaultIncB, snap: defaultSnapA, examples: 3}
}

func TestVerifyMainSessionFixture(t *testing.T) {
	var src *pcap.Source = openFixture(t, "main-session-2instr.pcap.gz")
	defer src.Close()
	var vs *verifyState
	var err error
	vs, err = verifyCapture(src.Reader, defaultOpts())
	if err != nil {
		t.Fatal(err)
	}
	var compares, mismatches, bpChecks, bpMism, rptMism, syncRptGap int
	var lazy, live applyStats
	compares, mismatches, bpChecks, bpMism, rptMism, syncRptGap, lazy, live = vs.totals()
	if vs.clientChecks == 0 || vs.clientMismatches != 0 || vs.clientChecks+vs.clientUnavailable != bpChecks {
		t.Fatalf("SIMBA client checks=%d unavailable=%d mismatches=%d BestPrices=%d", vs.clientChecks, vs.clientUnavailable, vs.clientMismatches, bpChecks)
	}
	if len(vs.instr) != 2 {
		t.Fatalf("instruments=%d, want 2", len(vs.instr))
	}
	if compares < 4 || mismatches != 0 {
		t.Fatalf("snapshot oracle: compares=%d mismatches=%d", compares, mismatches)
	}
	if bpChecks < 10 || bpMism != 0 {
		t.Fatalf("bestprices oracle: checks=%d mismatches=%d", bpChecks, bpMism)
	}
	if rptMism != 0 || syncRptGap != 0 {
		t.Fatalf("RptSeq semantics: snapshot/book mismatch=%d sync gaps=%d", rptMism, syncRptGap)
	}
	for _, s := range []applyStats{lazy, live} {
		if s.unknownDelete != 0 || s.unknownChange != 0 || s.rptAnomalies != 0 || s.unsequenced != 0 || s.changeSizeGrew != 0 {
			t.Fatalf("apply anomalies: %s", formatApply(&s))
		}
	}
	if vs.inc.gaps != 0 || vs.snap.gaps != 0 {
		t.Fatalf("fixture has MsgSeqNum gaps: inc=%d snap=%d", vs.inc.gaps, vs.snap.gaps)
	}
}

func TestVerifyTechBreakFixture(t *testing.T) {
	var src *pcap.Source = openFixture(t, "tech-break-2instr.pcap.gz")
	defer src.Close()
	var vs *verifyState
	var err error
	vs, err = verifyCapture(src.Reader, defaultOpts())
	if err != nil {
		t.Fatal(err)
	}
	if vs.seqResets != 1 || vs.emptyBooks != 1 {
		t.Fatalf("expected one SequenceReset and one EmptyBook, got %d/%d", vs.seqResets, vs.emptyBooks)
	}
	var compares, mismatches, _, _, rptMism, _, lazy, _ = vs.totals()
	if compares < 4 || mismatches != 0 || rptMism != 0 {
		t.Fatalf("snapshot oracle after EmptyBook rebroadcast: compares=%d mismatches=%d rptMism=%d", compares, mismatches, rptMism)
	}
	// The books after EmptyBook are rebuilt from the PossDup rebroadcast,
	// where every OrderUpdate carries RptSeq=0 (observed on production).
	if lazy.applied == 0 || lazy.unsequenced != lazy.applied {
		t.Fatalf("expected the whole rebroadcast to be RptSeq=0: %s", formatApply(&lazy))
	}
}

// Evening clearing: EmptyBook with a live session and no re-issue in the
// window (pcap-findings N16). Snapshots taken before the EmptyBook packet
// (L < its MsgSeqNum) must be compared with the pre-clearing book, later
// ones with the empty book carrying an unknown RptSeq.
func TestVerifyClearingFixture(t *testing.T) {
	var src *pcap.Source = openFixture(t, "clearing-emptybook-2instr.pcap.gz")
	defer src.Close()
	var vs *verifyState
	var err error
	vs, err = verifyCapture(src.Reader, defaultOpts())
	if err != nil {
		t.Fatal(err)
	}
	if vs.seqResets != 0 || vs.emptyBooks != 1 {
		t.Fatalf("expected no SequenceReset and one EmptyBook, got %d/%d", vs.seqResets, vs.emptyBooks)
	}
	var compares, mismatches, _, _, rptMism, _, _, _ = vs.totals()
	if compares < 100 || mismatches != 0 || rptMism != 0 {
		t.Fatalf("snapshot oracle across EmptyBook: compares=%d mismatches=%d rptMism=%d", compares, mismatches, rptMism)
	}
}

func TestVerifyNonQuote(t *testing.T) {
	vs := verifyState{
		inc: newChannel("inc"), snap: newChannel("snap"),
		client: forts.NewSIMBAClient(forts.SIMBAClientConfig{Offline: true}),
		instr:  make(map[int32]*instrument), eotPending: make(map[int32]struct{}),
	}
	defer vs.client.EndOfInput()
	in := vs.get(42)
	le := binary.LittleEndian
	at := time.Unix(0, 1000)
	deliver := func(channel forts.SIMBAChannel, raw []byte) {
		t.Helper()
		le.PutUint16(raw[4:], uint16(len(raw)))
		p := pcap.Packet{TS: at, Payload: raw}
		if channel == forts.SIMBAOrderLog {
			vs.onIncremental(p)
		} else {
			vs.onSnapshot(p)
		}
		if err := vs.client.HandlePacket(forts.SIMBAPacket{Channel: channel, Line: 'A', Data: raw, Received: at}); err != nil {
			t.Fatal(err)
		}
	}
	update := func(seq uint32, id uint64, px uint64, flags uint64) {
		raw := append(replayWire(seq, uint64(seq)*10, 7, simba.TemplateOrderUpdate), make([]byte, 50)...)
		le.PutUint16(raw[28:], 50)
		le.PutUint64(raw[36:], id)
		le.PutUint64(raw[44:], px)
		le.PutUint64(raw[52:], 1)
		le.PutUint64(raw[60:], flags|mdFlagEndOfTransaction)
		le.PutUint32(raw[76:], 42)
		le.PutUint32(raw[80:], seq-9)
		raw[85] = '0'
		deliver(forts.SIMBAOrderLog, raw)
	}
	deliver(forts.SIMBAOrderLog, replayWire(10, 100, 7, simba.TemplateHeartbeat))
	update(11, 2, 100, 0)
	update(12, 2, 120, mdFlagNonQuote)
	snap := append(replayWire(1, 105, 0, simba.TemplateOrderBookSnapshot), make([]byte, 19+57)...)
	le.PutUint16(snap[6:], simba.FlagStartOfSnapshot|simba.FlagEndOfSnapshot|simba.FlagLastFragment)
	le.PutUint16(snap[16:], 16)
	le.PutUint32(snap[24:], 42)
	le.PutUint32(snap[28:], 10)
	le.PutUint32(snap[32:], 1)
	le.PutUint32(snap[36:], 7)
	snap[40], snap[42] = 57, 1
	le.PutUint64(snap[43:], 1)
	le.PutUint64(snap[59:], 130)
	le.PutUint64(snap[67:], 1)
	le.PutUint64(snap[83:], mdFlagNonQuote)
	snap[99] = '0'
	deliver(forts.SIMBAOrdersSnapshot, snap)
	check := func(want int, px int64) {
		t.Helper()
		in.bp = &bpExpect{bidPx: px, bidSize: 1, askPx: simba.NullDecimalMantissa}
		vs.eotPending[42] = struct{}{}
		vs.checkBestPrices(pcap.Packet{TS: at})
		v := vs.client.Snapshot(42, at)
		if !v.Valid || v.Bid != 100 || v.RptSeq != vs.incSeqNow-9 || vs.clientChecks != want || vs.clientMismatches != 0 || in.bpMism != 0 {
			t.Fatalf("view=%+v checks=%d mismatches=%d bp=%d", v, vs.clientChecks, vs.clientMismatches, in.bpMism)
		}
	}
	check(1, 130)
	update(13, 2, 140, mdFlagNonQuote)
	check(2, 140)
	// Genuine divergence in the quoted projection must still fail.
	in.quoted[2] = refOrder{side: simba.MDEntryTypeBid, px: 99, size: 1}
	in.bp = &bpExpect{bidPx: 140, bidSize: 1, askPx: simba.NullDecimalMantissa}
	vs.eotPending[42] = struct{}{}
	vs.checkBestPrices(pcap.Packet{TS: at})
	if vs.clientMismatches != 1 || in.bpMism != 0 {
		t.Fatal(vs.clientMismatches, in.bpMism)
	}
}
