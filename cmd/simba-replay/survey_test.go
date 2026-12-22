package main

import (
	"bytes"
	"encoding/binary"
	"github.com/tonymontanov/go-moex/internal/simba"
	"testing"
	"testing/synctest"
	"time"
)

func TestQuoteNeedsCompleteTransaction(t *testing.T) {
	for _, tc := range []struct {
		tid          uint16
		size, offset int
	}{{15, 50, 24}, {16, 74, 48}} {
		p := append(replayWire(11, 102, 7, tc.tid), make([]byte, tc.size)...)
		binary.LittleEndian.PutUint16(p[4:], uint16(len(p)))
		binary.LittleEndian.PutUint16(p[28:], uint16(tc.size))
		if transactionEnd(p) {
			t.Fatal("нет EndOfTransaction")
		}
		binary.LittleEndian.PutUint64(p[36+tc.offset:], mdFlagEndOfTransaction)
		if !transactionEnd(p) {
			t.Fatal("не распознан конец", tc.tid)
		}
		p[6] &= ^byte(simba.FlagLastFragment)
		if transactionEnd(p) {
			t.Fatal("не последний фрагмент")
		}
	}
}

func TestSurveySnapshotBeforeSession(t *testing.T) {
	le := binary.LittleEndian
	for _, sid := range []uint32{7, 8} {
		snap := append(replayWire(9, 99, 0, simba.TemplateOrderBookSnapshot), make([]byte, 19)...)
		le.PutUint16(snap[4:], uint16(len(snap)))
		le.PutUint16(snap[6:], simba.FlagLastFragment|simba.FlagStartOfSnapshot|simba.FlagEndOfSnapshot)
		le.PutUint16(snap[16:], 16)
		for i, n := range []uint32{42, 21, 3, sid} {
			le.PutUint32(snap[24+i*4:], n)
		}
		snap[40] = 57
		archive := replayArchive(snap, replayWire(21, 100, 7, 1))
		archive[0] = 82
		archive[12+len(snap)] = 82
		r := surveyReport{Instruments: map[int32]*candidate{}}
		if e := r.scan(bytes.NewReader(archive), 81); e != nil {
			t.Fatal(e)
		}
		if r.Session != 7 || (r.get(42).Snapshots == [2]int{1, 1}) != (sid == 7) || (len(r.snaps[0][42].parts) > 0) != (sid == 7) {
			t.Fatal(sid, r.Session, r.get(42).Snapshots)
		}
	}
}

func TestQuoteWithdrawn(t *testing.T) {
	valid := simba.BestPricesEntry{SecurityID: 42, MktBidPx: 100, MktOfferPx: 101, MktBidSize: 2, MktOfferSize: 3}
	for _, bad := range []simba.BestPricesEntry{
		{SecurityID: 42, MktBidPx: 100, MktOfferPx: simba.NullDecimalMantissa, MktBidSize: 2, MktOfferSize: simba.NullInt64},
		{SecurityID: 42, MktBidPx: 100, MktOfferPx: 101, MktBidSize: 0, MktOfferSize: 3},
		{SecurityID: 42},
	} {
		var c candidate
		c.observeQuote(valid, 11, 101)
		c.observeQuote(bad, 12, 102)
		if c.Quotes != 1 || c.LastQuoteSeq != 0 || c.LastQuoteNS != 0 || c.Bid != 0 || c.Ask != 0 || c.BidSize != 0 || c.AskSize != 0 {
			t.Fatalf("оставлена отозванная котировка %+v", c)
		}
		c.observeQuote(valid, 13, 103)
		if c.Quotes != 2 || c.LastQuoteSeq != 13 || c.Ask != 101 {
			t.Fatal(c)
		}
	}
}

func TestSurveyHeartbeatWithoutSession(t *testing.T) {
	r := surveyReport{Instruments: map[int32]*candidate{}}
	archive := replayArchive(replayWire(11, 99, simba.NullUint32, 1), replayWire(12, 101, simba.NullUint32, 1))
	err := r.scan(bytes.NewReader(archive), 81)
	if err == nil || err.Error() != "нет подтверждения сессии из определений или обновлений" || r.Session != 0 || r.First != 11 || r.Last != 12 {
		t.Fatal(err, r.Session, r.First, r.Last)
	}
}

func TestCheckBookTruncatedInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var le = binary.LittleEndian
		var snap = append(replayWire(1, 100, 0, simba.TemplateOrderBookSnapshot), make([]byte, 19)...)
		le.PutUint16(snap[4:], uint16(len(snap)))
		le.PutUint16(snap[6:], simba.FlagStartOfSnapshot|simba.FlagEndOfSnapshot)
		le.PutUint16(snap[16:], 16)
		le.PutUint32(snap[24:], 42)
		le.PutUint32(snap[28:], 1)
		le.PutUint32(snap[36:], 7)
		snap[40] = 57
		var fragment = append(replayWire(2, 110, 7, simba.TemplateOrderUpdate), make([]byte, 50)...)
		le.PutUint16(fragment[4:], uint16(len(fragment)))
		le.PutUint16(fragment[6:], simba.FlagIncrementalPacket)
		le.PutUint64(fragment[16:], 105)
		le.PutUint16(fragment[28:], 50)
		le.PutUint64(fragment[36:], 123)
		le.PutUint64(fragment[44:], 100)
		le.PutUint64(fragment[52:], 1)
		le.PutUint32(fragment[76:], 42)
		le.PutUint32(fragment[80:], 1)
		fragment[85] = byte(simba.MDEntryTypeBid)
		var c = candidate{ID: 42}
		var set = fragmentSet{watermark: 1, parts: [][]byte{snap}}
		var inc = map[uint32][]byte{1: replayWire(1, 99, 7, simba.TemplateHeartbeat), 2: fragment}
		if result := checkBook(&c, set, inc, 2); result != "incomplete" {
			t.Fatal(result)
		}
		var before = c.BookTimeNS
		time.Sleep(time.Second)
		synctest.Wait()
		if c.BookTimeNS != before {
			t.Fatalf("report mutated after return: %d -> %d", before, c.BookTimeNS)
		}
	})
}
