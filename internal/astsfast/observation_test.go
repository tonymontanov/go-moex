package astsfast

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

func TestArchiveExport(t *testing.T) {
	r := Review{Board: "TQBR", Symbol: "MGNT", LastReport: 7, Matched: 1, lastTime: 251208070226940301, lastStatus: 17, lastConnection: 100, current: book{}}
	ref := &Reference{Phase: Phase{State: verified, verifiedAt: time.Date(2025, 12, 8, 7, 2, 27, 0, time.UTC)}, atSnapshot: &Instrument{Tick: decimal.New(5, -1), Rule: Rule{RoundLot: decimal.NewFromInt(1), LotDivider: 1}}}
	for i := range 7 {
		id := string(rune('a' + i))
		e := row(1, id, 0, 2)
		e.Status = "O"
		if i >= 2 {
			e.Price = decimal.NewFromInt(int64(100 - i))
		}
		r.current[id] = e
	}
	offer := row(1, "ask", 0, 3)
	offer.Kind, offer.Status, offer.Price = "1", "O", decimal.NewFromInt(101)
	r.current["ask"] = offer
	inactive := offer
	inactive.Status, inactive.Price = "T", decimal.NewFromInt(99)
	r.current["inactive"] = inactive
	r.pending = map[int64]Entry{8: inactive}
	v, err := r.Export("equity", ref, LineReport{})
	if err != nil || v.TradingEnabled || v.Tail != 1 || v.Report != 7 || len(v.Bids) != 5 || len(v.Asks) != 1 || v.Bids[0].Quantity.String() != "4" || v.Asks[0].Price.String() != "101" || v.SnapshotAt.Format(time.RFC3339Nano) != "2025-12-08T07:02:26.940301Z" {
		t.Fatal(v, err)
	}
	if err := ref.Phase.invalidate(Message{SendingTime: 251208070328000000}, ref.atSnapshot, "gap", 0, ""); err != nil {
		t.Fatal(err)
	}
	prior, err := r.Export("equity", ref, LineReport{})
	if err != nil || prior.EndState == verified || !prior.SnapshotAt.Equal(v.SnapshotAt) {
		t.Fatal("не отделён прошлый снимок от разрыва", err)
	}
	for _, change := range []func(*Review){func(r *Review) { r.lastStatus = 18 }, func(r *Review) { r.Recoveries = 1 }, func(r *Review) { r.Matched = 0 }, func(r *Review) { r.Incomplete = 1 }} {
		bad := r
		change(&bad)
		if _, err := bad.Export("equity", ref, LineReport{}); err == nil {
			t.Fatal("неподтверждённый срез")
		}
	}
	offer.Price = decimal.NewFromInt(100)
	r.current["ask"] = offer
	if _, err := r.Export("equity", ref, LineReport{}); err == nil {
		t.Fatal("пересечение сторон")
	}
}
