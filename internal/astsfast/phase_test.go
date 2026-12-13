package astsfast

import (
	"github.com/shopspring/decimal"
	"testing"
)

const phaseClock uint64 = 251208070000000000

func TestPhaseRequiresNewEvidence(t *testing.T) {
	d := &Instrument{Rule: Rule{Board: "TQBR", Status: 17, Period: "N", RoundLot: decimal.NewFromInt(1), LotDivider: 1}, Tick: decimal.New(5, -1)}
	ref := &Reference{Latest: d, atSnapshot: d}
	p := &ref.Phase
	r := &Review{lastStatus: 17, lastConnection: 100, watermark: 20}
	security := func(at uint64, code int64, period string) {
		t.Helper()
		if err := p.status(Message{Template: SecurityStatus, SendingTime: phaseClock + at, SecurityStatus: code, Period: period}, ref.Latest); err != nil {
			t.Fatal(err)
		}
	}
	market := func(at uint64, code int64) {
		t.Helper()
		if err := p.status(Message{Template: SessionStatus, SendingTime: phaseClock + at, TradingStatus: code}, ref.Latest); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := func(at uint64, matched bool, state string) {
		t.Helper()
		r.lastTime = phaseClock + at
		if err := p.snapshot(Message{SendingTime: r.lastTime + 1}, r, ref, matched); err != nil || p.State != state {
			t.Fatalf("at %d: %s, want %s, %v", at, p.State, state, err)
		}
	}
	security(1, 119, "S")
	snapshot(2, true, blocked)
	security(4, 17, "N")
	snapshot(4, true, waiting)
	snapshot(5, true, baseline)
	snapshot(7, false, baseline)
	snapshot(9, true, verified)
	security(12, 18, "NA")
	snapshot(11, true, blocked) // статус сменился между фрагментами W
	security(13, 17, "N")
	snapshot(14, true, baseline)
	market(16, 101)
	market(17, 105)
	snapshot(18, true, blocked)
	market(20, 102)
	snapshot(21, true, baseline)
	snapshot(23, true, verified)
	changed := *d
	changed.Tick = decimal.NewFromInt(1)
	if sameTerms(d, &changed) {
		t.Fatal("не замечена смена шага")
	}
	ref.Latest = &changed
	if err := p.invalidate(Message{SendingTime: phaseClock + 26}, &changed, "definition", 17, "N"); err != nil {
		t.Fatal(err)
	}
	snapshot(25, true, waiting)
	snapshot(27, true, waiting)
	ref.atSnapshot = &changed
	snapshot(29, true, baseline)
	snapshot(31, true, verified)
	p.gapThrough = 21
	if err := p.invalidate(Message{SendingTime: phaseClock + 33}, &changed, "gap", 0, ""); err != nil {
		t.Fatal(err)
	}
	snapshot(34, true, waiting)
	r.watermark = 21
	snapshot(36, false, baseline)
	snapshot(38, true, verified)
	market(40, 109)
	market(41, 105)
	snapshot(42, true, blocked)
	for _, code := range []int64{103, 999} {
		if err := p.status(Message{Template: SessionStatus, TradingStatus: code, SendingTime: phaseClock + 44}, d); err == nil {
			t.Fatalf("код %d принят", code)
		}
	}
}

func TestRecoveryBoundaries(t *testing.T) {
	r := Review{Board: "CETS", Symbol: "GLDRUB_TOM", AllowRecovery: true}
	feed := func(m Message, stamp uint64) {
		t.Helper()
		m.SendingTime = phaseClock + stamp
		if err := r.Feed(m); err != nil {
			t.Fatal(err)
		}
	}
	feed(snap(0, Entry{Kind: "J"}), 0)
	for _, i := range []int64{1, 3} {
		if err := r.noteGap(uint32(100+i), uint32(100+i)); err != nil {
			t.Fatal(err)
		}
		t0 := uint64(i) * 10
		entry := row(i, "order", 0, 10)
		feed(snap(i, entry), t0)
		feed(snap(i, entry), t0+1)
		idx := len(r.RecoveryHistory) - 1
		if r.Finish() == nil || r.RecoveryHistory[idx].Confirmed != 0 {
			t.Fatal("повтор без изменений принят за сверку")
		}
		next := row(i+1, "order", 1, 9)
		feed(Message{Entries: []Entry{next}}, t0+2)
		feed(snap(i+1, next), t0+3)
		want := Recovery{Previous: i - 1, Missing: i, Base: i, BaseTime: phaseClock + t0, Confirmed: i + 1, ConfirmedTime: phaseClock + t0 + 3}
		if err := r.Finish(); err != nil || r.RecoveryHistory[idx] != want {
			t.Fatal(r.RecoveryHistory, err)
		}
	}
	if len(r.RecoveryHistory) != 2 || r.RecoveryHistory[0].Confirmed != 2 {
		t.Fatal(r.RecoveryHistory)
	}
}

func TestPhaseTiesAndReset(t *testing.T) {
	d := &Instrument{Rule: Rule{Board: "TQBR", Period: "N", Status: 17}}
	checked, err := sendingTime(phaseClock)
	if err != nil {
		t.Fatal(err)
	}
	for _, code := range []int64{100, 101, 103, 109, 110, 112} {
		p := Phase{State: verified, securityKnown: true, normal: true, verifiedAt: checked}
		err := p.status(Message{SendingTime: phaseClock, Template: SessionStatus, TradingStatus: code}, d)
		if (err != nil) != (code == 103 || code == 110) || !p.verifiedAt.IsZero() || p.State == verified {
			t.Fatalf("код %d: %+v %v", code, p, err)
		}
	}
	for _, auction := range []int64{-1, 0, 1} {
		var p Phase
		err := p.status(Message{SendingTime: phaseClock, Template: SecurityStatus, Period: "N", SecurityStatus: 17, Auction: auction}, d)
		if err != nil || p.ready(d) != (auction <= 0) {
			t.Fatal(auction, p, err)
		}
	}
}

func TestPhaseIncompleteTail(t *testing.T) {
	r := Review{Matched: 1, assembling: book{}}
	l, err := NewLines("equity", &r)
	if err != nil {
		t.Fatal(err)
	}
	l.Reference = &Reference{CompleteCycles: 1, Statuses: LineStats{last: 1}, Phase: Phase{State: verified}}
	l.Snapshots.last = 123
	l.lastTime = phaseClock
	if err := l.Finish(); err != nil {
		t.Fatal(err)
	}
	p := l.Reference.Phase
	if r.Incomplete != 1 || p.State == verified || len(p.History) != 1 || p.History[0].Kind != "fragment_loss" {
		t.Fatal(p)
	}
}
