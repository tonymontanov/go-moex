package plaza

import (
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"testing"
)

func recorded(t *testing.T) *Replica {
	t.Helper()
	f, err := os.Open("testdata/private-session.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	d := json.NewDecoder(f)
	var header struct{ Account string }
	if err := d.Decode(&header); err != nil {
		t.Fatal(err)
	}
	r := NewReplica(header.Account)
	for {
		var e Event
		if err := d.Decode(&e); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if e.Kind == "end" {
			break
		}
		if err := r.Apply(e); err != nil {
			t.Fatal(err)
		}
		if e.Stream == Positions && e.Kind == "online" {
			if _, reason := r.Snapshot(); reason == "" {
				t.Fatal("unpublished order snapshot accepted")
			}
		}
	}
	return r
}

func TestRecordedReplication(t *testing.T) {
	r := recorded(t)
	got, reason := r.Snapshot()
	if reason != "" || got.Account != "TEST001" || len(got.Orders) != 1 || got.Orders[0].Order != 901 || got.Orders[0].Remaining != 3 || got.Orders[0].Price != "123.456" || len(got.Deals) != 1 || got.Deals[0].BuyOrder != 901 || len(got.Positions) != 1 || got.Positions[0].Quantity != -3 {
		t.Fatalf("snapshot %#v; %s", got, reason)
	}
	for _, e := range []Event{{Stream: Trades, Kind: "begin"}, {Stream: Trades, Kind: "row", Table: "orders_log", Row: &Row{ID: 4, Rev: 52, Order: 901, Action: 0}}, {Stream: Trades, Kind: "commit"}} {
		if err := r.Apply(e); err != nil {
			t.Fatal(err)
		}
		if e.Kind != "commit" {
			if _, reason := r.Snapshot(); reason == "" {
				t.Fatal("uncommitted data visible")
			}
		}
	}
	got, reason = r.Snapshot()
	if reason != "" || len(got.Orders) != 0 {
		t.Fatal(got, reason)
	}
}

func TestLostContinuity(t *testing.T) {
	for _, event := range []Event{{Stream: Trades, Kind: "life", Value: 21}, {Stream: Trades, Kind: "clear", Table: "orders_log", Value: 55}, {Stream: Positions, Kind: "close"}} {
		r := recorded(t)
		if err := r.Apply(event); err != nil {
			t.Fatal(err)
		}
		if event.Kind == "life" {
			if err := r.Apply(Event{Stream: Trades, Kind: "online"}); err != nil {
				t.Fatal(err)
			}
		}
		if _, reason := r.Snapshot(); reason == "" {
			t.Fatalf("accepted stale snapshot after %#v", event)
		}
	}
}

func TestDeleteAndClear(t *testing.T) {
	r := recorded(t)
	for _, event := range []Event{{Stream: Positions, Kind: "clear", Table: "position", Value: 22}, {Stream: Positions, Kind: "begin"}, {Stream: Positions, Kind: "row", Table: "position", Row: &Row{ID: 10, Rev: 23, Removed: true}}, {Stream: Positions, Kind: "commit"}} {
		if err := r.Apply(event); err != nil {
			t.Fatal(err)
		}
		if event.Kind == "clear" {
			snap, reason := r.Snapshot()
			if reason != "" || len(snap.Positions) != 1 {
				t.Fatal("clear deleted equal revision")
			}
		}
	}
	snap, reason := r.Snapshot()
	if reason != "" || len(snap.Positions) != 0 {
		t.Fatal(snap, reason)
	}
	if err := r.Apply(Event{Stream: Trades, Kind: "row", Table: "orders_log", Row: &Row{ID: 4, Rev: 55}}); err == nil {
		t.Fatal("accepted out-of-transaction row")
	}
}

func TestResetRequiresFreshOrderLog(t *testing.T) {
	r := recorded(t)
	if err := r.Apply(Event{Stream: Trades, Kind: "clear", Table: "orders_log", Value: math.MaxInt64}); err == nil {
		t.Fatal("live revision reset accepted")
	}
	for _, e := range []Event{
		{Stream: Positions, Kind: "clear", Table: "position", Value: math.MaxInt64},
		{Stream: Positions, Kind: "begin"},
		{Stream: Positions, Kind: "row", Table: "position", Row: &Row{ID: 1, Rev: 1, Instrument: 222, Quantity: 7}},
		{Stream: Positions, Kind: "commit"},
	} {
		if err := r.Apply(e); err != nil {
			t.Fatal(err)
		}
	}
	snap, reason := r.Snapshot()
	if reason != "" || len(snap.Positions) != 1 || snap.Positions[0].Quantity != 7 {
		t.Fatal(snap, reason)
	}
}

func TestEmptyAccountNeedsEvidence(t *testing.T) {
	r := recorded(t)
	for _, e := range []Event{
		{Stream: Book, Kind: "clear", Table: "orders", Value: 100},
		{Stream: Trades, Kind: "clear", Table: "orders_log", Value: 52},
		{Stream: Trades, Kind: "clear", Table: "user_deal", Value: 100},
		{Stream: Positions, Kind: "clear", Table: "position", Value: 100},
		{Stream: Book, Kind: "begin"},
		{Stream: Book, Kind: "row", Table: "info", Row: &Row{ID: 2, Rev: 9, Publication: 1, TradesRev: 60, TradesLife: 20}},
		{Stream: Book, Kind: "commit"},
	} {
		if err := r.Apply(e); err != nil {
			t.Fatal(err)
		}
	}
	if _, reason := r.Snapshot(); reason != "no private rows corroborate the selected account" {
		t.Fatal(reason)
	}
}

func TestExplicitPosition(t *testing.T) {
	s, why := recorded(t).Snapshot()
	if why != "" {
		t.Fatal(why)
	}
	s.LatestEventSession = 11764
	if _, err := s.ExplicitPosition(222); err == nil {
		t.Fatal("из старого журнала получен начальный остаток")
	}
	row := s.Positions[0]
	row.Quantity = 0
	before, _ := json.Marshal(row)
	row.openingKnown = true
	row.tradeOpening = -3
	row.calendarOpening = 5
	after, _ := json.Marshal(row)
	if string(before) != string(after) {
		t.Fatal("изменился формат записи 1")
	}
	s.Positions = []Row{row}
	pos, err := s.ExplicitPosition(222)
	if err != nil || pos.Current != 0 || pos.TradeOpening != -3 || pos.CalendarOpening != 5 || pos.Revision != 22 {
		t.Fatal(pos, err)
	}
	raw, _ := json.Marshal(pos)
	var fields map[string]int64
	if err = json.Unmarshal(raw, &fields); err != nil || len(fields) != 7 || fields["xopen_qty"] != -3 || fields["xday_open_qty"] != 5 {
		t.Fatal(string(raw))
	}
	if _, err = s.ExplicitPosition(223); err == nil {
		t.Fatal("чужой инструмент")
	}
	removed := row
	removed.Removed = true
	for _, rows := range [][]Row{nil, {row, row}, {removed}} {
		s.Positions = rows
		if _, err = s.ExplicitPosition(222); err == nil {
			t.Fatal(rows)
		}
	}
	s.Positions = []Row{row}
	s.complete = false
	if _, err = s.ExplicitPosition(222); err == nil {
		t.Fatal("незавершённый снимок")
	}
}

func TestExplicitPositionSession(t *testing.T) {
	s, why := recorded(t).Snapshot()
	if why != "" {
		t.Fatal(why)
	}
	s.LatestEventSession = 11764
	row := &s.Positions[0]
	row.openingKnown = true
	for _, session := range []int32{0, s.LatestEventSession} {
		row.Session = session
		pos, err := s.ExplicitPosition(row.Instrument)
		if err != nil || pos.Session != s.LatestEventSession {
			t.Fatalf("row session %d: got %+v, %v", session, pos, err)
		}
	}
	row.Session = s.LatestEventSession - 1
	if pos, err := s.ExplicitPosition(row.Instrument); err == nil || pos != (PositionQuantities{}) {
		t.Fatalf("row session %d conflicts with snapshot session %d: got %+v, %v", row.Session, s.LatestEventSession, pos, err)
	}
}

func TestVisiblePositions(t *testing.T) {
	s, why := recorded(t).Snapshot()
	if why != "" {
		t.Fatal(why)
	}
	s.LatestEventSession = 11764
	one := Row{ID: 1, Rev: 7, Instrument: 222, Quantity: 0, openingKnown: true}
	two := Row{ID: 2, Rev: 9, Instrument: 333, Quantity: -4, openingKnown: true, tradeOpening: -2, calendarOpening: -1}
	s.Positions = []Row{two, one}
	all, e := s.VisiblePositions()
	if e != nil || len(all) != 2 || all[0].Instrument != 222 || all[1].Current != -4 || all[1].TradeOpening != -2 || all[1].CalendarOpening != -1 || s.Positions[0] != two {
		t.Fatal(e, all)
	}
	for _, change := range []func(*Snapshot){
		func(s *Snapshot) { s.Positions = nil }, func(s *Snapshot) { s.complete = false }, func(s *Snapshot) { s.Positions[1].Instrument = 333 },
		func(s *Snapshot) { s.Positions[0].openingKnown = false }, func(s *Snapshot) { s.Positions[0].Session = 11763 }, func(s *Snapshot) { s.Positions[1].Removed = true },
	} {
		v := s
		v.Positions = []Row{two, one}
		change(&v)
		if rows, e := v.VisiblePositions(); e == nil || rows != nil {
			t.Fatal("неполный набор")
		}
	}
}

func TestOrderPublicationInProgress(t *testing.T) {
	for _, tc := range []struct {
		name     string
		id, life int64
		state    int8
	}{
		{"refresh", 2, 20, 0}, {"other_life", 2, 21, 0}, {"duplicate", 3, 20, 0}, {"invalid", 2, 20, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := recorded(t)
			apply := func(row Row) {
				t.Helper()
				for _, event := range []Event{{Stream: Book, Kind: "begin"}, {Stream: Book, Kind: "row", Table: "info", Row: &row}, {Stream: Book, Kind: "commit"}} {
					if err := r.Apply(event); err != nil {
						t.Fatal(err)
					}
				}
			}
			apply(Row{ID: tc.id, Rev: 3, Publication: tc.state, TradesLife: tc.life, TradesRev: 50})
			s, why := r.Snapshot()
			if why == "" || s.Complete() || (why == "order publication in progress") != (tc.name == "refresh") {
				t.Fatal(why)
			}
			if tc.name == "refresh" {
				apply(Row{ID: 2, Rev: 4, Publication: 1, TradesLife: 20, TradesRev: 50})
				if s, why = r.Snapshot(); why != "" || !s.Complete() {
					t.Fatal(why)
				}
			}
		})
	}
}
