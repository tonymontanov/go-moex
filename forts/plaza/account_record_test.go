package plaza

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"os"
	"reflect"
	"testing"
	"time"
)

// Exercise the existing v2 wire representation independently of the recorder's
// clock and of the final snapshot, which loses intermediate and deleted rows.
func TestAccountRecordV2Projection(t *testing.T) {
	const at = int64(1797897600123456789)
	money := ParticipantMoney{Free: "999999999999999999999999.99", Blocked: "0.00", VMReserve: "-0.01", LimitsSet: true, Moment: "2026-12-21T23:59:59.999"}
	r := NewParticipantReplica("TEST001")
	out := AccountRecord{Last: make(map[Stream]time.Time)}
	for i, frame := range []accountFrame{
		{Event: Event{Stream: Positions, Kind: "life", Value: 33}},
		{Event: Event{Stream: Positions, Kind: "begin"}},
		{Event: Event{Stream: Positions, Kind: "row", Table: "position", Row: &Row{ID: math.MaxInt64, Rev: 1<<53 + 1, Instrument: 222, Quantity: math.MinInt64}}, Opening: &accountOpening{math.MaxInt64, -2}},
		{Event: Event{Stream: Positions, Kind: "commit"}},
		{Event: Event{Stream: Participant, Kind: "life", Value: 44}},
		{Event: Event{Stream: Participant, Kind: "begin"}},
		{Event: Event{Stream: Participant, Kind: "row", Table: "part", Row: &Row{ID: 73, Rev: math.MaxInt64 - 1}}, Funds: &money},
		{Event: Event{Stream: Participant, Kind: "commit"}},
		{Event: Event{Stream: Participant, Kind: "begin"}},
		{Event: Event{Stream: Participant, Kind: "row", Table: "part", Row: &Row{ID: 73, Rev: math.MaxInt64, Removed: true}}},
		{Event: Event{Stream: Participant, Kind: "clear", Table: "part", Value: math.MaxInt64}},
		{Event: Event{Stream: Participant, Kind: "rollback"}},
	} {
		frame.At = at + int64(i)
		raw, err := json.Marshal(frame)
		if err != nil {
			t.Fatal(err)
		}
		var got accountFrame
		if err := json.Unmarshal(raw, &got); err != nil || !reflect.DeepEqual(frame, got) {
			t.Fatal(i, got, err)
		}
		if err := got.apply(r, &out); err != nil || out.End.UnixNano() != frame.At {
			t.Fatal(i, out.End, err)
		}
	}
	pos := r.states[Positions].rows("position")[0]
	part := r.states[Participant].rows("part")[0]
	if !pos.openingKnown || pos.tradeOpening != math.MaxInt64 || pos.calendarOpening != -2 || pos.Quantity != math.MinInt64 ||
		part.funds == nil || *part.funds != money || part.ID != 73 || part.Rev != math.MaxInt64-1 {
		t.Fatal(pos, part)
	}
}

func BenchmarkAccountRecord(b *testing.B) {
	w, err := NewAccountRecorder(io.Discard, "TEST001")
	if err != nil {
		b.Fatal(err)
	}
	for _, stream := range []Stream{Positions, Participant} {
		if err := w.WriteEvent(Event{Stream: stream, Kind: "life", Value: 1}); err != nil {
			b.Fatal(err)
		}
	}
	pos := Row{ID: 1, Instrument: 222, Quantity: 7, openingKnown: true, tradeOpening: 5}
	part := Row{ID: 2, funds: &ParticipantMoney{Free: "100.01", Blocked: "7.20", VMReserve: "-1.00", Moment: "2026-12-22T09:00:00.001"}}
	events := []Event{
		{Stream: Positions, Kind: "begin"}, {Stream: Positions, Kind: "row", Table: "position", Row: &pos}, {Stream: Positions, Kind: "commit"},
		{Stream: Participant, Kind: "begin"}, {Stream: Participant, Kind: "row", Table: "part", Row: &part}, {Stream: Participant, Kind: "commit"},
	}
	for b.Loop() {
		pos.Rev++
		part.Rev++
		for _, e := range events {
			if err := w.WriteEvent(e); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func TestAccountRecordParticipantCursor(t *testing.T) {
	w, err := NewAccountRecorder(io.Discard, "TEST001")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []Event{
		{Stream: Participant, Kind: "life", Value: 45},
		{Stream: Participant, Kind: "online"},
		{Stream: Participant, Kind: "begin"},
		{Stream: Participant, Kind: "row", Table: "part", Row: &Row{ID: 73, Rev: 7, funds: &ParticipantMoney{Free: "10.00", Blocked: "0", VMReserve: "0", Moment: "2026-12-22T09:00:00.001"}}},
		{Stream: Participant, Kind: "row", Table: "part", Row: &Row{ID: 74, Rev: 9, Removed: true}},
		{Stream: Participant, Kind: "commit"},
	} {
		if err := w.WriteEvent(e); err != nil {
			t.Fatal(err)
		}
	}
	snap, _ := w.replica.Snapshot()
	funds, ok := w.replica.ParticipantFunds()
	c := snap.Cursors[Participant]
	if !ok || funds.Revision != 7 || len(snap.Cursors) != 4 || !c.Online || c.Life != 45 || c.Revisions["part"] != 9 {
		t.Error("PART table cursor and selected row", c, funds)
	}
	last := w.out.Last[Participant]
	for _, e := range []Event{{Stream: Participant, Kind: "begin"}, {Stream: Participant, Kind: "clear", Table: "part", Value: math.MaxInt64}} {
		if err := w.WriteEvent(e); err != nil {
			t.Fatal(err)
		}
	}
	if w.out.Last[Participant] != last {
		t.Error("uncommitted clear advanced Last")
	}
	if err := w.WriteEvent(Event{Stream: Participant, Kind: "rollback"}); err != nil {
		t.Fatal(err)
	}
	after, _ := w.replica.Snapshot()
	if !reflect.DeepEqual(after.Cursors, snap.Cursors) || w.out.Last[Participant] != w.out.End {
		t.Fatal("rollback changed cursor or lost boundary time")
	}
}

func TestAccountRecordReceivedTime(t *testing.T) {
	var buf bytes.Buffer
	w, err := NewAccountRecorder(&buf, "TEST001")
	if err != nil {
		t.Fatal(err)
	}
	life := Event{Stream: Positions, Kind: "life", Value: 45, ReceivedNS: 100}
	legacy, err := json.Marshal(life)
	if err != nil || string(legacy) != `{"stream":"FORTS_POS_REPL","kind":"life","value":45}` {
		t.Fatal("v1 changed", string(legacy), err)
	}
	for _, e := range []Event{life, {Stream: Positions, Kind: "online", ReceivedNS: 100}} {
		if err := w.WriteEvent(e); err != nil {
			t.Fatal(err)
		}
	}
	before := buf.Len()
	for _, ns := range []int64{99, 101} {
		if err := w.WriteEvent(Event{Stream: Positions, Kind: "begin", ReceivedNS: ns}); err == nil || buf.Len() != before {
			t.Fatal("recording continued after a clock regression")
		}
	}
}

func TestAccountRecord(t *testing.T) {
	for _, mode := range []string{"explicit", "absent", "empty", "renew"} {
		t.Run(mode, func(t *testing.T) {
			var buf bytes.Buffer
			w, e := NewAccountRecorder(&buf, "TEST001")
			if e != nil {
				t.Fatal(e)
			}
			var source []RecordedEvent
			write := func(e Event) {
				t.Helper()
				e.ReceivedNS = 1797897600123456789 + int64(len(source))
				if err := w.WriteEvent(e); err != nil {
					t.Fatal(err)
				}
				if e.Row != nil && e.Row.Removed {
					e.Row = &Row{ID: e.Row.ID, Rev: e.Row.Rev, Removed: true}
				}
				source = append(source, RecordedEvent{Event: e, Received: time.Unix(0, e.ReceivedNS).UTC()})
			}
			f, e := os.Open("testdata/private-session.ndjson")
			if e != nil {
				t.Fatal(e)
			}
			defer f.Close()
			d := json.NewDecoder(f)
			var h RecordHeader
			if d.Decode(&h) != nil {
				t.Fatal("header")
			}
			for {
				var e Event
				if d.Decode(&e) != nil {
					t.Fatal("event")
				}
				if e.Kind == "end" {
					break
				}
				if mode == "empty" && e.Kind == "row" && e.Table != "info" {
					continue
				}
				if mode == "explicit" && e.Table == "position" && e.Row != nil {
					e.Row.openingKnown = true
					e.Row.tradeOpening = -2
				}
				write(e)
			}
			write(Event{Stream: Trades, Kind: "begin"})
			write(Event{Stream: Trades, Kind: "row", Table: "sys_events", Row: &Row{ID: 1, Rev: 1, Session: 100}})
			write(Event{Stream: Trades, Kind: "commit"})
			write(Event{Stream: Participant, Kind: "life", Value: 40})
			write(Event{Stream: Participant, Kind: "begin"})
			write(Event{Stream: Participant, Kind: "row", Table: "part", Row: &Row{ID: 11, Rev: 2, funds: &ParticipantMoney{Free: "1500.11", Blocked: "0", VMReserve: "-1.10", Moment: "2026-12-16T17:32:45.123", LimitsSet: true}}})
			if w.Ready() {
				t.Fatal("незавершённая транзакция")
			}
			write(Event{Stream: Participant, Kind: "commit"})
			write(Event{Stream: Participant, Kind: "online"})
			write(Event{Stream: Participant, Kind: "begin"})
			write(Event{Stream: Participant, Kind: "row", Table: "part", Row: &Row{ID: 11, Rev: 3, Removed: true, funds: &ParticipantMoney{Free: "foreign"}}})
			write(Event{Stream: Participant, Kind: "rollback"})
			if mode == "renew" {
				write(Event{Stream: Positions, Kind: "close"})
				write(Event{Stream: Positions, Kind: "life", Value: 31})
				write(Event{Stream: Positions, Kind: "begin"})
				write(Event{Stream: Positions, Kind: "row", Table: "position", Row: &Row{ID: 10, Rev: 1, Instrument: 222, Quantity: 5, openingKnown: true, tradeOpening: 3}})
				write(Event{Stream: Positions, Kind: "commit"})
				if w.Ready() {
					t.Fatal("нет ONLINE")
				}
				write(Event{Stream: Positions, Kind: "online"})
			}
			first, e := w.Finish()
			if e != nil || bytes.Contains(buf.Bytes(), []byte("foreign")) {
				t.Fatal(e)
			}
			got, e := ReplayAccount(bytes.NewReader(buf.Bytes()), "TEST001")
			if e != nil || got.Start != first.Start || got.End != first.End || got.Funds != first.Funds || got.Funds.Revision != 2 || got.Funds.Life != 40 || got.Funds.Free != "1500.11" || got.Empty != (mode == "empty") || got.Empty == got.Snapshot.Complete() {
				t.Fatal(got, e)
			}
			view, events, e := AccountEvents(bytes.NewReader(buf.Bytes()), "TEST001", len(source))
			if e != nil || !reflect.DeepEqual(view, got) || !reflect.DeepEqual(events, source) || len(events) == 0 || events[0].Received != got.Start || events[len(events)-1].Received != got.End {
				t.Fatal("границы записи", e)
			}
			if got.MissingFields != (mode == "absent" || mode == "renew") {
				t.Fatal("lost missing field evidence", got.MissingFields)
			}
			r := NewParticipantReplica("TEST001")
			for _, event := range events {
				if row := event.Row; row != nil {
					trade, day, known := row.PositionOpening()
					money, present := row.ParticipantMoney()
					if known != row.openingKnown || trade != row.tradeOpening || day != row.calendarOpening ||
						present != (row.funds != nil) || present && money != *row.funds {
						t.Fatal("source fields", event)
					}
				}
				if err := r.Apply(event.Event); err != nil {
					t.Fatal(err)
				}
			}
			snap, _ := r.Snapshot()
			funds, ok := r.ParticipantFunds()
			if !ok || funds != got.Funds || !reflect.DeepEqual(snap, got.Snapshot) {
				t.Fatal("расхождение реплики")
			}
			for _, limit := range []int{-1, 0, len(events) - 1} {
				if out, partial, e := AccountEvents(bytes.NewReader(buf.Bytes()), "TEST001", limit); e == nil || partial != nil || !reflect.DeepEqual(out, AccountRecord{}) {
					t.Fatal("event limit", limit)
				}
			}
			pos, e := got.Snapshot.ExplicitPosition(222)
			if got.Interrupted != (mode == "renew") {
				t.Fatal("пропущена граница")
			}
			if mode == "renew" {
				if e != nil || pos.TradeOpening != 3 || pos.Current != 5 || pos.Life != 31 || pos.Revision != 1 {
					t.Fatal(pos, e)
				}
			} else if mode == "explicit" {
				if e != nil || pos.TradeOpening != -2 || pos.CalendarOpening != 0 || pos.Current != -3 || pos.Revision != 22 {
					t.Fatal(pos, e)
				}
			} else if e == nil {
				t.Fatal("придумано открытие")
			}
			if _, e = ReplayAccount(bytes.NewReader(buf.Bytes()), "OTHER01"); e == nil {
				t.Fatal("чужой раздел")
			}
			if _, e = Replay(bytes.NewReader(buf.Bytes()), "TEST001"); e == nil {
				t.Fatal("v2 принят как v1")
			}
			for _, bad := range [][]byte{
				buf.Bytes()[:buf.Len()-1], buf.Bytes()[:buf.Len()/2], append(bytes.Clone(buf.Bytes()), ' '),
				bytes.Replace(buf.Bytes(), []byte("1500.11"), []byte("1500.10"), 1),
				bytes.Replace(buf.Bytes(), []byte(`"version":2`), []byte(`"version":1,"version":2`), 1),
			} {
				if _, partial, e := AccountEvents(bytes.NewReader(bad), "TEST001", 1024); e == nil || partial != nil {
					t.Fatal("частичные данные")
				}
				if _, e = ReplayAccount(bytes.NewReader(bad), "TEST001"); e == nil {
					t.Fatal("повреждённая запись")
				}
			}
		})
	}
}

func TestPositionConflict(t *testing.T) {
	for _, mode := range []string{"changed", "rollback", "reopen", "same", "opening", "clear", "deleted", "regressed", "new_life"} {
		r := recorded(t)
		v, _ := r.Snapshot()
		row := v.Positions[0]
		switch mode {
		case "reopen", "new_life":
			life := v.Cursors[Positions].Life
			if mode == "new_life" {
				life++
				row.Rev = 1
			}
			if err := r.Apply(Event{Stream: Positions, Kind: "life", Value: life}); err != nil {
				t.Fatal(err)
			}
		case "clear":
			if err := r.Apply(Event{Stream: Positions, Kind: "clear", Table: "position", Value: math.MaxInt64}); err != nil {
				t.Fatal(err)
			}
		case "deleted":
			row = Row{ID: row.ID, Rev: row.Rev, Removed: true}
		case "regressed":
			row.Rev--
		}
		if mode == "opening" {
			row.openingKnown = true
		} else if mode != "same" && mode != "deleted" {
			row.Quantity++
		}
		for _, e := range []Event{{Stream: Positions, Kind: "begin"}, {Stream: Positions, Kind: "row", Table: "position", Row: &row}} {
			if err := r.Apply(e); err != nil {
				t.Fatal(err)
			}
		}
		end := "commit"
		if mode == "rollback" {
			end = "rollback"
		}
		err := r.Apply(Event{Stream: Positions, Kind: end})
		if (err == nil) != (mode == "same" || mode == "rollback" || mode == "new_life") {
			t.Fatal(mode, err)
		}
		if mode == "new_life" {
			if err := r.Apply(Event{Stream: Positions, Kind: "online"}); err != nil {
				t.Fatal(err)
			}
			got, why := r.Snapshot()
			if why != "" || got.Cursors[Positions].Revisions["position"] != 1 || !reflect.DeepEqual(got.Positions, []Row{row}) {
				t.Fatal("new life reused position history", got, why)
			}
		}
		if err != nil {
			if _, why := r.Snapshot(); why == "" {
				t.Fatal("расхождение не отозвало срез")
			}
		}
	}
}
