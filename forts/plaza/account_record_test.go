package plaza

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

func TestAccountRecord(t *testing.T) {
	for _, mode := range []string{"explicit", "absent", "empty", "renew"} {
		t.Run(mode, func(t *testing.T) {
			var buf bytes.Buffer
			w, e := NewAccountRecorder(&buf, "TEST001")
			if e != nil {
				t.Fatal(e)
			}
			write := func(e Event) {
				t.Helper()
				if err := w.WriteEvent(e); err != nil {
					t.Fatal(err)
				}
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
			view, events, e := AccountEvents(bytes.NewReader(buf.Bytes()), "TEST001", 1024)
			if e != nil || !reflect.DeepEqual(view, got) || len(events) == 0 || events[0].Received != got.Start || events[len(events)-1].Received != got.End {
				t.Fatal("границы записи", e)
			}
			r := NewParticipantReplica("TEST001")
			for _, event := range events {
				if err := r.Apply(event.Event); err != nil {
					t.Fatal(err)
				}
			}
			snap, _ := r.Snapshot()
			funds, ok := r.ParticipantFunds()
			if !ok || funds != got.Funds || !reflect.DeepEqual(snap, got.Snapshot) {
				t.Fatal("расхождение реплики")
			}
			if _, partial, e := AccountEvents(bytes.NewReader(buf.Bytes()), "TEST001", len(events)-1); e == nil || partial != nil {
				t.Fatal("ограничение")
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
			for _, bad := range [][]byte{buf.Bytes()[:buf.Len()-1], append(bytes.Clone(buf.Bytes()), ' '), bytes.Replace(buf.Bytes(), []byte("1500.11"), []byte("1500.10"), 1), bytes.Replace(buf.Bytes(), []byte(`"version":2`), []byte(`"version":1,"version":2`), 1)} {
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
	for _, mode := range []string{"changed", "rollback", "reopen", "same", "opening"} {
		r := recorded(t)
		v, _ := r.Snapshot()
		row := v.Positions[0]
		if mode == "reopen" {
			if err := r.Apply(Event{Stream: Positions, Kind: "life", Value: v.Cursors[Positions].Life}); err != nil {
				t.Fatal(err)
			}
		}
		if mode == "opening" {
			row.openingKnown = true
		} else if mode != "same" {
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
		if (err == nil) != (mode == "same" || mode == "rollback") {
			t.Fatal(mode, err)
		}
		if err != nil {
			if _, why := r.Snapshot(); why == "" {
				t.Fatal("расхождение не отозвало срез")
			}
		}
	}
}
