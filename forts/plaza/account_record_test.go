package plaza

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
)

func TestAccountRecord(t *testing.T) {
	for _, mode := range []string{"explicit", "absent", "empty"} {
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
			first, e := w.Finish()
			if e != nil || bytes.Contains(buf.Bytes(), []byte("foreign")) {
				t.Fatal(e)
			}
			got, e := ReplayAccount(bytes.NewReader(buf.Bytes()), "TEST001")
			if e != nil || got.Start != first.Start || got.End != first.End || got.Funds != first.Funds || got.Funds.Revision != 2 || got.Funds.Life != 40 || got.Funds.Free != "1500.11" || got.Empty != (mode == "empty") || got.Empty == got.Snapshot.Complete() {
				t.Fatal(got, e)
			}
			pos, e := got.Snapshot.ExplicitPosition(222)
			if mode == "explicit" {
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
				if _, e = ReplayAccount(bytes.NewReader(bad), "TEST001"); e == nil {
					t.Fatal("повреждённая запись")
				}
			}
		})
	}
}
