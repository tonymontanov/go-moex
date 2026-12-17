package plaza

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestPositionSurvey(t *testing.T) {
	for _, tc := range []struct {
		state                              string
		multiple, missing, shared, noLogin bool
		rows                               int
	}{
		{"single_visible", false, false, false, false, 1},
		{"missing", false, true, false, false, 0},
		{"ambiguous", true, false, false, false, 0},
		{"shared", false, false, true, false, 0},
		{"", false, false, false, true, 0},
	} {
		idx, err := positionSurvey(t.Context(), func(emit func(Event) error) error {
			for _, s := range []Stream{positionIndex, settlementIndex, Trades} {
				for _, e := range []Event{{Stream: s, Kind: "life", Value: 9}, {Stream: s, Kind: "begin"}} {
					if err := emit(e); err != nil {
						return err
					}
				}
				row := func(table string, v Row) {
					if e := emit(Event{Stream: s, Kind: "row", Table: table, Row: &v}); e != nil {
						t.Fatal(e)
					}
				}
				if s == Trades {
					row("sys_events", Row{ID: 1, Rev: 92, eventType: 36, eventName: "start_of_calendar_date"})
				} else if s == positionIndex {
					row("info", Row{ID: 1, Rev: 1, TradesLife: 23, TradesRev: 92})
					row("position_sa", Row{ID: 1, Rev: 1, settlement: "HIDDEN"})
					row("position_sa", Row{ID: 2, Rev: 2, settlement: "FOREIGN"})
					row("position", Row{ID: 1, Rev: 1, Instrument: 12})
					row("position", Row{ID: 2, Rev: 2, Instrument: 2})
				} else {
					if !tc.noLogin {
						row("user", Row{ID: 1, Rev: 1})
					}
					if !tc.missing {
						row("fut_settlement_account", Row{ID: 1, Rev: 1, settlement: "HIDDEN", selectedClient: true})
					}
					if tc.multiple || tc.shared {
						row("fut_settlement_account", Row{ID: 2, Rev: 2, settlement: "HIDDEN", selectedClient: tc.multiple})
					}
				}
				for _, e := range []Event{{Stream: s, Kind: "commit"}, {Stream: s, Kind: "online"}} {
					if err := emit(e); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if tc.noLogin {
			if err == nil {
				t.Fatal("нет привязки")
			}
			continue
		}
		if err != nil || idx.SettlementBinding != tc.state || idx.SettlementRows != tc.rows || len(idx.Client) != 2 || idx.Client[0] != 2 || idx.TradesRevision != 92 || idx.CalendarBoundary != "life_mismatch" {
			t.Fatal(tc, idx, err)
		}
		raw, _ := json.Marshal(idx)
		if bytes.Contains(raw, []byte("HIDDEN")) || bytes.Contains(raw, []byte("FOREIGN")) {
			t.Fatal("код в отчёте")
		}
	}
}

func TestCalendarBoundary(t *testing.T) {
	events := &table{rows: map[int64]Row{}}
	deals := &table{rows: map[int64]Row{1: {Rev: 12}, 2: {Rev: 19}}}
	trade := &streamState{life: 77, tables: map[string]*table{"sys_events": events, "user_deal": deals}}
	check := func(want string, cleared bool) {
		t.Helper()
		idx := PositionIndex{TradesLife: 77, TradesRevision: 15}
		idx.checkCalendar(trade)
		if idx.CalendarBoundary != want || idx.DealHistoryCleared != cleared || (want == "matched") != (idx.DealsAfterBoundary != nil) || idx.DealsAfterBoundary != nil && (*idx.DealsAfterBoundary != 1 || idx.BoundarySession != 42) {
			t.Fatal(idx)
		}
	}
	check("event_missing", false)
	events.floor = 16
	check("event_cleared", false)
	events.floor = 0
	events.rows[1] = Row{Rev: 15, eventType: 36}
	check("event_mismatch", false)
	events.rows[1] = Row{Rev: 15, eventType: 36, eventName: "start_of_calendar_date", Session: 42}
	deals.floor = 16
	check("matched", false)
	deals.floor = 17
	check("matched", true)
	deals.floor = 0
	deals.fullReset = true
	check("matched", true)
}
