package plaza

import (
	"context"
	"math"
	"testing"
	"time"
)

func TestRiskSnapshot(t *testing.T) {
	row := func(table string, id, rev int64, value string, own bool) Event {
		return Event{Stream: riskInfo, Kind: "row", Table: table, Row: &Row{ID: id, Rev: rev, selectedClient: own, riskData: value}}
	}
	read := func(extra ...Event) (RiskParameters, error) {
		return riskSnapshot(context.Background(), false, false, func(emit func(Event) error) error {
			events := []Event{{Stream: riskInfo, Kind: "life", Value: 7}, {Stream: riskInfo, Kind: "begin"},
				row("futures_params", 1, 1, `{"isin_id":"55"}`, true),
				row("base_contracts_params", 2, 3, `{"base_contract_code":"BR"}`, true),
				row("investor", 3, 5, "", false)}
			events = append(events, extra...)
			events = append(events, Event{Stream: riskInfo, Kind: "commit"}, Event{Stream: riskInfo, Kind: "online"})
			for _, e := range events {
				if err := emit(e); err != nil {
					return err
				}
			}
			return nil
		})
	}
	a, e := read()
	if e != nil || a.Life != 7 || len(a.Tables["investor"]) != 0 || len(a.Digest) != 64 {
		t.Fatal(e)
	}
	b, e := read(row("investor", 4, 6, `{"client_risk_level":"1"}`, true))
	if e != nil || len(b.Tables["investor"]) != 1 || b.Digest == a.Digest {
		t.Fatal(e)
	}
	reset := Event{Stream: riskInfo, Kind: "clear", Table: "futures_params", Value: math.MaxInt64}
	c, e := read(reset, row("futures_params", 4, 1, `{"isin_id":"59"}`, true))
	if e != nil || c.Tables["futures_params"][0].Values["isin_id"] != "59" {
		t.Fatal(e)
	}
	for _, bad := range []Event{reset, row("futures_params", 2, 1, `{"isin_id":"56"}`, true),
		{Stream: riskInfo, Kind: "close"}, {Stream: riskInfo, Kind: "online"},
		{Stream: riskInfo, Kind: "row", Table: "futures_params", Row: &Row{ID: 1, Rev: 2, Removed: true}}} {
		if _, e := read(bad); e == nil {
			t.Fatal("неполный или противоречивый срез")
		}
	}
}

func emitRiskFixture(emit func(Event) error, login, unfinished, monitor bool) error {
	streams := []Stream{riskInfo, riskReference}
	if monitor {
		streams = append(streams, riskMonitor)
	}
	for i, stream := range streams {
		rows := []string{"investor", "base_contracts_params", "futures_params"}
		if stream == riskMonitor {
			rows = []string{"rmt_im"}
		}
		if i == 1 {
			rows = []string{"investor", "fut_sess_contents"}
			if login {
				rows = append(rows, "user")
			}
		}
		events := []Event{{Stream: stream, Kind: "life", Value: int64(5 + i)}, {Stream: stream, Kind: "begin"}}
		for _, name := range rows {
			row := Row{ID: 1, Rev: 1, selectedClient: true, riskData: `{"x":"1"}`}
			if stream == riskReference {
				row.riskData = `{"x":"2"}`
			}
			events = append(events, Event{Stream: stream, Kind: "row", Table: name, Row: &row})
		}
		events = append(events, Event{Stream: stream, Kind: "commit"}, Event{Stream: stream, Kind: "online"})
		if unfinished && i == 0 {
			events = append(events, Event{Stream: stream, Kind: "begin"})
		}
		for _, ev := range events {
			if err := emit(ev); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestRiskPair(t *testing.T) {
	read := func(login bool, unfinished bool, monitor bool) (RiskParameters, error) {
		return riskSnapshot(context.Background(), true, monitor, func(emit func(Event) error) error {
			return emitRiskFixture(emit, login, unfinished, monitor)
		})
	}
	for _, args := range [][2]bool{{false, false}, {true, true}} {
		if _, err := read(args[0], args[1], false); err == nil {
			t.Fatal("нет подтверждения двух потоков")
		}
	}
	mon, err := read(true, false, true)
	if err != nil || mon.MonitorLife != 7 || len(mon.Tables["rmt_im"]) != 1 {
		t.Fatal(mon, err)
	}
	out, err := read(true, false, false)
	if err != nil || out.Life != 5 || out.ReferenceLife != 6 || out.Tables["investor"][0].Values["x"] != "1" || out.Tables["reference_investor"][0].Values["x"] != "2" {
		t.Fatal(err)
	}
	if _, ok := out.Tables["reference_user"]; ok {
		t.Fatal("утечка профиля")
	}
}

func TestObserveRisk(t *testing.T) {
	for _, mode := range []string{"quiet", "duplicate", "commit", "rollback", "partial", "conflict", "close", "life", "profile", "lost", "reset", "cancel", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			clock := time.Now()
			out, err := observeRisk(ctx, true, true, time.Second, func() time.Time { return clock }, func(emit func(Event) error, poll func() error) error {
				if err := emitRiskFixture(emit, true, false, true); err != nil {
					return err
				}
				if err := poll(); err != nil {
					return err
				}
				clock = clock.Add(999 * time.Millisecond)
				if err := poll(); err != nil {
					t.Fatal("раннее завершение", err)
				}
				clock = clock.Add(time.Millisecond)
				switch mode {
				case "duplicate", "commit", "partial", "rollback", "conflict":
					rev := int64(2)
					value := `{"x":"42"}`
					if mode == "duplicate" {
						rev = 1
						value = `{"x":"1"}`
					}
					if mode == "conflict" {
						rev = 1
					}
					for _, e := range []Event{{Stream: riskMonitor, Kind: "begin"}, {Stream: riskMonitor, Kind: "row", Table: "rmt_im", Row: &Row{ID: 1, Rev: rev, selectedClient: true, riskData: value}}} {
						if err := emit(e); err != nil {
							return err
						}
					}
					if err := poll(); err != nil {
						t.Fatal("незавершённая транзакция", err)
					}
					if mode == "partial" {
						return nil
					}
					kind := "commit"
					if mode == "rollback" {
						kind = mode
					}
					if err := emit(Event{Stream: riskMonitor, Kind: kind}); err != nil {
						return err
					}
				case "close", "life":
					if err := emit(Event{Stream: riskMonitor, Kind: mode, Value: 10}); err != nil {
						return err
					}
				case "lost", "reset":
					rev := int64(2)
					if mode == "reset" {
						rev = math.MaxInt64
					}
					if err := emit(Event{Stream: riskInfo, Kind: "clear", Table: "futures_params", Value: rev}); err != nil {
						return err
					}
					t.Fatal("не замечена потеря таблицы")
				case "profile":
					if err := emit(Event{Stream: riskReference, Kind: "clear", Table: "user", Value: math.MaxInt64}); err != nil {
						return err
					}
				case "cancel":
					cancel()
				case "timeout":
					return context.DeadlineExceeded
				}
				return poll()
			})
			if mode != "duplicate" && mode != "quiet" && mode != "commit" && mode != "rollback" {
				if err == nil || out.Tables != nil {
					t.Fatal("получен недостоверный срез", err)
				}
				return
			}
			if err != nil || out.Window == nil || out.Online.Sub(out.Window.Started) != time.Second {
				t.Fatal(err, out.Window)
			}
			if (mode == "commit") != (out.Window.MonitorRows == 1 && out.Window.Commits == 1 && out.Window.Initial.Digest != out.Digest && out.Tables["rmt_im"][0].Revision == 2) {
				t.Fatal(out.Window)
			}
			if mode == "duplicate" && out.Window.MonitorRows != 0 {
				t.Fatal("повтор засчитан как новая публикация", out.Window.MonitorRows)
			}
			if mode == "rollback" && (out.Window.Rollbacks != 1 || out.Window.Initial.Digest != out.Digest) {
				t.Fatal(out.Window)
			}
		})
	}
}
