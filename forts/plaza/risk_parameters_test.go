package plaza

import (
	"context"
	"math"
	"testing"
)

func TestRiskSnapshot(t *testing.T) {
	row := func(table string, id, rev int64, value string, own bool) Event {
		return Event{Stream: riskInfo, Kind: "row", Table: table, Row: &Row{ID: id, Rev: rev, selectedClient: own, riskData: value}}
	}
	read := func(extra ...Event) (RiskParameters, error) {
		return riskSnapshot(context.Background(), func(emit func(Event) error) error {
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
