package plaza

import (
	"context"
	"testing"
)

func TestFuturesRateSnapshot(t *testing.T) {
	life := Event{Stream: FeeRate, Kind: "life", Value: 9}
	online := Event{Stream: FeeRate, Kind: "online"}
	rate := Row{ID: 1, Rev: 2, Instrument: 4750368, Session: 11763, rateExchange: "0.00", rateClearing: "1.27"}
	for _, mode := range []string{"exact", "native", "conflict", "repeat", "wrong_session", "wrong_instrument", "missing", "rollback", "incomplete", "duplicate", "deleted", "update", "reopen", "close", "pending", "wrong_stream", "cancelled", "no_online"} {
		t.Run(mode, func(t *testing.T) {
			events := []Event{life}
			row := rate
			switch mode {
			case "wrong_session":
				row.Session--
			case "wrong_instrument":
				row.Instrument++
			case "incomplete":
				row.rateClearing = ""
			case "wrong_stream":
				events[0].Stream = Participant
			}
			if mode != "missing" {
				events = append(events, clearTxn(FeeRate, "futures_rate", row)...)
			}
			switch mode {
			case "conflict", "repeat":
				if mode == "conflict" {
					row.rateClearing = "9.99"
				}
				events = append(events, clearTxn(FeeRate, "futures_rate", row)...)
			case "update", "deleted", "duplicate":
				row.Rev++
				row.rateExchange = "123456789012345678901234.56"
				row.Removed = mode == "deleted"
				if mode == "duplicate" {
					row.ID++
				}
				events = append(events, clearTxn(FeeRate, "futures_rate", row)...)
			case "rollback":
				events[len(events)-1].Kind = "rollback"
			case "pending":
				events = events[:len(events)-1]
			case "reopen":
				life.Value++
				events = append(events, life)
			case "close":
				events = append(events, Event{Stream: FeeRate, Kind: "close"})
			}
			if mode != "no_online" {
				events = append(events, online)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "cancelled" {
				cancel()
			}
			got, err := futuresRateSnapshot(ctx, rate.Session, rate.Instrument, func(emit func(Event) error) error {
				for _, e := range events {
					if err := emit(e); err != nil {
						if mode == "native" {
							return failed("decode", FeeRate, 0, failed("apply", FeeRate, 0, err))
						}
						return err
					}
				}
				return nil
			})
			if mode == "native" || mode == "exact" || mode == "repeat" || mode == "update" {
				if err != nil || got.Session != rate.Session || got.Instrument != rate.Instrument || got.Life != 9 || got.Revision != row.Rev || got.Exchange != row.rateExchange || got.Clearing != row.rateClearing {
					t.Fatal(got, err)
				}
			} else if err == nil || got != (FuturesRate{}) {
				t.Fatal(mode, got, err)
			}
		})
	}
}
