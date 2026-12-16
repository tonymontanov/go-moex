package plaza

import (
	"context"
	"testing"
)

func TestDirectory(t *testing.T) {
	if validTable(Profile, "fut_vcb") || validTable(directory, "user") {
		t.Fatal("пересечение профилей")
	}
	for _, mode := range []string{"ok", "conflict", "foreign", "rollback", "missing", "deleted", "reset", "uncommitted", "duplicate", "no_online"} {
		t.Run(mode, func(t *testing.T) {
			a := Row{ID: 1, Rev: 2, directory: &directoryRow{base: FuturesBase{Code: "BR", Currency: "USD"}}}
			b := Row{ID: 3, Rev: 4, directory: &directoryRow{terms: FuturesTerms{Session: 7, Instrument: 8, Symbol: "BR-1.27", Short: "BRF7", Base: "BR", Size: "10.00000000"}}}
			life := Event{Stream: directory, Kind: "life", Value: 9}
			events := []Event{life}
			if mode != "missing" {
				events = append(events, clearTxn(directory, "fut_vcb", a)...)
			}
			events = append(events, clearTxn(directory, "fut_sess_contents", b)...)
			switch mode {
			case "conflict", "duplicate", "deleted":
				v := b
				v.ID++
				if mode != "conflict" {
					v.Rev++
				}
				if mode == "deleted" {
					v.ID--
					v.Removed = true
				}
				events = append(events, clearTxn(directory, "fut_sess_contents", v)...)
			case "foreign":
				events = append(events, clearTxn(directory, "user", a)...)
			case "rollback":
				events[len(events)-1].Kind = "rollback"
			case "uncommitted":
				events = events[:len(events)-1]
			case "reset":
				events = append(events, life)
			}
			if mode != "no_online" {
				events = append(events, Event{Stream: directory, Kind: "online"})
			}
			got, e := directorySnapshot(context.Background(), func(emit func(Event) error) error {
				for _, event := range events {
					if e := emit(event); e != nil {
						return failed("apply", directory, 0, e)
					}
				}
				return nil
			})
			if mode == "ok" {
				if e != nil || got.Life != 9 || len(got.Contracts) != 1 || got.Contracts[0].Revision != 4 || len(got.Bases) != 1 || got.Bases[0].Revision != 2 || got.Online.IsZero() {
					t.Fatal(got, e)
				}
			} else if e == nil || got.Life != 0 {
				t.Fatal(mode, got, e)
			}
		})
	}
}
