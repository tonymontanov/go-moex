package plaza

import (
	"context"
	"testing"
	"time"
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

func TestFuturesDirectoryLookup(t *testing.T) {
	row := FuturesTerms{Revision: 10, Session: 7, Instrument: 8, Base: "BR", Symbol: "BR-1.27", Short: "BRF7"}
	other := row
	other.Session++
	base := FuturesBase{Revision: 11, Code: "BR", Currency: "USD"}
	d := FuturesDirectory{Life: 1, Online: time.Unix(1, 0), Contracts: []FuturesTerms{other, row}, Bases: []FuturesBase{base}}
	got, err := d.Lookup(7, 8)
	if err != nil || got.Contract != row || got.Base != base || got.Life != 1 || got.Online != d.Online {
		t.Fatal(got, err)
	}
	for i, damage := range []func(*FuturesDirectory){
		func(d *FuturesDirectory) { d.Contracts[1].Revision = 0 },
		func(d *FuturesDirectory) { d.Contracts[1].Revision = -1 },
		func(d *FuturesDirectory) { d.Bases[0].Revision = 0 },
		func(d *FuturesDirectory) { d.Bases[0].Revision = -1 },
		func(d *FuturesDirectory) { d.Contracts = append(d.Contracts, row) },
		func(d *FuturesDirectory) { d.Contracts = d.Contracts[:1] },
		func(d *FuturesDirectory) { d.Bases = append(d.Bases, base) },
		func(d *FuturesDirectory) { d.Bases = nil },
		func(d *FuturesDirectory) { d.Life = 0 },
		func(d *FuturesDirectory) { d.Online = time.Time{} },
	} {
		bad := d
		bad.Contracts = []FuturesTerms{other, row}
		bad.Bases = []FuturesBase{base}
		damage(&bad)
		if got, err := bad.Lookup(7, 8); err == nil || got != (FuturesReference{}) {
			t.Fatal("invalid snapshot", i, got, err)
		}
	}
}
