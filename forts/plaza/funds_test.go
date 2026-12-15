package plaza

import (
	"math"
	"testing"
)

func TestFundsRequireSelectedCommittedGeneration(t *testing.T) {
	r := NewParticipantReplica("TEST001")
	apply := func(kind string, life int64, row *Row) {
		t.Helper()
		e := Event{Stream: Participant, Kind: kind, Value: life, Row: row}
		if row != nil {
			e.Table = "part"
		}
		if err := r.Apply(e); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(ready bool, amount string) {
		t.Helper()
		f, ok := r.ParticipantFunds()
		if ok != ready || (ready && (f.Account != "TEST001" || f.Life != 17 || f.Free != amount || f.Revision != 1)) {
			t.Fatal(f, ok)
		}
	}
	apply("life", 17, nil)
	apply("begin", 0, nil)
	first := &Row{ID: 1, Rev: 1, funds: &ParticipantMoney{Free: "999999999999999999999999.99", Blocked: "0.00", VMReserve: "-12.05", LimitsSet: true}}
	apply("row", 0, first)
	apply("commit", 0, nil)
	expect(false, "")
	apply("online", 0, nil)
	expect(true, first.funds.Free)
	apply("begin", 0, nil)
	apply("row", 0, &Row{ID: 1, Rev: 2, Removed: true})
	expect(false, "")
	apply("rollback", 0, nil)
	expect(true, first.funds.Free)
	apply("begin", 0, nil)
	apply("row", 0, &Row{ID: 2, Rev: 3, funds: first.funds})
	apply("commit", 0, nil)
	expect(false, "")
	apply("life", 18, nil)
	apply("begin", 0, nil)
	apply("row", 0, &Row{ID: 1, Rev: 1}) // Строка из режима проверки одной лишь видимости.
	apply("commit", 0, nil)
	apply("online", 0, nil)
	expect(false, "")
}

func TestFundsCommitConsistency(t *testing.T) {
	for _, mode := range []string{"free", "blocked", "reserve", "limit", "regression", "in_transaction", "reopen", "clear", "rollback", "duplicate", "other_life", "foreign", "aliased"} {
		t.Run(mode, func(t *testing.T) {
			r := NewParticipantReplica("TEST001")
			send := func(e Event) {
				t.Helper()
				if err := r.Apply(e); err != nil {
					t.Fatal(err)
				}
			}
			event := func(kind string, n int64) { send(Event{Stream: Participant, Kind: kind, Value: n}) }
			row := func(rev int64, m *ParticipantMoney) {
				send(Event{Stream: Participant, Kind: "row", Table: "part", Row: &Row{ID: 1, Rev: rev, funds: m}})
			}
			first := ParticipantMoney{Free: "109.00", Blocked: "0.00", VMReserve: "1.00", LimitsSet: true}
			event("life", 17)
			event("online", 0)
			event("begin", 0)
			original := first
			row(8, &original)
			if mode == "aliased" {
				original.Free = "900.00"
			}
			event("commit", 0)
			if f, ok := r.ParticipantFunds(); !ok || f.ParticipantMoney != first {
				t.Fatal("uncommitted value")
			}
			if mode == "reopen" || mode == "other_life" {
				event("close", 0)
				if mode == "other_life" {
					event("life", 18)
				} else {
					event("life", 17)
				}
				event("online", 0)
			}
			if mode == "clear" {
				send(Event{Stream: Participant, Kind: "clear", Table: "part", Value: math.MaxInt64})
			}
			event("begin", 0)
			next := first
			rev := int64(8)
			switch mode {
			case "blocked":
				next.Blocked = "0.01"
			case "reserve":
				next.VMReserve = "0.00"
			case "limit":
				next.LimitsSet = false
			case "regression":
				rev--
			case "duplicate", "aliased", "foreign":
			case "in_transaction":
				rev++
				row(rev, &first)
				next.Free = "110.00"
			default:
				next.Free = "109.01"
			}
			if mode == "foreign" {
				send(Event{Stream: Participant, Kind: "row", Table: "part", Row: &Row{ID: 2, Rev: 7, Removed: true}})
			} else {
				row(rev, &next)
			}
			if mode == "rollback" {
				event("rollback", 0)
			} else {
				err := r.Apply(Event{Stream: Participant, Kind: "commit"})
				switch mode {
				case "other_life", "duplicate", "foreign", "aliased":
					if err != nil {
						t.Fatal(err)
					}
				default:
					if err == nil {
						t.Fatal("conflict accepted")
					}
					if again := r.Apply(Event{Stream: Participant, Kind: "rollback"}); again != err {
						t.Fatal("failed replica resumed")
					}
					if snap, reason := r.Snapshot(); snap.Complete() || reason != err.Error() || r.ParticipantVisible() {
						t.Fatal("failed replica still readable")
					}
					if _, ok := r.ParticipantFunds(); ok {
						t.Fatal("balance still visible")
					}
					return
				}
			}
			want := first
			if mode == "other_life" {
				want = next
			}
			if f, ok := r.ParticipantFunds(); !ok || f.ParticipantMoney != want {
				t.Fatal("wrong committed value")
			}
		})
	}
}
