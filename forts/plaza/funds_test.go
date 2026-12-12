package plaza

import "testing"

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
