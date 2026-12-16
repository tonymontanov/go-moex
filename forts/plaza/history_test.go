package plaza

import "testing"

func TestClearedHistory(t *testing.T) {
	h := NewClearedPositions("TEST001")
	send := func(s Stream, k, table string, r *Row) {
		t.Helper()
		if err := h.Apply(Event{Stream: s, Kind: k, Value: 3, Table: table, Row: r}); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range []Stream{Clearing, Participant} {
		send(s, "life", "", nil)
		send(s, "online", "", nil)
	}
	if h.Snapshot() != nil {
		t.Fatal("нет подтверждения раздела")
	}
	send(Participant, "begin", "", nil)
	send(Participant, "row", "part", &Row{ID: 1, Rev: 1})
	send(Participant, "commit", "", nil)
	if a := h.Snapshot(); a == nil || len(a.Rows) != 0 {
		t.Fatal(a)
	}
	send(Clearing, "begin", "", nil)
	send(Clearing, "row", "fut_pos", &Row{ID: 1, Rev: 3, Instrument: 5, Session: 7, tradeOpening: 4, Quantity: 0, exchangeMoment: "2026-12-15T19:00:00.000"})
	if h.Snapshot() != nil {
		t.Fatal("незаконченная транзакция")
	}
	send(Clearing, "commit", "", nil)
	if a := h.Snapshot(); a == nil || len(a.Rows) != 1 || a.Rows[0].Begin != 4 || a.Rows[0].End != 0 {
		t.Fatal(a)
	}
	send(Clearing, "close", "", nil)
	if h.Snapshot() != nil {
		t.Fatal("старое поколение")
	}
}
