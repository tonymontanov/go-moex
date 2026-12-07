package plaza

import "testing"

func TestParticipantVisibility(t *testing.T) {
	r := NewParticipantReplica("TEST001")
	apply := func(kind string, value int64, row *Row) {
		t.Helper()
		e := Event{Stream: Participant, Kind: kind, Value: value, Row: row}
		if row != nil {
			e.Table = "part"
		}
		if err := r.Apply(e); err != nil {
			t.Fatal(err)
		}
	}
	apply("life", 1, nil)
	apply("begin", 0, nil)
	apply("row", 0, &Row{ID: 1, Rev: 1})
	apply("commit", 0, nil)
	if r.ParticipantVisible() {
		t.Fatal("snapshot not online")
	}
	apply("online", 0, nil)
	if !r.ParticipantVisible() {
		t.Fatal("missing visible member")
	}
	apply("begin", 0, nil)
	apply("row", 0, &Row{ID: 1, Rev: 2, Removed: true})
	apply("commit", 0, nil)
	if r.ParticipantVisible() {
		t.Fatal("removed member")
	}
}
