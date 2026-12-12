package astsfast

import (
	"strings"
	"testing"

	"github.com/shopspring/decimal"
)

func row(n int64, id string, action, qty int64) Entry {
	return Entry{Sequence: uint32(n + 100), Report: n, ID: id, Board: "CETS", Symbol: "GLDRUB_TOM", Action: action, Kind: "0", Price: decimal.NewFromInt(100), Quantity: decimal.NewFromInt(qty)}
}
func snap(n int64, rows ...Entry) Message {
	return Message{Snapshot: true, Board: "CETS", Symbol: "GLDRUB_TOM", Sequence: uint32(n + 1), Report: n, Watermark: n + 100, First: true, Last: true, Entries: rows}
}
func TestReviewFragments(t *testing.T) {
	r := Review{Board: "CETS", Symbol: "GLDRUB_TOM"}
	first := snap(2, row(1, "0", 0, 10))
	first.Last = false
	last := snap(2, row(2, "1", 0, 20))
	last.First = false
	last.Sequence++
	broken := first
	broken.Sequence = 1
	other := row(3, "1", 2, 0)
	other.Board = "OTHER"
	change := row(3, "0", 1, 5)
	for _, m := range []Message{broken, last, first, {Entries: []Entry{other, row(4, "1", 2, 0), change, change}}, last, snap(4, change), {Entries: []Entry{row(5, "2", 0, 5)}}} {
		if err := r.Feed(m); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Finish(); err != nil || r.Incomplete != 1 || r.Orders != 1 || r.Duplicates != 1 || r.Applied != 2 || r.Matched != 1 || r.Tail() != 1 {
		t.Fatal(err, r)
	}
}

func TestReviewRejects(t *testing.T) {
	add := row(1, "0", 0, 10)
	empty := Entry{Kind: "J"}
	initial := snap(0, empty)
	x := Message{Entries: []Entry{add}}
	wrong := add
	wrong.Sequence++
	otherSession := add
	otherSession.Session = "N"
	for _, tc := range []struct {
		name, want string
		msgs       []Message
	}{
		{"gap", "пропуск RptSeq 1", []Message{initial, snap(1, add)}},
		{"different session", "расхождение", []Message{initial, x, snap(1, otherSession)}},
		{"different size", "расхождение", []Message{initial, x, snap(1, row(1, "0", 0, 11))}},
		{"conflict", "разные обновления", []Message{initial, x, {Entries: []Entry{row(1, "1", 0, 10)}}}},
		{"delete", "неизвестная", []Message{initial, {Entries: []Entry{row(1, "0", 2, 0)}}, snap(1, empty)}},
		{"duplicate order", "повтор заявки", []Message{snap(1, add, add)}},
		{"not empty", "маркер", []Message{snap(1, empty, add)}},
		{"watermark", "вне границ", []Message{initial, {Entries: []Entry{wrong}}, snap(1, add)}},
		{"late", "позднее", []Message{snap(1, add), x}},
		{"unchanged", "нужны два", []Message{initial, initial}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := Review{Board: "CETS", Symbol: "GLDRUB_TOM"}
			var err error
			for _, m := range tc.msgs {
				if err = r.Feed(m); err != nil {
					break
				}
			}
			if err == nil {
				err = r.Finish()
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("получено %v", err)
			}
		})
	}
}

func TestReviewTailGap(t *testing.T) {
	r := Review{Board: "CETS", Symbol: "GLDRUB_TOM", AllowRecovery: true}
	add := row(1, "0", 0, 10)
	for _, m := range []Message{snap(0, Entry{Kind: "J"}), {Entries: []Entry{add}}, snap(1, add), {Entries: []Entry{row(3, "0", 1, 5)}}} {
		if err := r.Feed(m); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Finish(); err == nil || !strings.Contains(err.Error(), "пропуск RptSeq 2 после") {
		t.Fatal(err)
	}
}
