package astsfast

import "testing"

func TestReportAuditScope(t *testing.T) {
	a := ReportAudit{}
	x := row(25, "0", 0, 10)
	y := x
	y.Board = "OTHER"
	z := x
	z.Symbol = "OTHER"
	if err := a.observe(Message{Sequence: 1, Entries: []Entry{x, y, z, {}}}); err != nil {
		t.Fatal(err)
	}
	a.lastMissing = 2
	x.Report = 28
	y.Report = 26
	z.Report = 25
	if err := a.observe(Message{Sequence: 3, Entries: []Entry{x, y, z}}); err != nil {
		t.Fatal(err)
	}
	y.Report = 30
	if err := a.observe(Message{Sequence: 4, Entries: []Entry{y}}); err != nil {
		t.Fatal(err)
	}
	if a.Gaps != 2 || a.WithPacketLoss != 1 || a.NonIncreasing != 1 || a.Unscoped != 1 || a.Instruments != 3 || len(a.Examples) != 2 {
		t.Fatal(a)
	}
	first, second := a.Examples[0], a.Examples[1]
	if first.Board != "CETS" || first.Previous != 25 || first.Next != 28 || first.LastMissingPacket != 2 || second.LastMissingPacket != 0 || second.Board != "OTHER" {
		t.Fatal(a.Examples)
	}
}
