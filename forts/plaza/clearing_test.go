package plaza

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
)

const clearingDay = "2026-12-08"

func mark(typ int32, rev int64, sess int32, clock, name string) Row {
	return Row{ID: rev, Rev: rev, Session: sess, eventType: typ, eventName: name, eventID: rev + 10, exchangeMoment: clearingDay + "T" + clock + ":00.000"}
}

func clearTxn(s Stream, table string, row Row) []Event {
	return []Event{{Stream: s, Kind: "begin"}, {Stream: s, Kind: "row", Table: table, Row: &row}, {Stream: s, Kind: "commit"}}
}

func TestClearingEvidence(t *testing.T) {
	part := Row{ID: 8, Rev: 12, funds: &ParticipantMoney{Free: "957.22", Moment: "2026-12-07T21:16:00.000"}}
	money := Row{ID: 4, Rev: 7, exchangeMoment: clearingDay + "T19:11:00.000"}
	start := mark(5, 500, 304, "19:00", "clearing_started")
	clr := mark(3, 141, 304, "19:13", "clearing_data_ready")
	ready := mark(1, 501, 305, "19:12", "session_data_ready")
	type scenario struct {
		opening                                        int32
		name                                           string
		money, start, clr, ready                       Row
		expected                                       bool
		snapshotMoney, rollback, foreignPart, clrFirst bool
		ending                                         []Event
	}
	base := scenario{opening: 305, money: money, start: start, clr: clr, ready: ready, expected: true}
	cases := []scenario{base}
	add := func(name string, edit func(*scenario)) {
		c := base
		c.name = name
		c.expected = false
		edit(&c)
		cases = append(cases, c)
	}
	add("discover actual new session", func(c *scenario) { c.opening = 0; c.expected = true })
	add("auto rejects unknown session", func(c *scenario) { c.opening = 0; c.ready.Session = 0 })
	add("ambiguous equal event identifiers", func(c *scenario) { c.clr.eventID = c.start.eventID })
	add("CLR delivered before PART clearing started", func(c *scenario) { c.clrFirst = true; c.expected = true })
	add("stale snapshot clearing row", func(c *scenario) { c.snapshotMoney = true })
	add("rolled back clearing row", func(c *scenario) { c.rollback = true })
	add("foreign clearing section", func(c *scenario) { c.money.Removed = true })
	add("foreign PART section", func(c *scenario) { c.foreignPart = true })
	add("previous date", func(c *scenario) { c.money.exchangeMoment = "2026-12-07T19:11:00.000" })
	add("earlier settlement same date", func(c *scenario) { c.money.exchangeMoment = clearingDay + "T18:59:59.999" })
	add("money formed after readiness", func(c *scenario) { c.money.exchangeMoment = clearingDay + "T19:14:00.000" })
	add("wrong clearing session", func(c *scenario) { c.clr.Session++ })
	add("wrong PART session", func(c *scenario) { c.ready.Session-- })
	add("old PART marker", func(c *scenario) { c.ready.exchangeMoment = "2026-12-07T19:12:00.000" })
	add("missing PART readiness", func(c *scenario) { c.ready.eventType = 18 })
	add("missing CLR readiness", func(c *scenario) { c.clr.eventType = 1 })
	add("missing start", func(c *scenario) { c.start.eventType = 18 })
	add("incorrect marker description", func(c *scenario) { c.ready.eventName = "clearing_started" })
	add("lost connection", func(c *scenario) { c.ending = []Event{{Stream: Clearing, Kind: "close"}} })
	add("changed generation", func(c *scenario) { c.ending = []Event{{Stream: Participant, Kind: "life", Value: 9}} })
	add("revision reset", func(c *scenario) {
		c.ending = []Event{{Stream: Clearing, Kind: "clear", Table: "money_clearing", Value: math.MaxInt64}}
	})
	for _, kind := range []string{"rollback", "commit"} {
		add("revision reset "+kind, func(c *scenario) {
			c.ending = []Event{
				{Stream: Clearing, Kind: "begin"},
				{Stream: Clearing, Kind: "clear", Table: "money_clearing", Value: math.MaxInt64},
				{Stream: Clearing, Kind: kind},
			}
			c.expected = kind == "rollback"
		})
	}
	add("pending transaction", func(c *scenario) { c.ending = []Event{{Stream: Participant, Kind: "begin"}} })
	add("another clearing", func(c *scenario) {
		c.ending = clearTxn(Participant, "sys_events", mark(5, 504, 305, "19:22", "clearing_started"))
	})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o, err := NewClearingObservation("TEST001", clearingDay, 304, c.opening)
			if err != nil {
				t.Fatal(err)
			}
			events := []Event{{Stream: Clearing, Kind: "life", Value: 21}, {Stream: Participant, Kind: "life", Value: 44}}
			p := part
			p.Removed = c.foreignPart
			events = append(events, clearTxn(Participant, "part", p)...)
			moneyTx := clearTxn(Clearing, "money_clearing", c.money)
			if c.rollback {
				moneyTx[2].Kind = "rollback"
			}
			if c.snapshotMoney {
				events = append(events, moneyTx...)
			}
			events = append(events, Event{Stream: Clearing, Kind: "online"}, Event{Stream: Participant, Kind: "online"})
			if !c.clrFirst {
				events = append(events, clearTxn(Participant, "sys_events", c.start)...)
			}
			if !c.snapshotMoney {
				events = append(events, moneyTx...)
			}
			events = append(events, clearTxn(Clearing, "sys_events", c.clr)...)
			if c.clrFirst {
				events = append(events, clearTxn(Participant, "sys_events", c.start)...)
			}
			events = append(events, clearTxn(Participant, "sys_events", c.ready)...)
			events = append(events, c.ending...)
			for _, e := range events {
				if err = o.Apply(e); err != nil {
					break
				}
			}
			proof, ok := o.Proof()
			if ok != c.expected || ok && err != nil {
				t.Fatalf("ready=%v err=%v", ok, err)
			}
			if !ok {
				return
			}
			if proof.PartRevision != 12 || proof.PartLife != 44 || proof.ClearingLife != 21 || proof.ClearingRevision != 7 || proof.ClearingSession != 304 || proof.PartSession != 305 || proof.PartMoment != part.funds.Moment || proof.Account != "TEST001" {
				t.Fatal("incorrect evidence pins")
			}
			encoded, err := json.Marshal(proof)
			if err != nil || strings.Contains(string(encoded), part.funds.Free) || strings.Contains(string(encoded), "money_free") {
				t.Fatal("retained funds in public JSON")
			}
		})
	}
}

func TestClearingDiagnostics(t *testing.T) {
	o, err := NewClearingObservation("TEST001", clearingDay, 304, 0)
	if err != nil {
		t.Fatal(err)
	}
	apply := func(events ...Event) {
		t.Helper()
		for _, e := range events {
			if err := o.Apply(e); err != nil {
				t.Fatal(err)
			}
		}
	}
	clr := func(n int64) Row { return mark(3, n, 304, "19:13", "clearing_data_ready") }
	apply(Event{Stream: Clearing, Kind: "life", Value: 21}, Event{Stream: Participant, Kind: "life", Value: 44})
	apply(clearTxn(Clearing, "sys_events", clr(1))...)
	apply(Event{Stream: Clearing, Kind: "online"}, Event{Stream: Participant, Kind: "online"})
	tx := clearTxn(Clearing, "sys_events", clr(2))
	tx[2].Kind = "rollback"
	apply(tx...)
	if o.Diagnostics() != (ClearingDiagnostics{PartOnline: true, CLROnline: true}) {
		t.Fatal("snapshot or rollback counted")
	}
	apply(clearTxn(Participant, "sys_events", mark(1, 10, 305, "19:12", "session_data_ready"))...)
	other := clr(3)
	other.eventType = 18
	apply(clearTxn(Clearing, "sys_events", other)...)
	bad := clr(4)
	bad.eventID = 0
	bad.Session++
	bad.eventName = "other"
	bad.exchangeMoment = "2026-12-07T19:13:00.000"
	apply(clearTxn(Clearing, "sys_events", bad)...)
	apply(Event{Stream: Clearing, Kind: "begin"}, Event{Stream: Clearing, Kind: "commit"})
	want := ClearingDiagnostics{PartOnline: true, CLROnline: true, CLREvents: 2, CLRType3: 1, InvalidID: 1, WrongName: 1, WrongSession: 1, WrongDate: 1, PARTType1: 1}
	if got := o.Diagnostics(); got != want {
		t.Fatalf("diagnostics %+v", got)
	}
	apply(clearTxn(Clearing, "sys_events", clr(5))...)
	want.CLREvents++
	want.CLRType3++
	want.CLRReady = true
	if got := o.Diagnostics(); got != want {
		t.Fatalf("diagnostics %+v", got)
	}
	if _, ok := o.Proof(); ok {
		t.Fatal("diagnostics granted readiness")
	}
}

func TestStartDiagnostics(t *testing.T) {
	o, err := NewClearingObservation("TEST001", clearingDay, 304, 0)
	if err != nil {
		t.Fatal(err)
	}
	send := func(es ...Event) {
		for _, e := range es {
			if err := o.Apply(e); err != nil {
				t.Fatal(err)
			}
		}
	}
	send(Event{Stream: Clearing, Kind: "life", Value: 1}, Event{Stream: Participant, Kind: "life", Value: 1})
	start := func(rev int64) []Event {
		return clearTxn(Participant, "sys_events", mark(5, rev, 304, "16:00", "clearing_started"))
	}
	rolled := start(1)
	rolled[2].Kind = "rollback"
	send(rolled...)
	send(start(2)...)
	send(Event{Stream: Participant, Kind: "online"})
	crossing := start(3)
	send(crossing[:2]...)
	send(Event{Stream: Clearing, Kind: "online"})
	send(crossing[2])
	send(clearTxn(Participant, "sys_events", mark(5, 4, 305, "16:00", "other"))...)
	d := o.Diagnostics()
	if d.Started || !d.PartOnline || !d.CLROnline || d.SnapshotStarts != 1 || d.BetweenStarts != 1 || d.LiveStarts != 1 || d.StartWrongSession != 1 || d.StartWrongName != 1 {
		t.Fatal(d)
	}
	send(start(5)...)
	if !o.Diagnostics().Started {
		t.Fatal(o.Diagnostics())
	}
}
