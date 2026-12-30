package plaza

import (
	"bytes"
	"context"
	"errors"
	"math"
	"reflect"
	"slices"
	"testing"
)

func managedEvents() []Event {
	events := []Event{
		{Stream: Book, Kind: "life", Value: 10},
		{Stream: Trades, Kind: "life", Value: 20},
		{Stream: Positions, Kind: "life", Value: 30},
		{Stream: Participant, Kind: "life", Value: 40},
		{Stream: Clearing, Kind: "life", Value: 50},
		{Stream: Directory, Kind: "life", Value: 60},
		{Stream: FeeRate, Kind: "life", Value: 70},
	}
	part := clearTxn(Participant, "part", Row{ID: 8, Rev: 12, funds: &ParticipantMoney{
		Free: "10.00", Blocked: "1.00", VMReserve: "0.00", Moment: clearingDay + "T18:59:00.000",
	}})
	events = append(events, part[:2]...)
	events = append(events, clearTxn(Book, "info", Row{ID: 2, Rev: 11, Publication: 1, TradesRev: 50, TradesLife: 20})...)
	events = append(events, clearTxn(Directory, "fut_vcb", Row{ID: 1, Rev: 11, directory: &directoryRow{base: FuturesBase{Code: "BR"}}})...)
	events = append(events, clearTxn(Trades, "sys_events", Row{ID: 1, Rev: 35, Session: 304})...)
	events = append(events, clearTxn(Positions, "position", Row{ID: 1, Rev: 7, Instrument: 222, Quantity: 3, openingKnown: true})...)
	events = append(events, part[2])
	events = append(events, clearTxn(Participant, "part", Row{ID: 9, Rev: 24, Removed: true})...)
	events = append(events, clearTxn(Directory, "fut_sess_contents", Row{ID: 1, Rev: 7, directory: &directoryRow{terms: FuturesTerms{
		Session: 304, Instrument: 222, Symbol: "BR-1.27", Short: "BRF7", Base: "BR",
	}}})...)
	events = append(events, clearTxn(FeeRate, "futures_rate", Row{ID: 1, Rev: 7, Session: 304, Instrument: 222, rateExchange: "0.00", rateClearing: "0.25"})...)
	for _, name := range []Stream{Trades, Positions, FeeRate, Participant, Directory, Book, Clearing} {
		events = append(events, Event{Stream: name, Kind: "online"})
	}
	return events
}

// Each batch represents a single successful process call and native state check.
func managedBatches(batches ...[]Event) func(func(Event) error, func() error) error {
	return func(emit func(Event) error, poll func() error) error {
		var ns int64
		for _, events := range batches {
			for _, e := range events {
				ns++
				e.ReceivedNS = ns
				if err := emit(e); err != nil {
					return err
				}
			}
			if err := poll(); err != nil {
				return err
			}
		}
		return nil
	}
}

func TestManagedJointRead(t *testing.T) {
	if !slices.Equal(managedStreams, []Stream{Book, Trades, Positions, Participant, Clearing, Directory, FeeRate}) {
		t.Fatal(managedStreams)
	}
	var journal bytes.Buffer
	w, err := NewAccountRecorder(&journal, "TEST001")
	if err != nil {
		t.Fatal(err)
	}
	o, err := NewClearingObservation("TEST001", clearingDay, 304, 305)
	if err != nil {
		t.Fatal(err)
	}
	events := managedEvents()
	last := len(events) - 1
	var live []Event
	live = append(live, clearTxn(Participant, "sys_events", mark(5, 500, 304, "19:00", "clearing_started"))...)
	live = append(live, clearTxn(Clearing, "money_clearing", Row{ID: 4, Rev: 7, exchangeMoment: clearingDay + "T19:11:00.000"})...)
	live = append(live, clearTxn(Clearing, "sys_events", mark(3, 141, 304, "19:13", "clearing_data_ready"))...)
	live = append(live, clearTxn(Participant, "sys_events", mark(1, 501, 305, "19:12", "session_data_ready"))...)
	var updates []ManagedSnapshot
	h := ManagedHandlers{Account: w.WriteEvent, Clearing: o.Apply, Update: func(v *ManagedView) error {
		s, why := v.Snapshot(222)
		if s.Complete() != (why == "") {
			t.Fatal("inconsistent status", why)
		}
		if other, reason := v.Snapshot(333); other.Complete() || reason == "" {
			t.Fatal("wrong instrument accepted")
		}
		updates = append(updates, s)
		return nil
	}}
	if err := readManaged(t.Context(), "TEST001", h, managedBatches(events[:last], nil, events[last:], live)); err != nil {
		t.Fatal(err)
	}
	if len(updates) != 3 || updates[0].Complete() || updates[0].Cursors[Clearing].Online || !updates[1].Complete() || !updates[2].Complete() {
		t.Fatal("unexpected ONLINE boundaries", updates)
	}
	s := updates[2]
	if len(s.Cursors) != 7 || s.Account.LatestEventSession != 304 || s.Funds.Revision != 12 || s.Funds.Life != 40 ||
		s.Rate.Life != 70 || s.Rate.Revision != 7 || s.Rate.Exchange != "0.00" || s.Reference.Life != 60 || s.Reference.Contract.Revision != 7 || s.Reference.Base.Revision != 11 {
		t.Fatal(s)
	}
	for i, name := range managedStreams {
		c := s.Cursors[name]
		if c.Life != int64(10*(i+1)) || c.InTransaction || !c.Online {
			t.Fatal(name, c)
		}
	}
	if s.Cursors[Participant].Revisions["part"] != 24 || s.Cursors[Participant].Revisions["sys_events"] != 501 ||
		s.Cursors[Trades].Revisions["sys_events"] != 35 || s.Cursors[Clearing].Revisions["sys_events"] != 141 ||
		updates[1].Cursors[Participant].Revisions["sys_events"] != 0 {
		t.Fatal("stream or snapshot cursors aliased", updates)
	}
	if proof, ok := o.Proof(); !ok || proof.PartLife != 40 || proof.ClearingLife != 50 || proof.PartRevision != 12 {
		t.Fatal(proof, o.Status())
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	record, replay, err := AccountEvents(&journal, "TEST001", 100)
	if err != nil || record.Interrupted || record.MissingFields || record.Funds != s.Funds || !reflect.DeepEqual(record.Snapshot, s.Account) {
		t.Fatal(record, err)
	}
	var want []Event
	for i, e := range append(events, live...) {
		if e.Stream == Clearing || e.Stream == FeeRate || e.Stream == Directory || e.Stream == Participant && e.Table == "sys_events" {
			continue
		}
		e.ReceivedNS = int64(i + 1)
		want = append(want, e)
	}
	if len(want) != len(replay) {
		t.Fatal("v2 event count", len(want), len(replay))
	}
	for i, e := range replay {
		if !reflect.DeepEqual(e.Event, want[i]) {
			t.Fatal("changed v2 event", i, e.Event, want[i])
		}
	}
}

func TestManagedSharedParticipant(t *testing.T) {
	var accountLost, clearingLost bool
	var revisions []int64
	h := ManagedHandlers{
		Account: func(e Event) error {
			if e.Stream == Participant && e.Row != nil {
				revisions = append(revisions, e.Row.Rev)
				e.Row.Rev = 999
			}
			accountLost = e.Kind == "close"
			return nil
		},
		Clearing: func(e Event) error {
			if e.Stream == Participant && e.Row != nil {
				revisions = append(revisions, e.Row.Rev)
			}
			clearingLost = e.Kind == "close"
			return nil
		},
		Update: func(v *ManagedView) error {
			s, why := v.Snapshot(222)
			if !s.Complete() || s.Funds.Revision != 12 || s.Cursors[Participant].Revisions["part"] != 24 {
				t.Fatal(s, why)
			}
			return nil
		},
	}
	err := readManaged(t.Context(), "TEST001", h, managedBatches(managedEvents(), []Event{{Stream: Participant, Kind: "close"}}))
	if err == nil || !accountLost || !clearingLost || !slices.Equal(revisions, []int64{12, 12, 24, 24}) {
		t.Fatal(err, accountLost, clearingLost, revisions)
	}
}

func TestManagedBoundaries(t *testing.T) {
	for _, name := range managedStreams {
		t.Run(string(name), func(t *testing.T) {
			var snapshots []ManagedSnapshot
			h := ManagedHandlers{Update: func(v *ManagedView) error {
				s, _ := v.Snapshot(222)
				snapshots = append(snapshots, s)
				return nil
			}}
			events := managedEvents()
			i := slices.IndexFunc(events, func(e Event) bool { return e.Stream == name && e.Kind == "online" })
			online := events[i]
			events = slices.Delete(events, i, i+1)
			begin := []Event{{Stream: name, Kind: "begin"}}
			if name == FeeRate {
				begin = append(begin, Event{Stream: name, Kind: "row", Table: "futures_rate", Row: &Row{ID: 1, Rev: 7, Removed: true}})
			}
			err := readManaged(t.Context(), "TEST001", h, managedBatches(events, []Event{online}, begin, []Event{{Stream: name, Kind: "rollback"}}))
			if err != nil || len(snapshots) != 4 {
				t.Fatal(err, snapshots)
			}
			before, complete, pending, after := snapshots[0], snapshots[1], snapshots[2], snapshots[3]
			if before.Complete() || !complete.Complete() || pending.Complete() || !pending.Cursors[name].InTransaction ||
				pending.Account.Complete() || pending.Funds.Revision != 0 || !reflect.DeepEqual(complete, after) ||
				!reflect.DeepEqual(complete.Cursors[name].Cursor, pending.Cursors[name].Cursor) {
				t.Fatal("uncommitted data or bad rollback", snapshots)
			}
		})
	}
}

func TestManagedGapAndRecovery(t *testing.T) {
	var updates []ManagedSnapshot
	h := ManagedHandlers{Update: func(v *ManagedView) error {
		s, _ := v.Snapshot(222)
		updates = append(updates, s)
		return nil
	}}
	adjacent := []Event{{Stream: Trades, Kind: "clear", Table: "orders_log", Value: 51}}
	gap := []Event{{Stream: Trades, Kind: "clear", Table: "orders_log", Value: 52}}
	next := clearTxn(Book, "info", Row{ID: 2, Rev: 50, Publication: 1, TradesRev: 51, TradesLife: 20})
	newFee := clearTxn(FeeRate, "futures_rate", Row{ID: 1, Rev: 21, Session: 304, Instrument: 222, rateExchange: "0.01", rateClearing: "0.25"})
	newBase := clearTxn(Directory, "fut_vcb", Row{ID: 1, Rev: 19, directory: &directoryRow{base: FuturesBase{Code: "BR", Currency: "USD"}}})
	nextSession := clearTxn(Trades, "sys_events", Row{ID: 1, Rev: 36, Session: 305})
	err := readManaged(t.Context(), "TEST001", h, managedBatches(managedEvents(), adjacent, gap, next, newFee, newBase, nextSession))
	if err != nil || len(updates) != 7 {
		t.Fatal(err, updates)
	}
	for i, s := range updates {
		if s.Complete() != (i != 2 && i != 6) {
			t.Fatal("bad continuity", i, s)
		}
	}
	if updates[3].Rate.Revision != 7 || updates[4].Rate.Revision != 21 || updates[4].Reference.Base.Revision != 11 || updates[5].Reference.Base.Revision != 19 {
		t.Fatal("committed projection did not advance independently", updates)
	}
}

func TestManagedClearAndRollback(t *testing.T) {
	for _, tc := range []struct {
		stream Stream
		table  string
		floor  int64
	}{
		{Directory, "fut_vcb", 12},
		{Directory, "fut_sess_contents", 8},
		{FeeRate, "futures_rate", 8},
		{Participant, "part", 13},
	} {
		t.Run(tc.table, func(t *testing.T) {
			begin := Event{Stream: tc.stream, Kind: "begin"}
			clearTable := Event{Stream: tc.stream, Kind: "clear", Table: tc.table, Value: tc.floor}
			rollback := []Event{begin, clearTable, {Stream: tc.stream, Kind: "rollback"}}
			commit := []Event{begin, clearTable, {Stream: tc.stream, Kind: "commit"}}
			for _, removal := range [][]Event{commit, {clearTable}} {
				var updates []ManagedSnapshot
				h := ManagedHandlers{Update: func(v *ManagedView) error {
					s, _ := v.Snapshot(222)
					updates = append(updates, s)
					return nil
				}}
				err := readManaged(t.Context(), "TEST001", h, managedBatches(managedEvents(), rollback, removal))
				if err != nil || len(updates) != 3 || !updates[0].Complete() || !reflect.DeepEqual(updates[0], updates[1]) ||
					updates[2].Complete() || !reflect.DeepEqual(updates[0].Cursors, updates[2].Cursors) {
					t.Fatal("stale data at unchanged revision", err, updates)
				}
			}
		})
	}
}

func TestManagedClearingResetRollback(t *testing.T) {
	for _, tc := range []struct {
		stream Stream
		table  string
	}{
		{Participant, "part"},
		{Clearing, "money_clearing"},
	} {
		t.Run(tc.table, func(t *testing.T) {
			o, err := NewClearingObservation("TEST001", clearingDay, 304, 305)
			if err != nil {
				t.Fatal(err)
			}
			var complete []bool
			h := ManagedHandlers{Clearing: o.Apply, Update: func(v *ManagedView) error {
				s, _ := v.Snapshot(222)
				complete = append(complete, s.Complete())
				return nil
			}}
			reset := []Event{
				{Stream: tc.stream, Kind: "begin"},
				{Stream: tc.stream, Kind: "clear", Table: tc.table, Value: math.MaxInt64},
			}
			rollback := []Event{{Stream: tc.stream, Kind: "rollback"}}
			err = readManaged(t.Context(), "TEST001", h, managedBatches(managedEvents(), reset, rollback))
			if err != nil || !slices.Equal(complete, []bool{true, false, true}) {
				t.Fatalf("complete=%v err=%v", complete, err)
			}
		})
	}
}

func TestManagedDiscontinuity(t *testing.T) {
	for _, name := range managedStreams {
		for _, kind := range []string{"life", "close"} {
			t.Run(string(name)+"/"+kind, func(t *testing.T) {
				var calls int
				h := ManagedHandlers{Update: func(v *ManagedView) error {
					calls++
					if s, why := v.Snapshot(222); !s.Complete() {
						t.Fatal(why)
					}
					return nil
				}}
				lost := []Event{{Stream: name, Kind: kind, Value: 123}, {Stream: name, Kind: "online"}}
				err := readManaged(t.Context(), "TEST001", h, managedBatches(managedEvents(), lost, managedEvents()))
				if err == nil || calls != 1 {
					t.Fatal("published past discontinuity", calls, err)
				}
			})
		}
	}
}

func TestManagedFailureAndShutdown(t *testing.T) {
	for _, mode := range []string{"listener", "cancel", "cancel_before_poll", "consumer", "account", "clearing", "conflict", "reset", "early_online"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var view *ManagedView
			var calls int
			failure := errors.New("stop")
			h := ManagedHandlers{Update: func(v *ManagedView) error {
				calls++
				view = v
				if mode == "consumer" {
					return failure
				}
				if mode == "cancel" {
					cancel()
				}
				return nil
			}}
			if mode == "account" {
				h.Account = func(Event) error { return failure }
			}
			if mode == "clearing" {
				h.Clearing = func(Event) error { return failure }
			}
			err := readManaged(ctx, "TEST001", h, func(emit func(Event) error, poll func() error) error {
				for _, e := range managedEvents() {
					if err := emit(e); err != nil {
						return err
					}
				}
				switch mode {
				case "listener":
					return failed("listener_lost", Directory, 1, failure)
				case "cancel_before_poll":
					cancel()
				case "conflict":
					return managedBatches(clearTxn(FeeRate, "futures_rate", Row{ID: 1, Rev: 7, Removed: true}))(emit, poll)
				case "reset":
					return emit(Event{Stream: Clearing, Kind: "clear", Table: "money_clearing", Value: math.MaxInt64})
				case "early_online":
					return managedBatches([]Event{{Stream: Participant, Kind: "begin"}, {Stream: Participant, Kind: "online"}})(emit, poll)
				}
				return poll()
			})
			if err == nil {
				t.Fatal("failure lost")
			}
			if mode == "consumer" || mode == "cancel" {
				if calls != 1 {
					t.Fatal(calls)
				}
				if s, _ := view.Snapshot(222); s.Complete() {
					t.Fatal("view usable after shutdown")
				}
			} else if calls != 0 {
				t.Fatal("unchecked publication", calls)
			}
			switch mode {
			case "cancel", "cancel_before_poll":
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case "listener":
				if got := DescribeFailure(err); got != (Failure{Stage: "listener_lost", Stream: Directory, Code: 1}) {
					t.Fatal(got)
				}
			case "consumer", "account", "clearing":
				if !errors.Is(err, failure) {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestManagedRevisionHistory(t *testing.T) {
	const updates = 10000
	var checked bool
	h := ManagedHandlers{Update: func(v *ManagedView) error {
		checked = true
		s, why := v.Snapshot(222)
		if !s.Complete() || s.Reference.Base.Revision != 11+updates || s.Reference.Base.Rate != 11+updates || s.Rate.Revision != 11+updates {
			t.Fatal("wrong committed version", s, why)
		}
		if len(v.dir.seen) != 2 || len(v.rates.seen) != 1 {
			t.Fatalf("retained revisions after %d updates: directory=%d rates=%d", updates, len(v.dir.seen), len(v.rates.seen))
		}
		return nil
	}}
	err := readManaged(t.Context(), "TEST001", h, func(emit func(Event) error, poll func() error) error {
		for _, e := range managedEvents() {
			if err := emit(e); err != nil {
				return err
			}
		}
		base := clearTxn(Directory, "fut_vcb", Row{ID: 1, directory: &directoryRow{base: FuturesBase{Code: "BR"}}})
		rate := clearTxn(FeeRate, "futures_rate", Row{ID: 1, Session: 304, Instrument: 222, rateExchange: "0.01", rateClearing: "0.25"})
		for rev := int64(12); rev < 12+updates; rev++ {
			base[1].Row.Rev, rate[1].Row.Rev = rev, rev
			base[1].Row.directory.base.Rate = int32(rev)
			for _, tx := range [][]Event{base, rate} {
				for _, e := range tx {
					if err := emit(e); err != nil {
						return err
					}
				}
			}
		}
		return poll()
	})
	if err != nil || !checked {
		t.Fatal(err, checked)
	}
}

func TestManagedRevisionReplay(t *testing.T) {
	for _, stream := range []Stream{Directory, FeeRate} {
		for _, mode := range []string{"live", "evicted", "tombstone", "within_commit"} {
			t.Run(string(stream)+"/"+mode, func(t *testing.T) {
				table := "fut_vcb"
				row := Row{ID: 1, Rev: 11, directory: &directoryRow{base: FuturesBase{Code: "BR"}}}
				if stream == FeeRate {
					table = "futures_rate"
					row = Row{ID: 1, Rev: 7, Session: 304, Instrument: 222, rateExchange: "0.00", rateClearing: "0.25"}
				}
				next := row
				next.Rev++
				switch mode {
				case "live":
					next.ID++
				case "tombstone":
					next = Row{ID: row.ID, Rev: next.Rev, Removed: true}
					row = next
				}
				events := clearTxn(stream, table, next)
				if mode == "within_commit" {
					row = next
				} else if mode != "evicted" {
					// The exact replay of a live row or current deletion is valid.
					events = append(events, clearTxn(stream, table, row)...)
				}
				row.ID++
				conflict := clearTxn(stream, table, row)
				var calls int
				h := ManagedHandlers{Update: func(*ManagedView) error { calls++; return nil }}
				batches := [][]Event{managedEvents(), events, conflict}
				if mode == "within_commit" {
					batches = [][]Event{batches[0], append(events[:2], conflict[1:]...)}
				}
				err := readManaged(t.Context(), "TEST001", h, managedBatches(batches...))
				if err == nil || calls != len(batches)-1 {
					t.Fatal("revision check", calls, err)
				}
			})
		}
	}
}

func TestManagedOutOfOrderRate(t *testing.T) {
	other := clearTxn(FeeRate, "futures_rate", Row{
		ID: 2, Rev: 9, Session: 304, Instrument: 333, rateExchange: "0.01", rateClearing: "0.25",
	})
	for _, mode := range []string{"update", "delete", "before_online", "after_reset"} {
		t.Run(mode, func(t *testing.T) {
			change := clearTxn(FeeRate, "futures_rate", Row{
				ID: 1, Rev: 8, Session: 304, Instrument: 222, rateExchange: "0.02", rateClearing: "0.25",
				Removed: mode == "delete",
			})
			initial := managedEvents()
			// Both rows follow revision 7, but applying 9 first would silently discard 8.
			batches := [][]Event{initial, {other[0], other[1], change[1], change[2]}}
			wantCalls := 1
			if mode == "before_online" || mode == "after_reset" {
				// Separate commits during initial snapshot assembly.
				i := slices.IndexFunc(initial, func(e Event) bool { return e.Kind == "online" })
				prefix := initial[:i]
				if mode == "after_reset" {
					// A copy from before a full reset cannot prove a replay.
					reset := Event{Stream: FeeRate, Kind: "clear", Table: "futures_rate", Value: math.MaxInt64}
					start := slices.IndexFunc(prefix, func(e Event) bool { return e.Stream == FeeRate && e.Kind == "begin" })
					prefix = slices.Concat(prefix[:start], change, []Event{reset}, prefix[start:])
				}
				batches = [][]Event{slices.Concat(prefix, other, change, initial[i:])}
				wantCalls = 0
			}
			var calls int
			h := ManagedHandlers{Update: func(v *ManagedView) error {
				calls++
				s, why := v.Snapshot(222)
				if calls > wantCalls {
					t.Fatalf("published after regressed revision: complete=%v rate=%d cursor=%d reason=%q",
						s.Complete(), s.Rate.Revision, s.Cursors[FeeRate].Revisions["futures_rate"], why)
				}
				if !s.Complete() || s.Rate.Revision != 7 {
					t.Fatal("invalid initial rate", s.Rate, why)
				}
				return nil
			}}
			err := readManaged(t.Context(), "TEST001", h, managedBatches(batches...))
			if err == nil || calls != wantCalls {
				t.Fatal("expected rejection at fee commit", calls, err)
			}
		})
	}
}

func TestManagedMissingRate(t *testing.T) {
	events := managedEvents()
	// The contract exists but its rate belongs to another session.
	for _, e := range events {
		if e.Stream == FeeRate && e.Row != nil {
			e.Row.Session--
		}
	}
	tx := clearTxn(FeeRate, "futures_rate", Row{
		ID: 2, Rev: 8, Session: 304, Instrument: 222, rateExchange: "0.01", rateClearing: "0.25",
	})
	rollback := []Event{tx[0], tx[1], {Stream: FeeRate, Kind: "rollback"}}
	remove := []Event{{Stream: FeeRate, Kind: "clear", Table: "futures_rate", Value: 9}}
	var calls int
	h := ManagedHandlers{Update: func(v *ManagedView) error {
		calls++
		s, why := v.Snapshot(222)
		if calls == 3 {
			if !s.Complete() || s.Rate.Revision != 8 {
				t.Fatal("rate not visible after commit", why)
			}
			return nil
		}
		if s.Complete() || why != "missing futures_rate for session and instrument" {
			t.Fatal("unexpected snapshot while rate is missing", calls, why)
		}
		allocs := testing.AllocsPerRun(100, func() {
			if _, err := v.rates.result(304, 222); err == nil {
				t.Fatal("missing rate accepted")
			}
		})
		if allocs != 0 {
			t.Errorf("repeated missing rate lookup allocated %g times", allocs)
		}
		return nil
	}}
	if err := readManaged(t.Context(), "TEST001", h, managedBatches(events, rollback, tx, remove)); err != nil || calls != 4 {
		t.Fatal(err, calls)
	}
}

// Measure local delivery and snapshot construction separately from native I/O.
// Keep a stable directory and rate table while the selected position changes.
func BenchmarkManagedSnapshot(b *testing.B) {
	benchmarkManagedSnapshot(b, true)
}

func BenchmarkManagedMissingRate(b *testing.B) {
	benchmarkManagedSnapshot(b, false)
}

func benchmarkManagedSnapshot(b *testing.B, present bool) {
	events := managedEvents()
	if !present {
		for _, e := range events {
			if e.Stream == FeeRate && e.Row != nil {
				e.Row.Session--
			}
		}
	}
	for i := int32(1); i <= 1000; i++ {
		events = append(events, clearTxn(FeeRate, "futures_rate", Row{
			ID: int64(i) + 1, Rev: int64(i) + 7, Session: 304, Instrument: 1000 + i,
			rateExchange: "0.00", rateClearing: "0.25",
		})...)
	}
	h := ManagedHandlers{Update: func(v *ManagedView) error {
		s, why := v.Snapshot(222)
		if present && (!s.Complete() || s.Rate.Revision != 7) || !present && (s.Complete() || why != "missing futures_rate for session and instrument") {
			b.Fatal(why)
		}
		return nil
	}}
	err := readManaged(b.Context(), "TEST001", h, func(emit func(Event) error, poll func() error) error {
		if err := managedBatches(events)(emit, poll); err != nil {
			return err
		}
		tx := clearTxn(Positions, "position", Row{ID: 1, Rev: 7, Instrument: 222, Quantity: 3, openingKnown: true})
		for b.Loop() {
			tx[1].Row.Rev++
			for _, e := range tx {
				if err := emit(e); err != nil {
					return err
				}
			}
			if err := poll(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
}
