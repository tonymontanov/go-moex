package plaza

import (
	"context"
	"errors"
	"fmt"
	"math"
)

// ManagedHandlers run synchronously on the reader's thread. Any handler error
// stops the whole read. Account and Clearing are optional event sinks, suitable
// for AccountRecorder.WriteEvent and ClearingObservation.Apply respectively.
// Update runs after native state checks, once per poll with delivered events.
// It must not retain the view or use it from another goroutine.
// On transport failure discard both projections even if no close event arrived.
type ManagedHandlers struct {
	Account  func(Event) error
	Clearing func(Event) error
	Update   func(*ManagedView) error
}

// ManagedCursor preserves the last committed revisions during a transaction.
type ManagedCursor struct {
	Cursor
	InTransaction bool
}

// ManagedSnapshot carries independent stream cursors even while waiting for
// ONLINE or commit. Data is returned only at a complete boundary.
type ManagedSnapshot struct {
	complete  bool
	Cursors   map[Stream]ManagedCursor
	Account   Snapshot
	Funds     FundsSnapshot
	Reference FuturesReference
	Rate      FuturesRate
}

// Complete reports a consistent local read for one contract. CLR readiness
// means ONLINE outside a transaction. Proof of a particular clearing still
// requires ClearingObservation.Proof.
func (s ManagedSnapshot) Complete() bool { return s.complete }

// ManagedView is valid only inside ManagedHandlers.Update. Snapshots returned
// by it are independent of later callbacks.
type ManagedView struct {
	account *Replica
	dir     *directoryReplica
	rates   *rateReplica
	active  bool
}

var managedStreams = []Stream{Book, Trades, Positions, Participant, Clearing, Directory, FeeRate}

func (v *ManagedView) state(name Stream) *streamState {
	switch name {
	case Directory:
		return v.dir.states[name]
	case FeeRate:
		return v.rates.states[name]
	default:
		return v.account.states[name]
	}
}

// Snapshot selects the contract and fee for the latest TRADE session. The
// second result explains an incomplete read. A snapshot is historical as soon
// as its callback returns and cannot establish continuing transport health.
func (v *ManagedView) Snapshot(instrument int32) (ManagedSnapshot, string) {
	if !v.active {
		return ManagedSnapshot{}, "inactive managed view"
	}
	out := ManagedSnapshot{Cursors: make(map[Stream]ManagedCursor, len(managedStreams))}
	var waiting Stream
	for _, name := range managedStreams {
		s := v.state(name)
		out.Cursors[name] = ManagedCursor{Cursor: s.cursor(), InTransaction: s.tx}
		if waiting == "" && (s.life <= 0 || !s.online || s.tx) {
			waiting = name
		}
	}
	if waiting != "" {
		return out, fmt.Sprintf("waiting for %s ONLINE / commit", waiting)
	}
	account, why := v.account.Snapshot()
	if why != "" {
		return out, why
	}
	// Match the v2 projection. The full PART cursor remains in out.Cursors.
	delete(account.Cursors[Participant].Revisions, "sys_events")
	funds, ok := v.account.ParticipantFunds()
	if !ok {
		return out, "waiting for participant funds"
	}
	dir, err := v.dir.result()
	if err != nil {
		return out, err.Error()
	}
	ref, err := dir.Lookup(account.LatestEventSession, instrument)
	if err != nil {
		return out, err.Error()
	}
	rate, err := v.rates.result(account.LatestEventSession, instrument)
	if err != nil {
		return out, err.Error()
	}
	out.Account, out.Funds, out.Reference, out.Rate = account, funds, ref, rate
	out.complete = true
	return out, ""
}

func (h ManagedHandlers) deliver(e Event) error {
	if h.Account != nil && accountEvent(e) {
		account := e
		if e.Stream == Participant && e.Row != nil && h.Clearing != nil {
			// PART is the only shared row. Neither sink owns the other's copy.
			row := *e.Row
			account.Row = &row
		}
		if err := h.Account(account); err != nil {
			return err
		}
	}
	if h.Clearing != nil && clearingStream(e.Stream) {
		return h.Clearing(e)
	}
	return nil
}

func (v *ManagedView) apply(e Event, h ManagedHandlers) error {
	s := v.state(e.Stream)
	if s == nil {
		return errors.New("unexpected managed stream")
	}
	if e.Kind == "close" || e.Kind == "life" && s.life != 0 {
		if err := h.deliver(e); err != nil {
			return err
		}
		return fmt.Errorf("%s: managed stream interrupted", e.Stream)
	}
	if s.online {
		if e.Kind == "clear" && e.Value == math.MaxInt64 && !s.tx {
			return fmt.Errorf("%s: managed table reset", e.Stream)
		}
		if e.Kind == "commit" {
			for _, change := range s.pending {
				if change.Kind == "clear" && change.Value == math.MaxInt64 {
					return fmt.Errorf("%s: managed table reset", e.Stream)
				}
			}
		}
	}
	switch e.Stream {
	case Directory:
		return v.dir.apply(e)
	case FeeRate:
		return v.rates.apply(e)
	}
	if err := v.account.Apply(e); err != nil {
		return err
	}
	return h.deliver(e)
}

func readManaged(ctx context.Context, account string, h ManagedHandlers, read func(func(Event) error, func() error) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(account) != 7 || h.Update == nil {
		return errors.New("invalid managed reader configuration")
	}
	v := ManagedView{account: NewReplica(account), dir: newDirectoryReplica(), rates: newRateReplica()}
	v.account.clearing = true
	v.account.reset(Participant, 0)
	v.account.reset(Clearing, 0)
	var dirty bool
	var failure error
	err := read(func(e Event) error {
		if failure == nil {
			failure = ctx.Err()
		}
		if failure == nil {
			failure = v.apply(e, h)
			dirty = true
		}
		return failure
	}, func() error {
		if failure != nil {
			return failure
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !dirty {
			return nil
		}
		dirty = false
		v.active = true
		failure = h.Update(&v)
		v.active = false
		return failure
	})
	if err != nil {
		return err
	}
	if failure != nil {
		return failure
	}
	return ctx.Err()
}
