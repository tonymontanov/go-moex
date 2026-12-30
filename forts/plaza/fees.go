package plaza

import (
	"context"
	"errors"
	"maps"
	"math"
	"time"
)

// FuturesRate содержит ставки futures_rate для анонимных сделок. Значения
// десятичные. Ставки адресных сделок и исполнения контракта сюда не входят.
type FuturesRate struct {
	Session    int32  `json:"sess_id"`
	Instrument int32  `json:"isin_id"`
	Life       int64  `json:"life"`
	Revision   int64  `json:"repl_rev"`
	Exchange   string `json:"exchange_fee"`
	Clearing   string `json:"clearing_fee"`
}

// RateCheck обновляет ставку независимо от завершения сверки счёта.
// При ошибке Publish получает нулевую ставку. Срок отсчитывается от открытия.
type RateCheck struct {
	Session, Instrument int32
	Publish             func(FuturesRate, time.Time)
}

type rateResult struct {
	first     FuturesRate
	ambiguous bool
}

var errMissingRate = errors.New("missing futures_rate for session and instrument")

type rateReplica struct {
	*Replica
	seen   map[int64]Row
	cached map[[2]int32]rateResult
}

func newRateReplica() *rateReplica {
	r := &Replica{states: make(map[Stream]*streamState)}
	r.reset(FeeRate, 0)
	return &rateReplica{Replica: r, seen: make(map[int64]Row)}
}

func (r *rateReplica) apply(e Event) error {
	// Проверяем дубли до отбрасывания старых ревизий таблицей и только при commit.
	seen := r.seen
	if e.Kind == "close" {
		return errors.New("fee stream closed before ONLINE")
	}
	if e.Stream == FeeRate && e.Kind == "life" {
		clear(seen)
		r.cached = nil
	}
	s := r.states[FeeRate]
	cleared := e.Kind == "clear" && !s.tx
	if cleared && e.Value == math.MaxInt64 {
		clear(seen)
	}
	// A clear can remove a rate without advancing the table revision.
	if cleared || e.Kind == "commit" && len(s.pending) != 0 {
		r.cached = nil
	}
	if e.Stream == FeeRate && e.Kind == "commit" {
		// Track the cursor in application order, including before ONLINE.
		// A higher revision for another instrument would mask a later change.
		var rev, floor int64
		if t := s.tables["futures_rate"]; t != nil {
			rev, floor = t.rev, t.floor
		}
		for _, change := range s.pending {
			if change.Kind == "clear" {
				cleared = true
				if change.Value == math.MaxInt64 {
					clear(seen)
					rev, floor = 0, 0
				} else {
					floor = max(floor, change.Value)
				}
				continue
			}
			row := *change.Row
			prior, ok := seen[row.Rev]
			if ok && prior != row {
				return errors.New("conflicting futures_rate revision")
			}
			if !ok && row.Rev >= floor && row.Rev <= rev {
				return errors.New("unverifiable futures_rate revision")
			}
			rev = max(rev, row.Rev)
			seen[row.Rev] = row
		}
	}
	if err := r.applyEvent(e, func(_ string, rev int64) { delete(seen, rev) }); err != nil {
		return err
	}
	if (cleared || e.Kind == "online") && s.online {
		t := s.tables["futures_rate"]
		maps.DeleteFunc(seen, func(rev int64, row Row) bool { return !t.retained(row.ID, rev) })
	}
	return nil
}

func (r *rateReplica) result(session, instrument int32) (FuturesRate, error) {
	s := r.states[FeeRate]
	if !s.online || s.tx || s.life <= 0 {
		return FuturesRate{}, errors.New("fee snapshot incomplete")
	}
	t := s.tables["futures_rate"]
	if t == nil {
		return FuturesRate{}, errMissingRate
	}
	// Missing keys need no cache entries. Keep the earliest revision for
	// deterministic validation of duplicate keys without sorting the table.
	if r.cached == nil {
		r.cached = make(map[[2]int32]rateResult, len(t.rows))
		for _, row := range t.rows {
			key := [2]int32{row.Session, row.Instrument}
			entry, found := r.cached[key]
			entry.ambiguous = found
			if !found || row.Rev < entry.first.Revision {
				entry.first = FuturesRate{
					Session: row.Session, Instrument: row.Instrument, Life: s.life, Revision: row.Rev,
					Exchange: row.rateExchange, Clearing: row.rateClearing,
				}
			}
			r.cached[key] = entry
		}
	}
	result, ok := r.cached[[2]int32{session, instrument}]
	if !ok {
		return FuturesRate{}, errMissingRate
	}
	if result.first.Exchange == "" || result.first.Clearing == "" {
		return FuturesRate{}, errors.New("incomplete futures_rate")
	}
	if result.ambiguous {
		return FuturesRate{}, errors.New("ambiguous futures_rate")
	}
	return result.first, nil
}

func futuresRateSnapshot(ctx context.Context, session, instrument int32, read func(func(Event) error) error) (FuturesRate, error) {
	if session <= 0 || instrument <= 0 {
		return FuturesRate{}, errors.New("invalid futures_rate scope")
	}
	if err := ctx.Err(); err != nil {
		return FuturesRate{}, err
	}
	r := newRateReplica()
	done := errors.New("fee snapshot complete")
	err := read(func(e Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.apply(e); err != nil {
			return err
		}
		if e.Kind != "online" {
			return nil
		}
		return done
	})
	if errors.Is(err, done) {
		return r.result(session, instrument)
	}
	if err == nil {
		err = errors.New("fee snapshot incomplete")
	}
	return FuturesRate{}, err
}
