package plaza

import (
	"context"
	"errors"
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

func futuresRateSnapshot(ctx context.Context, session, instrument int32, read func(func(Event) error) error) (FuturesRate, error) {
	if session <= 0 || instrument <= 0 {
		return FuturesRate{}, errors.New("invalid futures_rate scope")
	}
	if err := ctx.Err(); err != nil {
		return FuturesRate{}, err
	}
	r := &Replica{states: make(map[Stream]*streamState)}
	r.reset(FeeRate, 0)
	done := errors.New("fee snapshot complete")
	var result FuturesRate
	// Индекс replRev уникален в futures_rate. Проверяем дубли до
	// отбрасывания старых ревизий таблицей и только при commit.
	seen := make(map[int64]Row)
	err := read(func(e Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if e.Kind == "close" {
			return errors.New("fee stream closed before ONLINE")
		}
		if e.Stream == FeeRate && e.Kind == "life" {
			clear(seen)
		}
		if e.Stream == FeeRate && e.Kind == "commit" {
			for _, change := range r.states[FeeRate].pending {
				if change.Kind != "row" {
					continue
				}
				row := *change.Row
				if prior, ok := seen[row.Rev]; ok && prior != row {
					return errors.New("conflicting futures_rate revision")
				}
				seen[row.Rev] = row
			}
		}
		if err := r.Apply(e); err != nil {
			return err
		}
		if e.Kind != "online" {
			return nil
		}
		s := r.states[FeeRate]
		for _, row := range s.rows("futures_rate") {
			if row.Session != session || row.Instrument != instrument {
				continue
			}
			if result.Revision != 0 {
				return errors.New("ambiguous futures_rate")
			}
			if row.rateExchange == "" || row.rateClearing == "" {
				return errors.New("incomplete futures_rate")
			}
			result = FuturesRate{Session: session, Instrument: instrument, Life: s.life, Revision: row.Rev, Exchange: row.rateExchange, Clearing: row.rateClearing}
		}
		if result.Revision == 0 {
			return errors.New("missing futures_rate for session and instrument")
		}
		return done
	})
	if errors.Is(err, done) {
		return result, nil
	}
	if err == nil {
		err = errors.New("fee snapshot incomplete")
	}
	return FuturesRate{}, err
}
