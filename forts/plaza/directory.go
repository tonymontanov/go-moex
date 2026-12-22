package plaza

import (
	"context"
	"errors"
	"math"
	"time"
)

// directory — отдельная проекция REFDATA без таблицы user.
const directory Stream = "futures_directory"

// FuturesTerms возвращает десятичные значения и время из CGate без
// подстановки валюты расчётов или часового пояса.
type FuturesTerms struct {
	Revision     int64  `json:"revision"`
	Session      int32  `json:"sess_id"`
	Instrument   int32  `json:"isin_id"`
	Short        string `json:"short_isin"`
	Symbol       string `json:"isin"`
	Base         string `json:"base_contract_code"`
	Tick         string `json:"min_step"`
	TickValue    string `json:"step_price"`
	TickClearing string `json:"step_price_clr"`
	TickCurrent  string `json:"step_price_curr"`
	Size         string `json:"xlot_volume"`
	LastTrade    string `json:"last_trade_date"`
	Mode         int32  `json:"trade_mode_id"`
	State        int32  `json:"state"`
}
type FuturesBase struct {
	Revision int64  `json:"revision"`
	Code     string `json:"base_contract_code"`
	Currency string `json:"curr"`
	Rate     int32  `json:"rate_id"`
}
type directoryRow struct {
	terms FuturesTerms
	base  FuturesBase
}
type FuturesDirectory struct {
	Life      int64          `json:"life"`
	Online    time.Time      `json:"online_at"`
	Contracts []FuturesTerms `json:"contracts"`
	Bases     []FuturesBase  `json:"bases"`
}

func directorySnapshot(ctx context.Context, read func(func(Event) error) error) (FuturesDirectory, error) {
	if e := ctx.Err(); e != nil {
		return FuturesDirectory{}, e
	}
	r := &Replica{states: make(map[Stream]*streamState)}
	r.reset(directory, 0)
	done := errors.New("directory complete")
	var out FuturesDirectory
	type key struct {
		table string
		rev   int64
	}
	type version struct {
		id      int64
		removed bool
		data    directoryRow
	}
	seen := make(map[key]version)
	err := read(func(e Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if e.Stream != directory || e.Kind == "close" {
			return errors.New("directory stream lost")
		}
		if e.Kind == "life" {
			clear(seen)
		}
		s := r.states[directory]
		if e.Kind == "commit" {
			for _, change := range s.pending {
				if change.Kind == "clear" && change.Value == math.MaxInt64 {
					return errors.New("directory reset before ONLINE")
				}
				if change.Kind != "row" {
					continue
				}
				row := change.Row
				v := version{id: row.ID, removed: row.Removed}
				if !row.Removed {
					if row.directory == nil {
						return errors.New("incomplete directory row")
					}
					v.data = *row.directory
				}
				k := key{change.Table, row.Rev}
				if previous, ok := seen[k]; ok && previous != v {
					return errors.New("conflicting directory revision")
				}
				seen[k] = v
			}
		}
		if e.Kind == "clear" && e.Value == math.MaxInt64 {
			return errors.New("directory cleared before ONLINE")
		}
		if err := r.Apply(e); err != nil {
			return err
		}
		if e.Kind != "online" {
			return nil
		}
		out.Life, out.Online = s.life, time.Now().UTC()
		bases := make(map[string]bool)
		for _, row := range s.rows("fut_vcb") {
			b := row.directory.base
			if b.Code == "" || bases[b.Code] {
				return errors.New("ambiguous futures base")
			}
			bases[b.Code] = true
			b.Revision = row.Rev
			out.Bases = append(out.Bases, b)
		}
		ids := make(map[[2]int32]bool)
		for _, row := range s.rows("fut_sess_contents") {
			v := row.directory.terms
			id := [2]int32{v.Session, v.Instrument}
			if v.Session <= 0 || v.Instrument <= 0 || ids[id] || v.Symbol == "" || v.Short == "" || v.Base == "" {
				return errors.New("ambiguous futures contract")
			}
			ids[id] = true
			v.Revision = row.Rev
			out.Contracts = append(out.Contracts, v)
		}
		if len(out.Contracts) == 0 || len(out.Bases) == 0 {
			return errors.New("empty futures directory")
		}
		return done
	})
	if errors.Is(err, done) {
		return out, nil
	}
	if err == nil {
		err = errors.New("directory incomplete")
	}
	return FuturesDirectory{}, err
}
