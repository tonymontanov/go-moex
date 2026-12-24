package plaza

import (
	"context"
	"errors"
	"maps"
	"math"
	"time"
)

// Directory identifies the futures-only REFDATA projection in managed cursors.
// It excludes the private user table of Profile.
const Directory Stream = "futures_directory"

const directory = Directory

// FuturesTerms preserves CGate decimals and local time without assigning
// a settlement currency or a time zone.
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

// FuturesBase is the fut_vcb row. Currency is the base contract's curr.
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

// FuturesDirectory is a committed REFDATA snapshot at ONLINE.
type FuturesDirectory struct {
	Life      int64          `json:"life"`
	Online    time.Time      `json:"online_at"`
	Contracts []FuturesTerms `json:"contracts"`
	Bases     []FuturesBase  `json:"bases"`
}

// FuturesReference ties one contract and its base to the same snapshot.
type FuturesReference struct {
	Life     int64
	Online   time.Time
	Contract FuturesTerms
	Base     FuturesBase
}

// Lookup joins a unique (sess_id, isin_id) to its unique base_contract_code.
// Recheck uniqueness for snapshots deserialized outside directorySnapshot.
func (d *FuturesDirectory) Lookup(session, instrument int32) (FuturesReference, error) {
	if d.Life <= 0 || d.Online.IsZero() || session <= 0 || instrument <= 0 {
		return FuturesReference{}, errors.New("invalid REFDATA snapshot or key")
	}
	var ref = FuturesReference{Life: d.Life, Online: d.Online}
	for _, row := range d.Contracts {
		if row.Session != session || row.Instrument != instrument {
			continue
		}
		if ref.Contract.Instrument != 0 || row.Base == "" || row.Short == "" || row.Symbol == "" {
			return FuturesReference{}, errors.New("ambiguous or incomplete REFDATA contract")
		}
		ref.Contract = row
	}
	if ref.Contract.Instrument == 0 {
		return FuturesReference{}, errors.New("missing REFDATA contract")
	}
	for _, base := range d.Bases {
		if base.Code != ref.Contract.Base {
			continue
		}
		if ref.Base.Code != "" {
			return FuturesReference{}, errors.New("ambiguous REFDATA base")
		}
		ref.Base = base
	}
	if ref.Base.Code == "" {
		return FuturesReference{}, errors.New("missing REFDATA base")
	}
	if ref.Contract.Revision <= 0 || ref.Base.Revision <= 0 {
		return FuturesReference{}, errors.New("invalid REFDATA revision")
	}
	return ref, nil
}

type directoryKey struct {
	table string
	rev   int64
}

type directoryVersion struct {
	id      int64
	removed bool
	data    directoryRow
}

type directoryReplica struct {
	*Replica
	seen   map[directoryKey]directoryVersion
	online time.Time
	cached FuturesDirectory
}

func newDirectoryReplica() *directoryReplica {
	r := &Replica{states: make(map[Stream]*streamState)}
	r.reset(directory, 0)
	return &directoryReplica{Replica: r, seen: make(map[directoryKey]directoryVersion)}
}

func (r *directoryReplica) apply(e Event) error {
	if e.Stream != directory || e.Kind == "close" {
		return errors.New("directory stream lost")
	}
	s := r.states[directory]
	cleared := e.Kind == "clear" && !s.tx
	switch e.Kind {
	case "life":
		clear(r.seen)
		r.online = time.Time{}
		r.cached = FuturesDirectory{}
	case "commit":
		for _, change := range s.pending {
			if change.Kind == "clear" {
				if change.Value == math.MaxInt64 {
					return errors.New("directory reset before ONLINE")
				}
				cleared = true
				continue
			}
			row := change.Row
			v := directoryVersion{id: row.ID, removed: row.Removed}
			if !row.Removed {
				if row.directory == nil {
					return errors.New("incomplete directory row")
				}
				v.data = *row.directory
			}
			k := directoryKey{change.Table, row.Rev}
			previous, ok := r.seen[k]
			if ok && previous != v {
				return errors.New("conflicting directory revision")
			}
			if !ok && s.unverifiable(change.Table, row.Rev) {
				return errors.New("unverifiable directory revision")
			}
			r.seen[k] = v
		}
		if len(s.pending) != 0 {
			r.cached = FuturesDirectory{}
		}
	case "clear":
		if e.Value == math.MaxInt64 && !(s.online && s.tx) {
			return errors.New("directory cleared before ONLINE")
		}
		if !s.tx {
			r.cached = FuturesDirectory{}
		}
	}
	if err := r.applyEvent(e, func(table string, rev int64) {
		delete(r.seen, directoryKey{table, rev})
	}); err != nil {
		return err
	}
	if (cleared || e.Kind == "online") && s.online {
		maps.DeleteFunc(r.seen, func(k directoryKey, v directoryVersion) bool {
			return !s.tables[k.table].retained(v.id, k.rev)
		})
	}
	if e.Kind == "online" {
		r.online = time.Now().UTC()
		r.cached = FuturesDirectory{}
	}
	return nil
}

// Reuse the validated directory across polls until a committed change.
func (r *directoryReplica) result() (FuturesDirectory, error) {
	s := r.states[directory]
	if !s.online || s.tx || s.life <= 0 {
		return FuturesDirectory{}, errors.New("directory incomplete")
	}
	if r.cached.Life != 0 {
		return r.cached, nil
	}
	out := FuturesDirectory{Life: s.life, Online: r.online}
	bases := make(map[string]bool)
	for _, row := range s.rows("fut_vcb") {
		b := row.directory.base
		if b.Code == "" || bases[b.Code] {
			return FuturesDirectory{}, errors.New("ambiguous futures base")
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
			return FuturesDirectory{}, errors.New("ambiguous futures contract")
		}
		ids[id] = true
		v.Revision = row.Rev
		out.Contracts = append(out.Contracts, v)
	}
	if len(out.Contracts) == 0 || len(out.Bases) == 0 {
		return FuturesDirectory{}, errors.New("empty futures directory")
	}
	r.cached = out
	return out, nil
}

func directorySnapshot(ctx context.Context, read func(func(Event) error) error) (FuturesDirectory, error) {
	if err := ctx.Err(); err != nil {
		return FuturesDirectory{}, err
	}
	r := newDirectoryReplica()
	done := errors.New("directory complete")
	var out FuturesDirectory
	err := read(func(e Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.apply(e); err != nil {
			return err
		}
		if e.Kind == "online" {
			// Validate inside the callback so the native reader preserves
			// its failure stage for a malformed first snapshot.
			var err error
			out, err = r.result()
			if err != nil {
				return err
			}
			return done
		}
		return nil
	})
	if errors.Is(err, done) {
		return out, nil
	}
	if err == nil {
		err = errors.New("directory incomplete")
	}
	return FuturesDirectory{}, err
}
