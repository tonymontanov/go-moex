package astsfast

import (
	"errors"
	"slices"
	"time"

	"github.com/shopspring/decimal"
)

// Observation — переносимый архивный срез. Здесь нет реквизитов и сведений о счёте.
type Observation struct {
	Profile            string          `json:"profile"`
	Source             string          `json:"source"`
	TradingEnabled     bool            `json:"trading_enabled"`
	Market             string          `json:"market"`
	Symbol             string          `json:"symbol"`
	Board              string          `json:"board"`
	SnapshotAt         time.Time       `json:"snapshot_at"`
	Report             int64           `json:"report"`
	Status             int64           `json:"status"`
	Lot                decimal.Decimal `json:"lot"`
	Divider            int64           `json:"divider"`
	Tick               decimal.Decimal `json:"tick"`
	Currency           string          `json:"currency"`
	SettlementCurrency string          `json:"settlement_currency"`
	Bids               []Level         `json:"bids"`
	Asks               []Level         `json:"asks"`
	Matched            int             `json:"matched"`
	Applied            int             `json:"applied"`
	Tail               int             `json:"unverified_tail"`
	Missing            uint64          `json:"stream_missing"`
	VerifiedAt         time.Time       `json:"verified_at"`
	EndState           string          `json:"end_state"`
	History            []Transition    `json:"phase_history"`
}

type Level struct {
	Price    decimal.Decimal `json:"price"`
	Quantity decimal.Decimal `json:"quantity"`
}

func levels(side map[string]Level, direction int) []Level {
	result := make([]Level, 0, len(side))
	for _, l := range side {
		result = append(result, l)
	}
	slices.SortFunc(result, func(a, b Level) int { return direction * a.Price.Cmp(b.Price) })
	return result[:min(5, len(result))]
}

// Export использует только последний сверенный снимок и параметры,
// известные к его началу. Хвост потока остаётся за пределами книги.
func (r *Review) Export(market string, ref *Reference, lines LineReport) (Observation, error) {
	var out Observation
	if r.Matched == 0 || r.Recoveries != 0 || r.Incomplete != 0 || r.assembling != nil ||
		ref == nil || ref.atSnapshot == nil || ref.Phase.verifiedAt.IsZero() || r.lastStatus != 17 || r.lastConnection != 100 {
		return out, errors.New("для экспорта нужен сверенный снимок нормальных торгов с полным справочником")
	}
	d := ref.atSnapshot
	at, err := sendingTime(r.lastTime)
	if err != nil {
		return out, err
	}
	bids, asks, err := depth(r.current, d)
	if err != nil {
		return out, err
	}
	out = Observation{
		Profile: "asts-replay-v1", Source: "asts_fast_archive",
		Market: market, Symbol: r.Symbol, Board: r.Board,
		SnapshotAt: at, Report: r.LastReport, Status: r.lastStatus,
		Lot: d.RoundLot, Divider: d.LotDivider, Tick: d.Tick,
		Currency: d.Currency, SettlementCurrency: d.SettlementCurrency,
		Bids: bids, Asks: asks,
		Matched: r.Matched, Applied: r.Applied, Tail: r.Tail(), Missing: lines.Updates.Missing,
		VerifiedAt: ref.Phase.verifiedAt, EndState: ref.Phase.State, History: slices.Clone(ref.Phase.History),
	}
	return out, nil
}

func depth(orders book, d *Instrument) ([]Level, []Level, error) {
	bids, asks := map[string]Level{}, map[string]Level{}
	for _, e := range orders {
		if e.Status == "T" {
			continue
		}
		if e.Status != "O" || !e.Price.Mod(d.Tick).IsZero() {
			return nil, nil, errors.New("неизвестный статус заявки или неверный шаг цены")
		}
		side := bids
		if e.Kind == "1" {
			side = asks
		}
		k := e.Price.String()
		side[k] = Level{e.Price, side[k].Quantity.Add(e.Quantity)}
	}
	buy, sell := levels(bids, -1), levels(asks, 1)
	if len(buy) == 0 || len(sell) == 0 || !buy[0].Price.LessThan(sell[0].Price) {
		return nil, nil, errors.New("нет двусторонней книги с положительным спредом")
	}
	return buy, sell, nil
}
