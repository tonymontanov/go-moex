package plaza

import (
	"context"
	"errors"
	"slices"
)

const (
	settlementIndex Stream = "settlement_index"
	positionIndex   Stream = "position_index"
)

// PositionIndex — диагностика видимости на двух уровнях. Позиции
// расчётного кода не доказывают остаток отдельного клиента.
type PositionIndex struct {
	Client             []int32 `json:"client_instruments"`
	SettlementBinding  string  `json:"settlement_binding"`
	SettlementRows     int     `json:"settlement_rows"`
	PositionLife       int64   `json:"position_life"`
	TradesLife         int64   `json:"trades_life"`
	TradesRevision     int64   `json:"trades_revision"`
	SnapshotTime       string  `json:"snapshot_time"`
	ObservedTradeLife  int64   `json:"observed_trade_life"`
	CalendarBoundary   string  `json:"calendar_boundary"`
	BoundarySession    int32   `json:"boundary_session,omitempty"`
	DealsAfterBoundary *int    `json:"visible_deals_after_boundary,omitempty"`
	DealHistoryCleared bool    `json:"deal_history_cleared"`
}

func positionSurvey(ctx context.Context, read func(func(Event) error) error) (PositionIndex, error) {
	var result PositionIndex
	r := &Replica{states: map[Stream]*streamState{}}
	r.reset(settlementIndex, 0)
	r.reset(positionIndex, 0)
	r.reset(Trades, 0)
	done := errors.New("position index complete")
	err := read(func(e Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if e.Kind == "close" {
			return errors.New("position index disconnected")
		}
		if err := r.Apply(e); err != nil {
			return err
		}
		a, p := r.states[settlementIndex], r.states[positionIndex]
		trade := r.states[Trades]
		if !trade.online || trade.tx || !a.online || !p.online || a.tx || p.tx {
			return nil
		}
		if len(a.rows("user")) == 0 {
			return errors.New("selected profile not confirmed")
		}
		result = PositionIndex{Client: []int32{}, PositionLife: p.life, SettlementBinding: "missing"}
		info := p.rows("info")
		if len(info) > 1 {
			return errors.New("ambiguous position boundary")
		}
		if len(info) == 1 {
			result.SnapshotTime = info[0].exchangeMoment
			result.TradesLife, result.TradesRevision = info[0].TradesLife, info[0].TradesRev
		}
		result.checkCalendar(trade)
		seen := map[int32]bool{}
		for _, v := range p.rows("position") {
			if v.Instrument <= 0 || seen[v.Instrument] {
				return errors.New("ambiguous client position")
			}
			seen[v.Instrument] = true
			result.Client = append(result.Client, v.Instrument)
		}
		slices.Sort(result.Client)
		var code string
		var matches int
		refs := a.rows("fut_settlement_account")
		for _, v := range refs {
			if v.selectedClient {
				matches++
				code = v.settlement
			}
		}
		if matches == 0 {
			return done
		}
		if matches != 1 || code == "" {
			result.SettlementBinding = "ambiguous"
			return done
		}
		result.SettlementBinding = "single_visible"
		for _, v := range refs {
			if !v.selectedClient && v.settlement == code {
				result.SettlementBinding = "shared"
				return done
			}
		}
		for _, v := range p.rows("position_sa") {
			if v.settlement == code {
				result.SettlementRows++
			}
		}
		return done
	})
	if !errors.Is(err, done) {
		if err == nil {
			err = errors.New("incomplete position index")
		}
		return PositionIndex{}, err
	}
	return result, nil
}

// POS.info указывает ревизию синхрособытия начала календарного дня.
// Отсутствие видимых сделок после него не подтверждает нулевую позицию.
func (idx *PositionIndex) checkCalendar(trade *streamState) {
	idx.ObservedTradeLife = trade.life
	cutoff := idx.TradesRevision
	idx.CalendarBoundary = "missing_info"
	if cutoff <= 0 || idx.TradesLife <= 0 {
		return
	}
	if trade.life != idx.TradesLife {
		idx.CalendarBoundary = "life_mismatch"
		return
	}
	if deals := trade.tables["user_deal"]; deals != nil {
		idx.DealHistoryCleared = deals.fullReset || deals.floor-1 > cutoff
	}
	idx.CalendarBoundary = "event_missing"
	if events := trade.tables["sys_events"]; events != nil && (events.fullReset || events.floor > cutoff) {
		idx.CalendarBoundary = "event_cleared"
	}
	for _, event := range trade.rows("sys_events") {
		if event.Rev != cutoff {
			continue
		}
		if event.eventType != 36 || event.eventName != "start_of_calendar_date" {
			idx.CalendarBoundary = "event_mismatch"
			return
		}
		idx.CalendarBoundary = "matched"
		idx.BoundarySession = event.Session
		count := 0
		for _, deal := range trade.rows("user_deal") {
			if deal.Rev > cutoff {
				count++
			}
		}
		idx.DealsAfterBoundary = &count
		return
	}
}
