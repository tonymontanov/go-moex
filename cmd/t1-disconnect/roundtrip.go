package main

import (
	"errors"
	"github.com/shopspring/decimal"
	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// Для изолированного опыта с одним контрактом. Повторный отчёт с тем же
// номером сделки должен совпасть целиком. Отсутствие POS не означает ноль.
func verifyLeg(before, after plaza.Snapshot, req request, ack message, reports []message, side twime.Side) error {
	bad := errors.New("не доказано исполнение одного контракта TWIME и Plaza II")
	if req.Session <= 0 || req.Client == 0 || req.Link <= 0 || req.Price <= 0 || ack.Kind != "new" || ack.Client != req.Client || ack.Link != req.Link || ack.Security != security || ack.Order <= 0 || ack.Session != req.Session || ack.Side != side || ack.Price != req.Price || ack.Quantity > 1 || len(reports) == 0 {
		return bad
	}
	fill := reports[0]
	if fill.Kind != "fill" || fill.Client != req.Client || fill.Link != req.Link || fill.Session != req.Session || fill.Security != security || fill.Order != ack.Order || fill.Deal <= 0 || fill.Quantity != 1 || fill.Remaining != 0 || fill.Side != side || fill.Price <= 0 {
		return bad
	}
	for _, r := range reports[1:] {
		if r != fill {
			return bad
		}
	}
	start, end := int64(0), int64(1)
	switch side {
	case twime.SideBuy:
		if fill.Price > req.Price {
			return bad
		}
	case twime.SideSell:
		start, end = 1, 0
		if fill.Price < req.Price {
			return bad
		}
	default:
		return bad
	}
	for _, stream := range []plaza.Stream{plaza.Book, plaza.Trades, plaza.Positions} {
		a, b := before.Cursors[stream], after.Cursors[stream]
		if !a.Online || !b.Online || a.Life <= 0 || a.Life != b.Life {
			return bad
		}
	}
	for i, s := range []plaza.Snapshot{before, after} {
		if s.Account != account || s.LatestEventSession != req.Session || len(s.Orders) != 0 || len(s.Positions) != 1 || s.Positions[0].Instrument != security || s.Positions[0].Rev <= 0 || s.Positions[0].Removed || s.Positions[0].Quantity != [2]int64{start, end}[i] {
			return bad
		}
	}
	if after.Positions[0].Rev <= before.Positions[0].Rev || len(after.Deals) != len(before.Deals)+1 {
		return bad
	}
	previous := map[int64]plaza.Row{}
	for _, d := range before.Deals {
		if d.Deal <= 0 || d.Deal == fill.Deal {
			return bad
		}
		previous[d.Deal] = d
	}
	matched := 0
	for _, d := range after.Deals {
		if old, ok := previous[d.Deal]; ok {
			if old != d {
				return bad
			}
			delete(previous, d.Deal)
			continue
		}
		px, err := decimal.NewFromString(d.Price)
		if err != nil || !px.Equal(decimal.New(fill.Price, -5)) || d.Instrument != security || d.Session != req.Session || d.Deal != fill.Deal || d.Quantity != 1 || d.BuyOrder == d.SellOrder {
			return bad
		}
		if side == twime.SideBuy && d.BuyOrder != fill.Order || side == twime.SideSell && d.SellOrder != fill.Order {
			return bad
		}
		matched++
	}
	if matched != 1 || len(previous) != 0 {
		return bad
	}
	var last plaza.Row
	for _, row := range after.OrderLog {
		if row.Order == ack.Order {
			if row.Session != req.Session || row.Instrument != security || row.ExtID != req.Link || row.Side != int8(side) {
				return bad
			}
			last = row
		}
	}
	if last.Action != 2 || last.Remaining != 0 {
		return bad
	}
	return nil
}
