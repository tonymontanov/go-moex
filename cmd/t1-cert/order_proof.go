package main

import (
	"fmt"

	"github.com/tonymontanov/go-moex/internal/twime"
)

type orderKey struct {
	session int32
	order   int64
}

type placedOrder struct {
	orderKey
	client     uint64
	security   int32
	qty        uint32 // Original quantity, unchanged by a mode 0 replacement.
	prevOrder  int64
	prevClient uint64
}

// Replay the entire prefix from the original quantity. A late predecessor
// fill reports its own remainder, but only its LastQty reduces the successor.
func (p placedOrder) remainder(fills []twime.ExecutionSingleReport) (uint32, error) {
	type tradeKey struct{ order, match int64 }
	left, prevLeft := p.qty, p.qty
	seen := make(map[tradeKey]twime.ExecutionSingleReport)
	for _, f := range fills {
		previous := p.prevOrder != 0 && f.OrderID == p.prevOrder
		if f.TradingSessionID != p.session || (!previous && f.OrderID != p.order) {
			continue
		}
		key := tradeKey{f.OrderID, f.TrdMatchID}
		if prev, ok := seen[key]; ok {
			if prev != f {
				return 0, fmt.Errorf("conflicting execution for OrderID=%d TrdMatchID=%d", f.OrderID, f.TrdMatchID)
			}
			continue
		}
		client, before := p.client, left
		if previous {
			client, before = p.prevClient, prevLeft
		}
		if f.SecurityID != p.security || f.Side != twime.SideBuy ||
			(f.ClOrdID != 0 && f.ClOrdID != twime.NullUint64 && f.ClOrdID != client) ||
			f.TrdMatchID <= 0 || f.TrdMatchID == twime.NullInt64 || f.LastQty == 0 ||
			f.LastQty > left || f.OrderQty != before-f.LastQty {
			return 0, fmt.Errorf("inconsistent execution for OrderID=%d", f.OrderID)
		}
		seen[key] = f
		left -= f.LastQty
		if previous {
			prevLeft = f.OrderQty
		}
	}
	return left, nil
}

// A 7007 carries only a count. On the dedicated test account each nonzero
// remainder needs exactly one matching 7017 preceding this summary.
func (a orderReply) verifyMassCancel(req twime.OrderMassCancelRequest, orders []placedOrder) error {
	if !a.MassCancel.ValidSummary() || a.MassCancel.ClOrdID != req.ClOrdID {
		return fmt.Errorf("invalid mass cancel summary ClOrdID=%d", a.MassCancel.ClOrdID)
	}
	if n := a.MassCancel.TotalAffectedOrders; int(n) != len(a.cancels) {
		return fmt.Errorf("TotalAffectedOrders=%d, received %d individual cancels", n, len(a.cancels))
	}
	type pendingOrder struct {
		left   uint32
		client uint64
	}
	pending := make(map[orderKey]pendingOrder)
	for _, p := range orders {
		left, err := p.remainder(a.fills)
		if err != nil {
			return err
		}
		if left != 0 {
			pending[p.orderKey] = pendingOrder{left: left, client: p.client}
		}
	}
	for _, c := range a.cancels {
		k := orderKey{c.TradingSessionID, c.OrderID}
		p, ok := pending[k]
		if !ok || c.OrderQty != p.left || !c.MatchesMassCancel(req.ClOrdID, p.client) {
			return fmt.Errorf("unexpected cancel for TradingSessionID=%d OrderID=%d OrderQty=%d", k.session, k.order, c.OrderQty)
		}
		delete(pending, k)
	}
	for k, p := range pending {
		return fmt.Errorf("unconfirmed cancellation for TradingSessionID=%d OrderID=%d remaining=%d", k.session, k.order, p.left)
	}
	return nil
}
