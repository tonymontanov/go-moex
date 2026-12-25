package main

import (
	"fmt"

	"github.com/tonymontanov/go-moex/internal/twime"
)

// As in forts.addressedCancel, these causes do not confirm a client cancel.
const otherCancelFlags = twime.FlagCOD | twime.FlagDueToCrossCancel | twime.FlagUKS | twime.FlagNCC | twime.FlagClearing

type orderKey struct {
	session int32
	order   int64
}

type placedOrder struct {
	orderKey
	client   uint64
	security int32
	qty      uint32
}

// A 7019 reports the remaining quantity after the fill. Require a consistent
// chain from the submitted quantity, counting each trade only once.
func (p placedOrder) remainder(fills []twime.ExecutionSingleReport) (uint32, error) {
	left := p.qty
	seen := make(map[int64]twime.ExecutionSingleReport)
	for _, f := range fills {
		if f.TradingSessionID != p.session || f.OrderID != p.order {
			continue
		}
		if prev, ok := seen[f.TrdMatchID]; ok {
			if prev != f {
				return 0, fmt.Errorf("conflicting execution for OrderID=%d TrdMatchID=%d", p.order, f.TrdMatchID)
			}
			continue
		}
		if f.SecurityID != p.security || f.Side != twime.SideBuy ||
			(f.ClOrdID != 0 && f.ClOrdID != twime.NullUint64 && f.ClOrdID != p.client) ||
			f.TrdMatchID <= 0 || f.TrdMatchID == twime.NullInt64 || f.LastQty == 0 ||
			f.LastQty > left || f.OrderQty != left-f.LastQty {
			return 0, fmt.Errorf("inconsistent execution for OrderID=%d", p.order)
		}
		seen[f.TrdMatchID] = f
		left = f.OrderQty
	}
	return left, nil
}

// A 7007 carries only a count. On the dedicated test account each nonzero
// remainder needs exactly one matching 7017 preceding this summary.
func (a orderReply) verifyMassCancel(req twime.OrderMassCancelRequest, orders []placedOrder) error {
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
		if !ok || c.OrderQty != p.left || !c.Flags.Has(twime.FlagMassCancel) || c.Flags&otherCancelFlags != 0 ||
			(!c.Unsolicited() && c.ClOrdID != req.ClOrdID && c.ClOrdID != p.client) {
			return fmt.Errorf("unexpected cancel for TradingSessionID=%d OrderID=%d OrderQty=%d", k.session, k.order, c.OrderQty)
		}
		delete(pending, k)
	}
	for k, p := range pending {
		return fmt.Errorf("unconfirmed cancellation for TradingSessionID=%d OrderID=%d remaining=%d", k.session, k.order, p.left)
	}
	return nil
}
