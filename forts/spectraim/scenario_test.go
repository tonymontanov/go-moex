package spectraim

import (
	"context"
	"errors"
	"math"
	"testing"
)

type fakeCalculator struct {
	calls   int
	orders  []Order
	invalid bool
	fail    bool
}

func (c *fakeCalculator) SetPosition(account string, p Position) (Requirements, error) {
	c.calls++
	return Requirements{Client: 10}, nil
}
func (c *fakeCalculator) ChangeOrder(account string, o Order) (Requirements, error) {
	c.calls++
	c.orders = append(c.orders, o)
	if c.invalid {
		return Requirements{Client: math.NaN()}, nil
	}
	if c.fail {
		return Requirements{}, errors.New("нет соединения")
	}
	return Requirements{Client: float64(c.calls) * 10}, nil
}

func TestComparison(t *testing.T) {
	o := Order{Instrument: "BR-1.27", Buy: true, Price: 202.42, Quantity: 1}
	old := o
	old.ID = "order"
	old.Price = 201
	old.Quantity = 2
	p := Portfolio{Account: "TEST001", Positions: []Position{{Instrument: o.Instrument}}, Orders: []Order{old}}
	c := new(fakeCalculator)
	result, err := Compare(t.Context(), c, p, o, old.ID)
	if err != nil || result.Before.Client != 20 || result.After.Client != 40 || len(c.orders) != 3 || c.orders[1].Price != 201 || c.orders[1].Quantity != -2 || c.orders[2] != o || p.Orders[0] != old {
		t.Fatal(result, c, err)
	}
	for _, mode := range []string{"empty", "unknown", "duplicate", "position", "side", "instrument", "zero", "nan", "cancel", "invalid", "fail"} {
		t.Run(mode, func(t *testing.T) {
			next, portfolio, id := o, p, old.ID
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			c := new(fakeCalculator)
			switch mode {
			case "empty":
				portfolio.Positions = nil
			case "unknown":
				id = "missing"
			case "duplicate":
				portfolio.Orders = []Order{old, old}
			case "position":
				portfolio.Positions = []Position{{Instrument: o.Instrument, Quantity: 1}}
			case "side":
				next.Buy = false
			case "instrument":
				next.Instrument += "\x00"
			case "zero":
				next.Price = 0
			case "nan":
				next.Price = math.NaN()
			case "cancel":
				stop()
			case "invalid":
				c.invalid = true
			case "fail":
				c.fail = true
			}
			r, e := Compare(ctx, c, portfolio, next, id)
			if e == nil || r != (Comparison{}) || (!c.invalid && !c.fail && c.calls != 0) {
				t.Fatal(e, c, r)
			}
		})
	}
	p.Orders = nil
	result, err = Compare(t.Context(), new(fakeCalculator), p, o, "")
	if err != nil || result.Before.Client != 10 || result.After.Client != 20 {
		t.Fatal(err, result)
	}
}
