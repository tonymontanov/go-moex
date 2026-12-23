package forts

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestAccountGatewayReplaceModes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mode      types.TWIMEReplaceMode
		qty, left int64
		fault     string
	}{
		{"keep", types.TWIMEReplaceKeepLeaves, 0, 6, ""},
		{"set", types.TWIMEReplaceSetLeaves, 8, 8, ""},
		{"total", types.TWIMEReplaceSetTotal, 8, 4, ""},
		{"reached", types.TWIMEReplaceSetTotal, 4, 0, ""},
		{"below", types.TWIMEReplaceSetTotal, 3, 0, ""},
		{"rejected", types.TWIMEReplaceSetTotal, 4, 6, "reject"},
		{"lost-7017", types.TWIMEReplaceSetTotal, 4, 0, "lost"},
		{"lost-7018", types.TWIMEReplaceSetTotal, 8, 4, "lost"},
		{"refused-7017", types.TWIMEReplaceSetTotal, 4, 0, "refuse"},
		{"refused-7018", types.TWIMEReplaceSetTotal, 8, 4, "refuse"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, conn := twimetest.NewAccountPipe(t, twAccount, twSecurityID)
				c := pipeClient(t, nil, nil)
				var events []TWIMEApplication
				if err := c.SetTWIMEApply(func(a TWIMEApplication) (uint64, error) {
					if tc.fault == "refuse" && a.SeqNo == 3 && !a.Retransmitted {
						return 0, errors.New("owner refused reply")
					}
					events = append(events, a)
					return a.SeqNo, nil
				}); err != nil {
					t.Fatal(err)
				}
				connectPipe(t, c, g.Gateway, conn)
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				tr := c.Trading()
				req := pipeOrder("41")
				req.Quantity, req.ClOrdLinkID = 10, 41
				old, err := tr.CreateOrder(ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				w, ok := g.Working(old.OrderID)
				if !ok || !g.PublishPartialFill(w, 4) || !g.RequireOrderPermitWithMarket(42, 2, time.Now().Add(time.Second), func() bool {
					return tc.fault != "reject"
				}) {
					t.Fatal("account setup")
				}
				synctest.Wait()
				if tc.fault == "lost" {
					g.LoseNextReplaceAck()
				}
				updates := tr.WatchOpenOrders(ctx)
				modify := types.ModifyOrderRequest{ClientOrderID: "42", ClOrdLinkID: 42, OrderID: old.OrderID,
					NewPrice: decimal.NewFromInt(2), NewQuantity: tc.qty, ReplaceMode: tc.mode}
				got, err := tr.ModifyOrder(ctx, modify)
				synctest.Wait()
				var buf bytes.Buffer
				if e := g.WriteCapture(&buf); e != nil {
					t.Fatal(e)
				}
				s, e := plaza.Replay(&buf, twAccount)
				if e != nil || !s.Complete() || len(s.Deals) != 1 || s.Positions[0].Quantity != 4 || ctx.Err() != nil {
					t.Fatal(s, e, err)
				}
				if tc.fault == "reject" {
					open := tr.GetOpenOrders(twSymbol)
					if !moex.IsExchange(err) || got != nil || len(c.TWIMEUncertainIDs()) != 0 || len(c.twimeIntents) != 0 ||
						len(events) != 2 || len(updates) != 0 || len(s.OrderLog) != 2 || len(open) != 1 ||
						open[0].OrderID != old.OrderID || open[0].LeavesQty != 6 || open[0].CumQty != 4 {
						t.Fatal("rejection changed the order", open, err)
					}
					return
				}
				next := g.Gateway
				if tc.fault != "" {
					if err == nil || got != nil || len(updates) != 0 || !slices.Equal(c.TWIMEUncertainIDs(), []uint64{42}) ||
						c.TWIMEState().Applied != 2 || len(events) != 2 || len(c.twimeIntents) != 1 {
						t.Fatal("premature settlement", err, c.TWIMEState())
					}
					next, conn = g.RecoveryPipe(t)
					connectPipe(t, c, next, conn)
					synctest.Wait()
					if !slices.Equal(c.TWIMEUncertainIDs(), []uint64{42}) || len(events) != 3 || !events[2].Retransmitted {
						t.Fatal("lost reply was not reconciled", c.TWIMEState())
					}
					if _, err := tr.CreateOrder(ctx, pipeOrder("42")); !errors.Is(err, ErrTWIMERequestReserved) {
						t.Fatal("retried a transmitted ID")
					}
				} else if err != nil || got == nil || len(c.TWIMEUncertainIDs()) != 0 {
					t.Fatal(got, err)
				}
				if len(events) != 3 || c.TWIMEState().Applied != 3 || len(c.twimeIntents) != 0 || c.TWIMEFillConflict() ||
					c.Account().GetSymbolPosition(twSymbol).Quantity != 4 || s.OrderLog[2].Action != 0 || s.OrderLog[2].Order != old.OrderID {
					t.Fatal("inconsistent replacement", c.TWIMEState(), s)
				}
				closed := nextUpdate(t, updates)
				if closed.Status != types.OrdStatusCanceled || closed.OrderID != old.OrderID || closed.LeavesQty != 0 || closed.CumQty != 4 {
					t.Fatal(closed)
				}
				if tc.left == 0 {
					r := events[2].Cancel
					if events[2].TemplateID != twime.TemplateOrderCancelResponse || r.ClOrdID != 42 || r.ClOrdLinkID != 41 ||
						r.OrderID != old.OrderID || r.OrderQty != 6 || closed.TWIMECancelID != 42 || closed.TWIMECancelQty != 6 ||
						len(tr.GetOpenOrders("")) != 0 || len(s.Orders) != 0 || len(s.OrderLog) != 3 || len(c.twimeReplacements) != 0 ||
						(got != nil && (got.TWIMECancelID != 42 || got.OrderID != old.OrderID || got.Status != types.OrdStatusCanceled)) {
						t.Fatal("7017 did not close the original", closed, got, s)
					}
					next.Push(r)
				} else {
					r := events[2].Replace
					successor := nextUpdate(t, updates)
					w, ok = g.Working(r.OrderID)
					if events[2].TemplateID != twime.TemplateOrderReplaceResponse || r.ClOrdID != 42 || r.PrevOrderID != old.OrderID ||
						!ok || w.Quantity != 4+tc.left || w.Remaining != tc.left || len(s.OrderLog) != 4 || len(s.Orders) != 1 ||
						s.Orders[0].Order != r.OrderID || s.Orders[0].Remaining != tc.left || successor.OrderID != r.OrderID ||
						successor.Quantity != 4+tc.left || successor.CumQty != 4 || successor.LeavesQty != tc.left ||
						(got != nil && (got.OrderID != r.OrderID || got.LeavesQty != tc.left)) {
						t.Fatal("7018 quantity mismatch", successor, got, w, s)
					}
					next.Push(r)
				}
				synctest.Wait()
				if len(events) != 4 || !events[3].Duplicate || len(updates) != 0 || c.TWIMEState().Applied != 4 {
					t.Fatal("duplicate response applied twice", c.TWIMEState())
				}
				if tc.name == "total" {
					if !g.PublishPartialFill(w, 1) {
						t.Fatal("successor fill")
					}
					if after := nextUpdate(t, updates); after.CumQty != 5 || after.LeavesQty != 3 || after.Quantity != 8 ||
						c.Account().GetSymbolPosition(twSymbol).Quantity != 5 {
						t.Fatal("double count", after)
					}
					modify.ClientOrderID, modify.ClOrdLinkID, modify.OrderID, modify.NewQuantity = "43", 43, w.OrderID, 5
					if !g.RequireOrderPermit(43, 5, time.Now().Add(time.Second)) {
						t.Fatal("permit")
					}
					final, err := tr.ModifyOrder(ctx, modify)
					if err != nil || final.TWIMECancelID != 43 || final.TWIMECancelQty != 3 || final.CumQty != 5 {
						t.Fatal("lost earlier fills in replacement chain", final, err)
					}
				}
			})
		})
	}
}

func TestAccountGatewayFinishPartial(t *testing.T) {
	for _, test := range []string{"original", "successor"} {
		t.Run(test, func(t *testing.T) {
			g, conn := twimetest.NewAccountPipe(t, twAccount, twSecurityID)
			c := pipeClient(t, nil, nil)
			connectPipe(t, c, g.Gateway, conn)
			tr := c.Trading()
			req := pipeOrder("41")
			req.Quantity, req.ClOrdLinkID = 10, 41
			o, err := tr.CreateOrder(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			updates := tr.WatchOpenOrders(t.Context())
			initial, ok := g.Working(o.OrderID)
			if !ok || !g.PublishPartialFill(initial, 4) || g.PublishFill(initial) {
				t.Fatal("partial fill or stale snapshot")
			}
			if got := nextUpdate(t, updates); got.CumQty != 4 || got.LeavesQty != 6 {
				t.Fatal(got)
			}
			var total int64 = 10
			if test == "successor" {
				total = 8
				if !g.RequireOrderPermit(42, 2, time.Now().Add(time.Second)) {
					t.Fatal("permit")
				}
				o, err = tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{ClientOrderID: "42", ClOrdLinkID: 42, OrderID: o.OrderID,
					NewPrice: decimal.NewFromInt(2), NewQuantity: total, ReplaceMode: types.TWIMEReplaceSetTotal})
				if err != nil {
					t.Fatal(err)
				}
				nextUpdate(t, updates)
				nextUpdate(t, updates)
			}
			current, ok := g.Working(o.OrderID)
			if !ok || current.Remaining != total-4 || !g.PublishFill(current) || g.PublishFill(current) {
				t.Fatal("cannot finish chain exactly once", current)
			}
			if got := nextUpdate(t, updates); got.OrderID != o.OrderID || got.Status != types.OrdStatusFilled ||
				got.CumQty != total || got.LeavesQty != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != total {
				t.Fatal(got)
			}
			req.ClientOrderID, req.ClOrdLinkID = "43", 43
			other, err := tr.CreateOrder(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			fresh, ok := g.Working(other.OrderID)
			if !ok || g.PublishFill(fresh) || g.PublishPartialFill(fresh, 1) {
				t.Fatal("new cycle treated as a continuation")
			}
		})
	}
}

func TestAccountGatewayLostAckAndScopedCancel(t *testing.T) {
	g := twimetest.NewAccountGateway(t, twAccount, twSecurityID)
	c := newTWIMEClient(t, g.Gateway, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := types.CreateOrderRequest{ClientOrderID: "101", ClOrdLinkID: 101, Symbol: twSymbol, Price: decimal.New(14372, -4), Side: types.SideBuy, Quantity: 2, TimeInForce: types.TimeInForceDay}
	prior, err := c.Trading().CreateOrder(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	g.LoseNextCreateAck()
	req.ClientOrderID, req.ClOrdLinkID = "102", 102
	if _, err := c.Trading().CreateOrder(ctx, req); err == nil {
		t.Fatal("unexpected ACK")
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	read := func() plaza.Snapshot {
		t.Helper()
		var buf bytes.Buffer
		if err := g.WriteCapture(&buf); err != nil {
			t.Fatal(err)
		}
		s, err := plaza.Replay(&buf, twAccount)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := read()
	if !s.Complete() || len(s.Orders) != 2 || len(s.OrderLog) != 2 || s.OrderLog[1].ExtID != 102 {
		t.Fatal(s)
	}
	target := s.OrderLog[1].Order
	if target == prior.OrderID {
		t.Fatal("duplicate exchange ID")
	}
	c2 := newTWIMEClient(t, g.Gateway, nil)
	cancelReq := types.CancelOrderRequest{ClientOrderID: "103", OrderID: target, Symbol: twSymbol, Side: types.SideBuy}
	o, err := c2.Trading().CancelOrder(ctx, cancelReq)
	if err != nil || o.Status != types.OrdStatusCanceled || o.OrderID != target || o.Quantity != 2 {
		t.Fatal(o, err)
	}
	cancelReq.ClientOrderID = "104"
	if _, err := c2.Trading().CancelOrder(ctx, cancelReq); err == nil {
		t.Fatal("removed order was still cancellable")
	}
	s = read()
	if len(s.Orders) != 1 || s.Orders[0].Order != prior.OrderID || len(s.OrderLog) != 3 || s.OrderLog[2].Action != 0 || s.OrderLog[2].Order != target || len(s.Deals) != 0 || len(s.Positions) != 1 || s.Positions[0].Quantity != 0 {
		t.Fatal(s)
	}
}

func TestTWIMERejectsMarketWindowChangedAfterPermit(t *testing.T) {
	g := twimetest.NewAccountGateway(t, twAccount, twSecurityID)
	client := newTWIMEClient(t, g.Gateway, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dir := t.TempDir()
	path := filepath.Join(dir, "simba.frames")
	if err := os.WriteFile(path, []byte("first"), 0600); err != nil {
		t.Fatal(err)
	}
	first, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	current := func() bool {
		calls.Add(1)
		now, err := os.Lstat(path)
		return err == nil && os.SameFile(first, now)
	}
	if !g.RequireOrderPermitWithMarket(101, 0, time.Now().Add(time.Minute), current) {
		t.Fatal("permit registration failed")
	}
	next := filepath.Join(dir, "next.frames")
	if err := os.WriteFile(next, []byte("other"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, path); err != nil {
		t.Fatal(err)
	}
	req := types.CreateOrderRequest{ClientOrderID: "101", ClOrdLinkID: 101, Symbol: twSymbol, Price: decimal.New(14372, -4), Side: types.SideBuy, Quantity: 2, TimeInForce: types.TimeInForceDay}
	_, err = client.Trading().CreateOrder(ctx, req)
	var rejected *moex.Error
	if !errors.As(err, &rejected) || rejected.Transport != moex.TransportTWIME || rejected.Kind != moex.ErrorKindExchange ||
		rejected.Code != strconv.Itoa(int(twimetest.AdmissionReject)) || calls.Load() != 1 {
		t.Fatalf("market calls=%d, error=%v", calls.Load(), err)
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	var capture bytes.Buffer
	if err := g.WriteCapture(&capture); err != nil {
		t.Fatal(err)
	}
	s, err := plaza.Replay(&capture, twAccount)
	if err != nil || !s.Complete() || len(s.Orders) != 0 || len(s.OrderLog) != 0 {
		t.Fatalf("order rows after rejection: %v, %v", s.OrderLog, err)
	}
}

func TestAccountGatewayReplace(t *testing.T) {
	for _, tc := range []string{"normal", "stale", "filled", "lost"} {
		t.Run(tc, func(t *testing.T) {
			g := twimetest.NewAccountGateway(t, twAccount, twSecurityID)
			c := newTWIMEClient(t, g.Gateway, nil)
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			tr := c.Trading()
			a, err := tr.CreateOrder(ctx, types.CreateOrderRequest{ClientOrderID: "111", ClOrdLinkID: 111, Symbol: twSymbol, Side: types.SideBuy, Price: decimal.NewFromInt(100), Quantity: 1, TimeInForce: types.TimeInForceDay})
			if err != nil {
				t.Fatal(err)
			}
			w, ok := g.Working(a.OrderID)
			if !ok || !g.RequireOrderPermitWithMarket(112, 1, time.Now().Add(time.Second), func() bool { return tc != "stale" }) {
				t.Fatal("допуск")
			}
			if tc == "filled" && !g.FillRemaining(w) {
				t.Fatal("исполнение")
			}
			if tc == "lost" {
				g.LoseNextReplaceAck()
			}
			b, err := tr.ModifyOrder(ctx, types.ModifyOrderRequest{ClientOrderID: "112", ClOrdLinkID: 112, OrderID: a.OrderID, NewPrice: decimal.NewFromInt(99)})
			if (err == nil) != (tc == "normal") || ctx.Err() != nil {
				t.Fatal(b, err)
			}
			var buf bytes.Buffer
			if err := g.WriteCapture(&buf); err != nil {
				t.Fatal(err)
			}
			s, err := plaza.Replay(&buf, twAccount)
			if err != nil || !s.Complete() {
				t.Fatal(err)
			}
			switch tc {
			case "stale":
				if len(s.Orders) != 1 || s.Orders[0].Order != a.OrderID || len(s.OrderLog) != 1 {
					t.Fatal(s)
				}
			case "filled":
				if len(s.Orders) != 0 || len(s.Deals) != 1 || s.Positions[0].Quantity != 1 {
					t.Fatal(s)
				}
			default:
				if len(s.Orders) != 1 || len(s.OrderLog) != 3 || s.OrderLog[1].Order != a.OrderID || s.OrderLog[1].Action != 0 || s.Orders[0].ExtID != 112 || s.Orders[0].Remaining != 1 || s.Orders[0].Price != "99" || len(s.Deals) != 0 {
					t.Fatal(s)
				}
				if _, ok := g.Working(a.OrderID); ok {
					t.Fatal("активна старая заявка")
				}
				target := s.Orders[0].Order
				if tc == "lost" {
					g.Expect(twime.TemplateNewOrderSingle, time.Second)
					g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
					tr = newTWIMEClient(t, g.Gateway, nil).Trading()
				} else if b.OrderID != target {
					t.Fatal(b)
				}
				if _, err := tr.CancelOrder(ctx, types.CancelOrderRequest{OrderID: target, Symbol: twSymbol, ClientOrderID: "113"}); err != nil {
					t.Fatal(err)
				}
				if _, ok := g.Working(target); ok {
					t.Fatal("остался преемник")
				}
			}
		})
	}
}
