package forts

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestTWIMECanonicalTarget(t *testing.T) {
	g, conn := twimetest.NewPipe(t)
	c := pipeClient(t, nil, nil)
	connectPipe(t, c, g, conn)
	tr := c.Trading()
	a, err := tr.CreateOrder(t.Context(), pipeOrder("041"))
	if err != nil || a.ClientOrderID != "41" {
		t.Fatal(a, err)
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	b, err := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{
		ClientOrderID: "0042", OrigClientOrderID: "00041", NewPrice: decimal.NewFromInt(2),
	})
	if err != nil || b.ClientOrderID != "42" || b.LeavesQty != 1 || b.SecurityID != a.SecurityID {
		t.Fatal(b, err)
	}
	g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
	if _, err := tr.CancelOrder(t.Context(), types.CancelOrderRequest{OrigClientOrderID: "041", OrderID: b.OrderID}); !moex.IsInvalidRequest(err) {
		t.Fatal("inconsistent target", err)
	}
	if _, err := tr.CreateOrder(t.Context(), pipeOrder("42")); !errors.Is(err, ErrTWIMERequestReserved) {
		t.Fatal("reused replacement ID", err)
	}
	o, err := tr.CancelOrder(t.Context(), types.CancelOrderRequest{OrigClientOrderID: "042", ClientOrderID: "043"})
	if err != nil || o.OrderID != b.OrderID || o.TWIMECancelID != 43 {
		t.Fatal(o, err)
	}
}

func TestTWIMEBoundCancel(t *testing.T) {
	for _, sid := range []int32{0, twSecurityID + 1} {
		g, conn := twimetest.NewPipe(t)
		c := pipeClient(t, nil, nil)
		connectPipe(t, c, g, conn)
		tr := c.Trading()
		req := pipeOrder("41")
		req.Account, req.ClOrdLinkID = "TEST123", 19
		o, err := tr.CreateOrder(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		g.Expect(twime.TemplateNewOrderSingle, time.Second)
		if sid == 0 {
			c.simbaMu.Lock()
			delete(c.symbolToSecurityID, twSymbol)
			delete(c.securityIDToSymbol, twSecurityID)
			c.simbaMu.Unlock()
		} else {
			c.SetSecurityID(twSymbol, sid)
		}
		if _, err := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{OrderID: o.OrderID, NewPrice: req.Price}); !moex.IsInvalidRequest(err) {
			t.Fatal("replacement after directory change", err)
		}
		cancel, err := tr.CancelOrder(t.Context(), types.CancelOrderRequest{OrderID: o.OrderID})
		if err != nil {
			t.Fatal(err)
		}
		f := g.Expect(twime.TemplateOrderCancelRequest, time.Second)
		if binary.LittleEndian.Uint32(f.Body[16:]) != twSecurityID || string(f.Body[21:28]) != req.Account ||
			cancel.SecurityID != twSecurityID || cancel.ClOrdLinkID != req.ClOrdLinkID || cancel.Symbol != twSymbol || cancel.Side != req.Side {
			t.Fatal("changed cancel identity", sid, cancel)
		}
	}
}

func TestTWIMECanonicalRaceTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, conn := twimetest.NewPipe(t)
		c := pipeClient(t, nil, nil)
		connectPipe(t, c, g, conn)
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool { return f.Template() == twime.TemplateNewOrderSingle })
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		results := make(chan error, 2)
		for _, id := range []string{"041", "41"} {
			go func() {
				_, err := c.Trading().CreateOrder(ctx, pipeOrder(id))
				results <- err
			}()
		}
		if !errors.Is(<-results, ErrTWIMERequestReserved) || !errors.Is(<-results, context.DeadlineExceeded) {
			t.Fatal("expected one reservation and one timeout")
		}
		if twimetest.ClOrdID(g.Expect(twime.TemplateNewOrderSingle, time.Second)) != 41 {
			t.Fatal("wrong wire ID")
		}
		updates := c.Trading().WatchOpenOrders(t.Context())
		ack := bindingAck()
		ack.ClOrdLinkID = 0
		g.Push(ack)
		if got := nextUpdate(t, updates); got.ClientOrderID != "41" || got.Account != twAccount {
			t.Fatal("late ACK lost request terms", got)
		}
		for _, id := range []string{"41", "0041"} {
			if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder(id)); !errors.Is(err, ErrTWIMERequestReserved) {
				t.Fatal(err)
			}
		}
		if !slices.Equal(c.TWIMEUncertainIDs(), []uint64{41}) || len(g.Inbound()) != 0 {
			t.Fatal("duplicate sent or lost reservation")
		}
	})
}

func TestTWIMEExactInput(t *testing.T) {
	g, conn := twimetest.NewPipe(t)
	c := pipeClient(t, nil, nil)
	l := connectPipe(t, c, g, conn)
	tr := c.Trading()
	for _, tc := range []struct {
		id, price string
		quantity  int64
	}{
		{"41", "1.000001", 1}, {"41", "0", 1}, {"41", "100000000000", 1},
		{"41", "92233720368547.75807", 1}, {"41", "184467440737095.51617", 1},
		{"41", "1", -1}, {"41", "1", math.MaxUint32}, {"41", "1", math.MaxInt64},
		{"0", "1", 1}, {"000", "1", 1}, {"18446744073709551615", "1", 1}, {"18446744073709551616", "1", 1},
	} {
		req := pipeOrder(tc.id)
		req.Price, req.Quantity = decimal.RequireFromString(tc.price), tc.quantity
		if _, err := tr.CreateOrder(t.Context(), req); !moex.IsInvalidRequest(err) {
			t.Errorf("create %v: %v", tc, err)
		}
		if _, err := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{
			ClientOrderID: tc.id, Symbol: req.Symbol, OrderID: 1, NewPrice: req.Price, NewQuantity: req.Quantity,
		}); !moex.IsInvalidRequest(err) {
			t.Errorf("replace %v: %v", tc, err)
		}
	}
	req := pipeOrder("41")
	req.Quantity = 0
	if _, err := tr.CreateOrder(t.Context(), req); !moex.IsInvalidRequest(err) {
		t.Fatal("zero create", err)
	}
	req.Quantity = 1
	req.ClOrdLinkID = twime.NullInt32
	if _, err := tr.CreateOrder(t.Context(), req); !moex.IsInvalidRequest(err) {
		t.Fatal("reserved link", err)
	}
	if _, err := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{Symbol: twSymbol, OrderID: 1, NewPrice: req.Price, ClOrdLinkID: twime.NullInt32}); !moex.IsInvalidRequest(err) {
		t.Fatal("reserved replacement link", err)
	}
	checkNoWaiters(t, l)
	if len(g.Inbound()) != 0 || len(c.twimeRequests) != 0 {
		t.Fatal("invalid order reserved or reached wire")
	}
	req.ClOrdLinkID = 0
	req.Price = decimal.RequireFromString("99999999999.99999")
	req.Quantity = int64(twime.NullUint32) - 1
	got, err := tr.CreateOrder(t.Context(), req)
	if err != nil || got.Quantity != req.Quantity || !got.Price.Equal(req.Price) {
		t.Fatal("maximum valid terms", got, err)
	}
	f := g.Expect(twime.TemplateNewOrderSingle, time.Second)
	if binary.LittleEndian.Uint32(f.Body[32:]) != twime.NullUint32-1 || binary.LittleEndian.Uint64(f.Body[16:]) != 9999999999999999 {
		t.Fatal("maximum valid terms changed on wire")
	}
}

func bindingAck() twime.NewOrderSingleResponse {
	return twime.NewOrderSingleResponse{ClOrdID: 41, OrderID: 410, SecurityID: twSecurityID,
		TradingSessionID: 6543, ClOrdLinkID: 17, Price: 100000, OrderQty: 1, Side: twime.SideBuy}
}

func bindingFill() twime.ExecutionSingleReport {
	return twime.ExecutionSingleReport{ClOrdID: 41, OrderID: 410, SecurityID: twSecurityID,
		TradingSessionID: 6543, ClOrdLinkID: 17, TrdMatchID: 27, LastPx: 99000, LastQty: 1, OrderQty: 1, Side: twime.SideBuy}
}

func TestTWIMEEarlyExecutionLateAck(t *testing.T) {
	for _, mode := range []string{"auto", "managed", "canceled", "wrong-order", "wrong-session"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, conn := twimetest.NewPipe(t)
				c := pipeClient(t, nil, nil)
				if mode == "managed" {
					if err := c.SetTWIMEApply(confirmReply); err != nil {
						t.Fatal(err)
					}
				}
				connectPipe(t, c, g, conn)
				tr := c.Trading()
				updates := tr.WatchOpenOrders(t.Context())
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateNewOrderSingle {
						return false
					}
					g.Push(bindingFill())
					return true
				})
				req := pipeOrder("041")
				req.ClOrdLinkID, req.Quantity, req.Account = 17, 2, "TEST001"
				o, err := tr.CreateOrder(t.Context(), req)
				if err != nil || o.CumQty != 1 || o.ClientOrderID != "41" || o.Account != req.Account || o.Quantity != 2 {
					t.Fatal(o, err)
				}
				g.Expect(twime.TemplateNewOrderSingle, time.Second)
				nextUpdate(t, updates)
				req.ClientOrderID = "41"
				if _, err := tr.CreateOrder(t.Context(), req); !errors.Is(err, ErrTWIMERequestReserved) {
					t.Fatal("late ACK could resolve a second waiter", err)
				}
				c.SetSecurityID("OTHER", twSecurityID)
				ack := bindingAck()
				if mode == "canceled" {
					canceled, err := tr.CancelOrder(t.Context(), types.CancelOrderRequest{ClientOrderID: "42", OrigClientOrderID: "041"})
					if err != nil || canceled.TWIMECancelID != 42 {
						t.Fatal("cancel before ACK", canceled, err)
					}
					nextUpdate(t, updates)
					g.Push(ack)
					got := nextUpdate(t, updates)
					if got.Status != types.OrdStatusCanceled || got.TWIMECancelID != 42 || got.TWIMECancelQty != 1 || got.CumQty != 1 || len(tr.GetOpenOrders("")) != 0 {
						t.Fatal("ACK erased cancel", got)
					}
					return
				}
				if mode == "wrong-order" {
					ack.OrderID++
				}
				if mode == "wrong-session" {
					ack.TradingSessionID++
				}
				g.Push(ack)
				synctest.Wait()
				bad := mode == "wrong-order" || mode == "wrong-session"
				if c.TWIMEFillConflict() != bad || len(g.Inbound()) != 0 || len(c.TWIMEUncertainIDs()) != 0 ||
					(bad && len(updates) != 0) || (!bad && len(updates) != 1) {
					t.Fatal("incorrect ACK handling", c.TWIMEState(), len(updates))
				}
				orders := tr.GetOpenOrders("")
				if len(orders) != 1 || orders[0].Symbol != twSymbol || orders[0].OrderID != o.OrderID ||
					orders[0].Account != req.Account || orders[0].CumQty != 1 || orders[0].LeavesQty != 1 ||
					!orders[0].Price.Equal(req.Price) || !orders[0].AvgPx.Equal(decimal.New(99, -2)) ||
					c.Account().GetSymbolPosition(twSymbol).Quantity != 1 {
					t.Fatal("late ACK changed binding or double-counted fill", orders)
				}
			})
		})
	}
}

func TestTWIMERejectForeignResponse(t *testing.T) {
	for _, mode := range []string{"auto", "managed"} {
		for _, field := range []string{"security", "side", "price", "link", "quantity", "session", "order", "fill", "kind", "collision"} {
			t.Run(mode+"/"+field, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					g, conn := twimetest.NewPipe(t)
					c := pipeClient(t, nil, nil)
					var calls int
					if mode == "managed" {
						if err := c.SetTWIMEApply(func(a TWIMEApplication) (uint64, error) {
							calls++
							return a.SeqNo, nil
						}); err != nil {
							t.Fatal(err)
						}
					}
					connectPipe(t, c, g, conn)
					tr := c.Trading()
					base, err := tr.CreateOrder(t.Context(), pipeOrder("40"))
					if err != nil {
						t.Fatal(err)
					}
					updates := tr.WatchOpenOrders(t.Context())
					ack := bindingAck()
					switch field {
					case "security":
						ack.SecurityID++
					case "side":
						ack.Side = twime.SideSell
					case "price":
						ack.Price++
					case "link":
						ack.ClOrdLinkID++
					case "quantity":
						ack.OrderQty = 3
					case "session":
						ack.TradingSessionID = twime.NullInt32
					case "order":
						ack.OrderID = twime.NullInt64
					case "collision":
						ack.OrderID = base.OrderID
					}
					g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
						if f.Template() != twime.TemplateNewOrderSingle {
							return false
						}
						switch field {
						case "fill":
							fill := bindingFill()
							fill.ClOrdLinkID++
							g.Push(fill)
						case "kind":
							g.Push(twime.OrderMassCancelResponse{ClOrdID: 41})
						default:
							g.Push(ack)
						}
						return true
					})
					req := pipeOrder("41")
					req.Quantity, req.ClOrdLinkID = 2, 17
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					o, err := tr.CreateOrder(ctx, req)
					synctest.Wait()
					orders := tr.GetOpenOrders("")
					if o != nil || err == nil || ctx.Err() != nil || len(updates) != 0 || len(c.twimeFills) != 0 ||
						len(orders) != 1 || orders[0].ClientOrderID != "40" || !slices.Equal(c.TWIMEUncertainIDs(), []uint64{41}) {
						t.Fatal("foreign response changed state", o, err, orders)
					}
					if mode == "managed" {
						if calls != 1 || c.TWIMEState().Applied != 1 || !errors.Is(c.TWIMEState().Err, ErrTWIMEApply) {
							t.Fatal("owner saw invalid response", calls, c.TWIMEState())
						}
					} else if !moex.IsProtocol(err) || !c.TWIMEFillConflict() {
						t.Fatal("missing reconciliation signal", err)
					}
				})
			})
		}
	}
}

func TestTWIMEInvalidIDs(t *testing.T) {
	g, conn := twimetest.NewPipe(t)
	c := pipeClient(t, nil, nil)
	l := connectPipe(t, c, g, conn)
	tr := c.Trading()
	for _, id := range []string{"0", "000", "-1", " 41", "GM1", "18446744073709551615", "18446744073709551616"} {
		if _, err := tr.CancelOrder(t.Context(), types.CancelOrderRequest{OrigClientOrderID: id, OrderID: 1, Symbol: twSymbol}); !moex.IsInvalidRequest(err) {
			t.Fatal("invalid original ID", id, err)
		}
		if _, err := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{OrigClientOrderID: id, OrderID: 1, Symbol: twSymbol, NewPrice: decimal.NewFromInt(1)}); !moex.IsInvalidRequest(err) {
			t.Fatal("invalid original ID", id, err)
		}
	}
	for _, id := range []int32{0, -1, twime.NullInt32} {
		c.SetSecurityID(twSymbol, id)
		if _, err := tr.CreateOrder(t.Context(), pipeOrder("41")); !moex.IsInvalidRequest(err) {
			t.Fatal("invalid security", id, err)
		}
		if _, err := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{OrderID: 1, Symbol: twSymbol, NewPrice: decimal.NewFromInt(1)}); !moex.IsInvalidRequest(err) {
			t.Fatal("invalid security", id, err)
		}
	}
	c.SetSecurityID(twSymbol, twSecurityID)
	for _, id := range []int64{-1, 0, twime.NullInt64} {
		if _, err := tr.CancelOrder(t.Context(), types.CancelOrderRequest{OrderID: id, Symbol: twSymbol}); !moex.IsInvalidRequest(err) {
			t.Fatal("invalid order", id, err)
		}
	}
	if len(g.Inbound()) != 0 {
		t.Fatal("invalid ID reached wire")
	}
	c.twimeClOrdID.Store(twime.NullUint64 - 2)
	if id, err := l.nextClOrdID(""); err != nil || id != twime.NullUint64-1 {
		t.Fatal("last valid generated ID", id, err)
	}
	for range 3 {
		if _, err := l.nextClOrdID(""); !moex.IsInvalidRequest(err) {
			t.Fatal("generated ID wrapped", err)
		}
	}
	checkNoWaiters(t, l)
}

func TestTWIMERecoveryBeforeWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		c, g, leg := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
			if a.SeqNo == 1 {
				<-release
			}
			return a.SeqNo, nil
		})
		g.Record(managedExecution(77))
		g.Record(bindingAck())
		g.Push(twime.Sequence{NextSeqNo: 3})
		g.Expect(twime.TemplateRetransmitRequest, time.Second)
		synctest.Wait()
		req := pipeOrder("041")
		req.ClOrdLinkID = 17
		done := make(chan error, 1)
		go func() {
			_, err := c.Trading().CreateOrder(t.Context(), req)
			done <- err
		}()
		synctest.Wait()
		if !c.TWIMEState().Recovering || len(leg.orderCorrelator.pending) != 1 {
			t.Fatal("expected waiter during replay")
		}
		close(release)
		synctest.Wait()
		if err := <-done; !errors.Is(err, ErrTWIMERequestReserved) || len(g.Inbound()) != 0 || c.TWIMEState().Applied != 2 {
			t.Fatal("replay answered a pending send", err, c.TWIMEState())
		}
		checkNoWaiters(t, leg)
	})
}

func TestTWIMEReplayUnownedAfterRefusal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, g, _ := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
			if !a.Retransmitted {
				return 0, errors.New("owner refused")
			}
			return a.SeqNo, nil
		})
		g.Push(bindingAck())
		synctest.Wait()
		if !errors.Is(c.TWIMEState().Err, ErrTWIMEApply) || len(c.Trading().GetOpenOrders("")) != 0 {
			t.Fatal("unconfirmed response applied")
		}
		next, conn := twimetest.NewPipe(t)
		next.Record(bindingAck())
		l := connectPipe(t, c, next, conn)
		synctest.Wait()
		if c.TWIMEState().Applied != 1 || len(c.Trading().GetOpenOrders("")) != 1 {
			t.Fatal("cannot replay an unowned order", c.TWIMEState())
		}
		checkNoWaiters(t, l)
	})
}

func TestTWIMEFillAfterAckBinding(t *testing.T) {
	for _, wrong := range []string{"client", "order", "excess"} {
		t.Run(wrong, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, conn := twimetest.NewPipe(t)
				c := pipeClient(t, nil, nil)
				connectPipe(t, c, g, conn)
				req := pipeOrder("41")
				req.ClOrdLinkID = 17
				if _, err := c.Trading().CreateOrder(t.Context(), req); err != nil {
					t.Fatal(err)
				}
				updates := c.Trading().WatchOpenOrders(t.Context())
				r := bindingFill()
				r.OrderQty = 0
				var applied int64
				switch wrong {
				case "client":
					r.ClOrdID++
				case "order":
					r.OrderID++
				case "excess":
					g.Push(r)
					nextUpdate(t, updates)
					r.TrdMatchID++
					applied = 1
				}
				g.Push(r)
				synctest.Wait()
				if !c.TWIMEFillConflict() || len(updates) != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != applied || len(c.openOrders) != 1 {
					t.Fatal("execution escaped its order")
				}
			})
		})
	}
}

func TestTWIMERejectWrongTarget(t *testing.T) {
	for _, mode := range []string{"auto", "managed"} {
		for _, operation := range []string{"cancel", "replace"} {
			t.Run(mode+"/"+operation, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c := pipeClient(t, nil, nil)
					calls := 0
					if mode == "managed" {
						if err := c.SetTWIMEApply(func(a TWIMEApplication) (uint64, error) {
							calls++
							return a.SeqNo, nil
						}); err != nil {
							t.Fatal(err)
						}
					}
					g, conn := twimetest.NewPipe(t)
					connectPipe(t, c, g, conn)
					tr := c.Trading()
					o, err := tr.CreateOrder(t.Context(), pipeOrder("41"))
					if err != nil {
						t.Fatal(err)
					}
					g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
						switch f.Template() {
						case twime.TemplateOrderCancelRequest:
							g.Push(twime.OrderCancelResponse{ClOrdID: 42, OrderID: o.OrderID + 1, OrderQty: 1, TradingSessionID: o.TradingSessionID})
						case twime.TemplateOrderReplaceRequest:
							g.Push(twime.OrderReplaceResponse{ClOrdID: 42, PrevOrderID: o.OrderID + 1, OrderID: 500, Price: 200000, OrderQty: 1, TradingSessionID: o.TradingSessionID})
						default:
							return false
						}
						return true
					})
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					if operation == "cancel" {
						_, err = tr.CancelOrder(ctx, types.CancelOrderRequest{ClientOrderID: "042", OrigClientOrderID: "041"})
					} else {
						_, err = tr.ModifyOrder(ctx, types.ModifyOrderRequest{ClientOrderID: "042", OrigClientOrderID: "041", NewPrice: decimal.NewFromInt(2)})
					}
					synctest.Wait()
					orders := tr.GetOpenOrders("")
					if err == nil || ctx.Err() != nil || len(orders) != 1 || orders[0].OrderID != o.OrderID || orders[0].LeavesQty != 1 || !slices.Equal(c.TWIMEUncertainIDs(), []uint64{42}) {
						t.Fatal("foreign target accepted", err, orders)
					}
					if mode == "managed" && (calls != 1 || c.TWIMEState().Applied != 1 || !errors.Is(c.TWIMEState().Err, ErrTWIMEApply)) {
						t.Fatal("invalid reply reached owner", calls, c.TWIMEState())
					}
					if mode == "auto" && (!moex.IsProtocol(err) || !c.TWIMEFillConflict()) {
						t.Fatal("missing reconciliation signal", err)
					}
				})
			})
		}
	}
}
