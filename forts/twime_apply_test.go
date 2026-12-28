package forts

import (
	"errors"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shopspring/decimal"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func managedPipe(t *testing.T, apply TWIMEApply) (*Client, *twimetest.Gateway, *twimeLeg) {
	t.Helper()
	c := pipeClient(t, nil, nil)
	if err := c.SetTWIMEApply(apply); err != nil {
		t.Fatal(err)
	}
	g, conn := twimetest.NewPipe(t)
	return c, g, connectPipe(t, c, g, conn)
}

func confirmReply(a TWIMEApplication) (uint64, error) { return a.SeqNo, nil }

func TestTWIMEAutoExecutionReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, g, _ := managedPipe(t, nil)
		updates := c.Trading().WatchOpenOrders(t.Context())
		g.Push(twime.EmptyBook{TradingSessionID: 12})
		fill := managedExecution(77)
		fill.SecurityID++
		fill.ClOrdID = 41
		g.Push(fill)
		g.Record(twime.EmptyBook{TradingSessionID: 13})
		for _, stage := range []string{"live", "replay"} {
			synctest.Wait()
			state := c.TWIMEState()
			if !errors.Is(state.Err, ErrTWIMEApply) || state.Connected || state.Decoded != 2 ||
				state.Applied != 1 || state.Next != 2 || !c.TWIMEFillConflict() ||
				len(updates) != 0 || len(c.twimeFills) != 0 || len(c.positions.positions) != 0 {
				t.Errorf("%s refused execution: Applied=%d Next=%d Decoded=%d Err=%v", stage, state.Applied, state.Next, state.Decoded, state.Err)
			}
			g.Drop()
			synctest.Wait()
			if stage == "replay" {
				c.SetSecurityID("OTHER", fill.SecurityID)
			}
			next, conn := g.RecoveryPipe(t)
			connectPipe(t, c, next, conn)
			g = next
		}
		synctest.Wait()
		state := c.TWIMEState()
		pos := c.Account().GetSymbolPosition("OTHER")
		if state.Err != nil || !state.Connected || state.Recovering || state.Applied != 3 || state.Next != 4 ||
			pos == nil || pos.Quantity != 1 || len(updates) != 1 || (<-updates).OrderID != fill.OrderID {
			t.Fatalf("recovered execution: Applied=%d position=%v Err=%v", state.Applied, pos, state.Err)
		}
		if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder("42")); err == nil || !c.TWIMEFillConflict() {
			t.Fatal("replay cleared the reconciliation requirement", err)
		}
	})
}

func BenchmarkTWIMEAutoDuplicate(b *testing.B) {
	c := pipeClient(b, nil, nil)
	l := &twimeLeg{c: c, sess: &twime.Session{}}
	c.twimeLeg = l
	a := twime.Application{SeqNo: 1, TemplateID: twime.TemplateExecutionSingleReport, Execution: managedExecution(77)}
	if err := l.handleApplication(a); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a.SeqNo++
		if err := l.handleApplication(a); err != nil {
			b.Fatal(err)
		}
	}
}

func TestManagedTWIMEReplaceReplay(t *testing.T) {
	for _, mode := range []string{"refused", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ack := twime.OrderReplaceResponse{ClOrdID: 42, PrevOrderID: 410, OrderID: 411,
					OrderQty: 2, Price: 200000, ClOrdLinkID: 21, TradingSessionID: 6543}
				c, g, _ := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
					if a.TemplateID == twime.TemplateOrderReplaceResponse && !a.Retransmitted {
						return 0, errors.New("owner refused replacement")
					}
					return a.SeqNo, nil
				})
				if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder("41")); err != nil {
					t.Fatal(err)
				}
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderReplaceRequest {
						return false
					}
					if mode == "disconnect" {
						g.Drop()
					} else {
						g.Push(ack)
					}
					return true
				})
				_, err := c.Trading().ModifyOrder(t.Context(), types.ModifyOrderRequest{ClientOrderID: "42",
					OrderID: 410, NewQuantity: 2, NewPrice: decimal.NewFromInt(2), ClOrdLinkID: 21})
				synctest.Wait()
				if err == nil || c.TWIMEState().Applied != 1 || len(c.twimeIntents) != 1 || !slices.Equal(c.TWIMEUncertainIDs(), []uint64{42}) {
					t.Fatal(err, c.TWIMEState(), c.TWIMEUncertainIDs())
				}
				next, conn := twimetest.NewPipe(t)
				next.SetNextSeq(2)
				next.Record(ack)
				next.Record(ack)
				connectPipe(t, c, next, conn)
				synctest.Wait()
				state := c.TWIMEState()
				if state.Applied != 3 || state.Recovering || state.Err != nil || c.TWIMEFillConflict() || len(c.twimeIntents) != 0 ||
					!slices.Equal(c.TWIMEUncertainIDs(), []uint64{42}) {
					t.Fatal("replacement replay", state, c.TWIMEUncertainIDs())
				}
				orders := c.Trading().GetOpenOrders(twSymbol)
				if len(orders) != 1 || orders[0].OrderID != 411 || orders[0].LeavesQty != 2 || orders[0].Side != types.SideBuy {
					t.Fatal(orders)
				}
			})
		})
	}
}

func TestManagedTWIMERetireDuringCommit(t *testing.T) {
	c, g, l := managedPipe(t, confirmReply)
	// Block EmptyBook inside the SDK after the owner has acknowledged.
	c.openOrdersMu.RLock()
	g.Push(twime.EmptyBook{TradingSessionID: 6543})
	deadline := time.Now().Add(2 * time.Second)
	for c.openOrdersMu.TryRLock() {
		c.openOrdersMu.RUnlock()
		if time.Now().After(deadline) {
			c.openOrdersMu.RUnlock()
			t.Fatal("no pending local commit")
		}
		runtime.Gosched()
	}
	_ = l.sess.Close()
	select {
	case <-l.retired:
		t.Error("session retired during local commit")
	case <-time.After(50 * time.Millisecond):
	}
	c.openOrdersMu.RUnlock()
	select {
	case <-l.retired:
	case <-time.After(time.Second):
		t.Fatal("retirement stuck after commit")
	}
	next, conn := twimetest.NewPipe(t)
	next.Record(twime.EmptyBook{TradingSessionID: 6543})
	connectPipe(t, c, next, conn)
	if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder("51")); err != nil || len(c.Trading().GetOpenOrders(twSymbol)) != 1 {
		t.Fatal("new order after replay", err)
	}
}

func TestManagedTWIMEFirstExecution(t *testing.T) {
	for _, mode := range []string{"side", "instrument", "buy", "sell"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				c, g, _ := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
					calls++
					return a.SeqNo, nil
				})
				c.SetSecurityID("OTHER", twSecurityID+1)
				req := pipeOrder("41")
				r := managedExecution(8)
				r.ClOrdID, r.OrderQty = 41, 0
				if mode == "sell" || mode == "side" {
					r.Side = twime.SideSell
				}
				if mode == "sell" {
					req.Side = types.SideSell
				}
				if mode == "instrument" {
					r.SecurityID++
				}
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateNewOrderSingle {
						return false
					}
					g.Push(r)
					return true
				})
				order, err := c.Trading().CreateOrder(t.Context(), req)
				synctest.Wait()
				state := c.TWIMEState()
				if mode == "buy" || mode == "sell" {
					if err != nil || order.Side != req.Side || state.Applied != 1 || calls != 1 {
						t.Fatal(order, err, state)
					}
					return
				}
				if err == nil || order != nil || calls != 0 || state.Applied != 0 || !errors.Is(state.Err, ErrTWIMEApply) ||
					len(c.twimeFills) != 0 || len(c.openOrders) != 0 || len(c.positions.positions) != 0 {
					t.Fatal("mismatched execution accepted", order, err, state, calls)
				}
				next, conn := twimetest.NewPipe(t)
				next.Record(r)
				connectPipe(t, c, next, conn)
				synctest.Wait()
				state = c.TWIMEState()
				if calls != 0 || state.Applied != 0 || !errors.Is(state.Err, ErrTWIMEApply) || len(c.positions.positions) != 0 {
					t.Fatal("lost order terms on replay", state, calls)
				}
			})
		})
	}
}

func TestManagedTWIMEAckQuantity(t *testing.T) {
	for _, mode := range []string{"new-null", "cancel-null", "new-zero", "cancel-zero"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				c, g, _ := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
					calls++
					return a.SeqNo, nil
				})
				updates := c.Trading().WatchOpenOrders(t.Context())
				var qty uint32
				if mode == "new-null" || mode == "cancel-null" {
					qty = twime.NullUint32
				}
				if mode == "new-null" || mode == "new-zero" {
					g.Push(twime.NewOrderSingleResponse{ClOrdID: 1, OrderID: 11, OrderQty: qty, SecurityID: twSecurityID, Side: twime.SideBuy})
				} else {
					g.Push(twime.OrderCancelResponse{ClOrdID: twime.NullUint64, OrderID: 11, OrderQty: qty})
				}
				synctest.Wait()
				state := c.TWIMEState()
				if qty == 0 {
					if calls != 1 || state.Applied != 1 || len(updates) != 1 || (<-updates).Quantity != 0 {
						t.Fatal("zero quantity", state, calls)
					}
				} else if calls != 0 || state.Applied != 0 || state.Decoded != 1 || !errors.Is(state.Err, ErrTWIMEApply) || len(updates)+len(c.openOrders) != 0 {
					t.Fatal("null quantity", state, calls)
				}
			})
		})
	}
}

func TestManagedTWIMEMultilegIdentity(t *testing.T) {
	for _, mode := range []string{"leg-price", "template"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var duplicates []bool
				c, g, _ := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
					duplicates = append(duplicates, a.Duplicate)
					return a.SeqNo, nil
				})
				r := managedExecution(77)
				m := twime.ExecutionMultilegReport{ClOrdID: r.ClOrdID, OrderID: r.OrderID, TrdMatchID: r.TrdMatchID,
					TradingSessionID: r.TradingSessionID, SecurityID: r.SecurityID, Side: r.Side, LastPx: r.LastPx, LastQty: r.LastQty, OrderQty: r.OrderQty}
				if mode == "leg-price" {
					m.LegPrice = 120000
				}
				g.Push(m)
				g.Push(m)
				if mode == "leg-price" {
					m.LegPrice++
					g.Push(m)
				} else {
					g.Push(r)
				}
				synctest.Wait()
				if !slices.Equal(duplicates, []bool{false, true}) || !c.TWIMEFillConflict() || c.TWIMEState().Applied != 2 || c.Account().GetSymbolPosition(twSymbol).Quantity != 1 {
					t.Fatal(duplicates, c.TWIMEState())
				}
			})
		})
	}
}

func TestManagedTWIMEBindingDuringApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var owner *Client
		c, g, _ := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
			if a.SeqNo == 2 {
				owner.SetSecurityID("OTHER", twSecurityID)
			}
			return a.SeqNo, nil
		})
		owner = c
		g.Push(managedExecution(77))
		g.Push(managedExecution(78))
		synctest.Wait()
		if c.TWIMEState().Applied != 2 || c.Account().GetSymbolPosition(twSymbol).Quantity != 2 ||
			c.Account().GetSymbolPosition("OTHER").Quantity != 0 || c.openOrders[111].Symbol != twSymbol {
			t.Fatal(c.TWIMEState(), c.Account().GetSymbolPosition(twSymbol), c.Account().GetSymbolPosition("OTHER"))
		}
	})
}

func BenchmarkManagedTWIMEDuplicate(b *testing.B) {
	c := pipeClient(b, nil, nil)
	c.twimeApply = confirmReply
	l := &twimeLeg{c: c, sess: &twime.Session{}}
	c.twimeLeg = l
	a := twime.Application{SeqNo: 1, TemplateID: twime.TemplateExecutionSingleReport, Execution: managedExecution(77)}
	if err := l.applyFrame(a); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a.SeqNo++
		if err := l.applyFrame(a); err != nil {
			b.Fatal(err)
		}
	}
}
