package forts

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestTWIMEMassCancelBinding(t *testing.T) {
	for _, by := range []string{"order", "request", "null"} {
		t.Run(by, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, g, _ := managedPipe(t, nil)
				bindMassFuture(t, c)
				tr := c.Trading()
				o, err := tr.CreateOrder(t.Context(), pipeOrder("41"))
				if err != nil {
					t.Fatal(err)
				}
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderMassCancelRequest {
						return false
					}
					id := twimetest.ClOrdID(f)
					client := id
					switch by {
					case "order":
						client = 41
					case "null":
						client = twime.NullUint64
					}
					g.Push(twime.OrderCancelResponse{ClOrdID: client, TradingSessionID: o.TradingSessionID, OrderID: o.OrderID, OrderQty: 1, Flags: twime.FlagMassCancel})
					g.Push(twime.OrderMassCancelResponse{ClOrdID: id, TotalAffectedOrders: 1})
					return true
				})
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				count, err := tr.CancelFutures(ctx, twAccount)
				synctest.Wait()
				if open := len(tr.GetOpenOrders("")); err != nil || count != 1 || open != 0 || c.TWIMEFillConflict() {
					t.Fatalf("count=%d open=%d conflict=%t err=%v", count, open, c.TWIMEFillConflict(), err)
				}
			})
		})
	}
}

func BenchmarkTWIMEValidateMassCancel(b *testing.B) {
	c := pipeClient(b, nil, nil)
	leg := twimeLeg{c: c}
	a := TWIMEApplication{}
	a.TemplateID = twime.TemplateOrderCancelResponse
	a.Cancel = twime.OrderCancelResponse{ClOrdID: twime.NullUint64, OrderID: 410,
		TradingSessionID: 12, OrderQty: 1, Flags: twime.FlagMassCancel}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := leg.validateApplication(&a, &twimeReply{}); err != nil {
			b.Fatal(err)
		}
	}
}

func TestTWIMEMassCancelReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var duplicates []bool
		c, g, _ := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
			if a.Retransmitted {
				duplicates = append(duplicates, a.Duplicate)
			}
			return a.SeqNo, nil
		})
		bindMassFuture(t, c)
		first := partialTWIMEOrder(t, c, g)
		second, err := c.Trading().CreateOrder(t.Context(), pipeOrder("42"))
		if err != nil {
			t.Fatal(err)
		}
		updates := c.Trading().WatchOpenOrders(t.Context())
		var summary twime.OrderMassCancelResponse
		g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() != twime.TemplateOrderMassCancelRequest {
				return false
			}
			id := twimetest.ClOrdID(f)
			r := twime.OrderCancelResponse{ClOrdID: id, TradingSessionID: first.TradingSessionID,
				OrderID: first.OrderID, OrderQty: 6, ClOrdLinkID: 17, Flags: twime.FlagMassCancel}
			summary = twime.OrderMassCancelResponse{ClOrdID: id, TotalAffectedOrders: 2}
			g.Push(r)
			g.Record(r)
			r.OrderID, r.OrderQty, r.ClOrdLinkID = second.OrderID, 1, 0
			g.Record(r)
			g.Record(summary)
			g.Record(summary)
			g.Drop()
			return true
		})
		_, err = c.Trading().CancelFutures(t.Context(), twAccount)
		synctest.Wait()
		if err == nil || len(updates) != 1 || c.twimeIntents[summary.ClOrdID].kind != twimeReqMassCancel ||
			!slices.Equal(c.TWIMEUncertainIDs(), []uint64{summary.ClOrdID}) {
			t.Fatal("7017 settled the request", err, c.TWIMEState())
		}
		next, conn := g.RecoveryPipe(t)
		connectPipe(t, c, next, conn)
		synctest.Wait()
		if !slices.Equal(duplicates, []bool{true, false, false, true}) || len(c.twimeIntents) != 0 ||
			len(updates) != 2 || len(c.Trading().GetOpenOrders("")) != 0 || c.TWIMEFillConflict() || c.TWIMEState().Err != nil {
			t.Fatal("invalid replay", duplicates, len(updates), c.TWIMEState())
		}
		for _, want := range []string{"41", "42"} {
			if got := <-updates; got.Status != types.OrdStatusCanceled || got.ClientOrderID != want ||
				got.TWIMECancelID != 0 || got.TWIMECancelQty != 0 {
				t.Fatal("mass cancellation reported as addressed cancel", got)
			}
		}
		summary.TotalAffectedOrders++
		next.Push(summary)
		synctest.Wait()
		if !errors.Is(c.TWIMEState().Err, ErrTWIMEApply) {
			t.Fatal("changed summary accepted", c.TWIMEState())
		}
	})
}

func TestTWIMEMassCancelConflict(t *testing.T) {
	for _, test := range []string{"cancel", "foreign", "session", "quantity", "link", "cause", "count", "changed"} {
		t.Run(test, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, g, _ := managedPipe(t, nil)
				bindMassFuture(t, c)
				o := partialTWIMEOrder(t, c, g)
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					id := twimetest.ClOrdID(f)
					r := twime.OrderCancelResponse{ClOrdID: id, TradingSessionID: o.TradingSessionID,
						OrderID: o.OrderID, OrderQty: 6, ClOrdLinkID: 17, Flags: twime.FlagMassCancel}
					switch test {
					case "foreign":
						r.ClOrdID = 43
					case "session":
						r.TradingSessionID++
					case "quantity":
						r.OrderQty--
					case "link":
						r.ClOrdLinkID++
					case "cause":
						r.Flags |= twime.FlagClearing
					case "count":
						g.Push(r)
						g.Push(twime.OrderMassCancelResponse{ClOrdID: id})
						return true
					case "changed":
						g.Push(r)
						r.Timestamp++
					}
					g.Push(r)
					if test == "foreign" {
						g.Push(twime.OrderMassCancelResponse{ClOrdID: id, TotalAffectedOrders: 1})
					}
					return true
				})
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				var err error
				if test == "cancel" {
					_, err = c.Trading().CancelOrder(ctx, types.CancelOrderRequest{ClientOrderID: "42", OrderID: o.OrderID})
				} else {
					_, err = c.Trading().CancelFutures(ctx, twAccount)
				}
				synctest.Wait()
				if !moex.IsProtocol(err) || !c.TWIMEFillConflict() || len(c.twimeIntents) != 1 || len(c.twimeCancels) != 0 {
					t.Fatal("invalid mass cancellation accepted", err, c.TWIMEState())
				}
				if test != "count" && test != "changed" && c.openOrders[o.OrderID].LeavesQty != 6 {
					t.Fatal("invalid individual reply closed the order")
				}
			})
		})
	}
}

func TestTWIMEMassCancelCheckpoint(t *testing.T) {
	cp := checkpointFixture()
	cp.Fills[0].ClOrdID = 41
	order := twime.OrderCancelResponse{ClOrdID: 41, TradingSessionID: cp.Session, OrderID: cp.Fills[0].OrderID,
		OrderQty: cp.Fills[0].OrderQty, Flags: twime.FlagMassCancel}
	first := twime.OrderCancelResponse{ClOrdID: 42, TradingSessionID: cp.Session, OrderID: 112, OrderQty: 1, Flags: twime.FlagMassCancel}
	second := first
	second.OrderID++
	summary := twime.OrderMassCancelResponse{ClOrdID: 42, TotalAffectedOrders: 3}
	verify := func(_ context.Context, _ TWIMECheckpoint, _ uint64, events []TWIMEOrderEvent) error {
		if len(events) != 4 || events[3].Kind != "mass-cancel" || events[3].TotalAffectedOrders != 3 {
			t.Fatal("missing summary", events)
		}
		for i, r := range []twime.OrderCancelResponse{order, first, second} {
			e := events[i]
			if e.Kind != "mass-cancel-order" || e.Order != r.OrderID || e.ClientID != r.ClOrdID || e.Remaining != r.OrderQty {
				t.Fatal("incorrect individual reply", e)
			}
		}
		return nil
	}
	h, err := readCheckpointPipe(t, &cp, verify, cp.Fills[0], order, first, second, summary)
	if err != nil {
		t.Fatal(err)
	}
	c := checkpointClient(t)
	if err := c.RestoreTWIMEExecutions(h, twSymbol, cp.Session); err != nil || len(c.twimeCancels) != 0 || c.TWIMEState().Next != 6 {
		t.Fatal("invalid restore", err, c.TWIMEState())
	}
	leg := twimeLeg{c: c}
	for _, r := range []twime.OrderCancelResponse{order, first, second} {
		a := TWIMEApplication{}
		a.TemplateID, a.Cancel = twime.TemplateOrderCancelResponse, r
		if err := leg.validateApplication(&a, &twimeReply{}); err != nil || !a.Duplicate {
			t.Fatal("missing duplicate", err, a)
		}
		a.Cancel.Timestamp++
		a.Duplicate = false
		if err := leg.validateApplication(&a, &twimeReply{}); !errors.Is(err, ErrTWIMEApply) || a.Duplicate {
			t.Fatal("changed reply accepted", err, a)
		}
	}
}

func TestTWIMEMassCancelScope(t *testing.T) {
	c, g, leg := managedPipe(t, nil)
	bindMassFuture(t, c)
	o := partialTWIMEOrder(t, c, g)
	a := TWIMEApplication{}
	a.TemplateID = twime.TemplateOrderCancelResponse
	a.Cancel = twime.OrderCancelResponse{ClOrdID: 41, TradingSessionID: o.TradingSessionID, OrderID: o.OrderID,
		OrderQty: 6, ClOrdLinkID: 17, Flags: twime.FlagMassCancel}
	for _, test := range []string{"absent", "reserved", "security", "account", "side", "ambiguous"} {
		p := twimePending{kind: twimeReqMassCancel, securityType: twime.SecurityTypeFuture, authorized: true, securityID: o.SecurityID, account: o.Account}
		switch test {
		case "reserved":
			p.authorized = false
		case "security":
			p.securityID++
		case "account":
			p.account = "OTHER"
		case "side":
			p.side = types.SideSell
		}
		c.twimeRequestsMu.Lock()
		if test != "absent" {
			c.twimeIntents[42] = p
		}
		if test == "ambiguous" {
			c.twimeIntents[43] = p
		}
		c.twimeRequestsMu.Unlock()
		if err := leg.validateApplication(&a, &twimeReply{}); !errors.Is(err, ErrTWIMEApply) {
			t.Fatalf("%s: unexpected binding: %v", test, err)
		}
	}
}

func TestTWIMEMassCancelHistoryConflict(t *testing.T) {
	r := twime.OrderCancelResponse{ClOrdID: 42, TradingSessionID: 12, OrderID: 410, OrderQty: 1, Flags: twime.FlagMassCancel}
	changed := r
	changed.Timestamp++
	addressed := r
	addressed.ClOrdID, addressed.Flags = 43, twime.FlagCancel
	other := r
	other.OrderID++
	summary := twime.OrderMassCancelResponse{ClOrdID: 42, TotalAffectedOrders: 1}
	replaced := twime.OrderReplaceResponse{ClOrdID: 42, TradingSessionID: 12, PrevOrderID: 409, OrderID: 410, OrderQty: 1}
	for _, tc := range []struct {
		name string
		rows []twime.Marshaler
	}{
		{"changed", []twime.Marshaler{r, changed, summary}},
		{"after summary", []twime.Marshaler{summary, r}},
		{"count", []twime.Marshaler{r, other, summary}},
		{"addressed", []twime.Marshaler{r, addressed, summary}},
		{"summary reuses replacement", []twime.Marshaler{replaced, r, summary}},
		{"foreign order", []twime.Marshaler{replaced, other}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, err := readCheckpointPipe(t, nil, nil, tc.rows...)
			if err != nil {
				t.Fatal(err)
			}
			c := checkpointClient(t)
			if err := c.RestoreTWIMEExecutions(h, twSymbol, 12); !errors.Is(err, errInvalidHistory) || c.twimeRestored {
				t.Fatal("conflicting history published", err)
			}
		})
	}
}

// Use the same synthetic outright on both directory lines and the order gateway.
func bindMassFuture(t *testing.T, c *Client) {
	t.Helper()
	var d FuturesDirectory
	generation := uint64(time.Now().Add(-time.Second).UnixNano())
	for _, line := range []byte{'A', 'B'} {
		frames := futureFrames(t, line, generation)
		for _, f := range frames[1:] {
			body := f.Data[24:]
			binary.LittleEndian.PutUint32(body[87:], uint32(twimetest.AccountSession))
			if binary.LittleEndian.Uint32(body[29:]) == alumID {
				copy(body[4:29], twSymbol)
				binary.LittleEndian.PutUint32(body[29:], twSecurityID)
			}
		}
		feedFuture(t, &d, frames...)
	}
	c.Trading().SetFuturesDirectory(&d, twimetest.AccountSession, time.Minute)
}

func TestTWIMEMassCancelReview(t *testing.T) {
	for _, test := range []string{"unknown-order", "changed-order-id", "changed-null", "mask", "unknown-type", "multileg"} {
		t.Run(test, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, g, _ := managedPipe(t, nil)
				tr := c.Trading()
				if test != "unknown-type" && test != "mask" {
					bindMassFuture(t, c)
				}
				req := pipeOrder("41")
				if test == "mask" {
					req.Account = "7654321"
				}
				o, err := tr.CreateOrder(t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
				var id uint64
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderMassCancelRequest {
						return false
					}
					id = twimetest.ClOrdID(f)
					r := twime.OrderCancelResponse{ClOrdID: 41, TradingSessionID: o.TradingSessionID, OrderID: o.OrderID, OrderQty: 1, Flags: twime.FlagMassCancel}
					switch test {
					case "unknown-order":
						r.ClOrdID = twime.NullUint64
						r.OrderID++
					case "changed-null":
						r.ClOrdID = twime.NullUint64
					case "multileg":
						r.Flags |= twime.FlagMultiLeg
					}
					g.Push(r)
					if test == "changed-order-id" || test == "changed-null" {
						r.Timestamp++
						g.Push(r)
					}
					g.Push(twime.OrderMassCancelResponse{ClOrdID: id, TotalAffectedOrders: 1})
					return true
				})
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if test == "mask" {
					err = tr.CancelAllOrders(ctx, "", "", "5000%%%")
				} else {
					_, err = tr.CancelFutures(ctx, twAccount)
				}
				synctest.Wait()
				open := len(tr.GetOpenOrders(""))
				_, settled := c.twimeMassSummaries[id]
				if test == "mask" {
					if err != nil || c.TWIMEFillConflict() || open != 0 || !settled {
						t.Fatalf("mask: err=%v open=%d conflict=%t settled=%t", err, open, c.TWIMEFillConflict(), settled)
					}
					return
				}
				if !moex.IsProtocol(err) || !c.TWIMEFillConflict() || settled || c.twimeIntents[id].kind != twimeReqMassCancel {
					t.Fatalf("err=%v open=%d conflict=%t settled=%t", err, open, c.TWIMEFillConflict(), settled)
				}
				if test != "changed-order-id" && test != "changed-null" && (open != 1 || c.twimeIntents[id].affected != 0) {
					t.Fatal("unproven scope affected the group")
				}
			})
		})
	}
}

func TestTWIMEMassCancelPendingHistory(t *testing.T) {
	r := twime.OrderCancelResponse{ClOrdID: 42, TradingSessionID: 12, OrderID: 410, OrderQty: 1, Flags: twime.FlagMassCancel}
	h, err := readCheckpointPipe(t, nil, nil, r)
	if err != nil {
		t.Fatal(err)
	}
	c := checkpointClient(t)
	if err := c.RestoreTWIMEExecutions(h, twSymbol, 12); err != nil {
		t.Fatal(err)
	}
	leg := twimeLeg{c: c}
	if _, used := c.twimeRequests[42]; !used {
		t.Fatal("recovered ID reusable")
	}
	if _, settled := leg.responseTerms(42); settled {
		t.Fatal("7017 alone settled the group")
	}
	a := TWIMEApplication{}
	a.TemplateID, a.MassCancel.ClOrdID = twime.TemplateOrderMassCancelResponse, 42
	if err := leg.validateApplication(&a, &twimeReply{}); !errors.Is(err, ErrTWIMEApply) {
		t.Fatal("undercount accepted", err)
	}
	a.MassCancel.TotalAffectedOrders = 1
	leg.handleApplication(a.Application)
	if _, settled := leg.responseTerms(42); !settled || c.TWIMEFillConflict() || c.twimeMassSummaries[42] != a.MassCancel {
		t.Fatal("late summary failed to settle the group")
	}
}

func TestTWIMEMassCancelConflictOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, g, _ := managedPipe(t, nil)
		tr := c.Trading()
		o, err := tr.CreateOrder(t.Context(), pipeOrder("41"))
		if err != nil {
			t.Fatal(err)
		}
		g.Expect(twime.TemplateNewOrderSingle, time.Second)
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
			return f.Template() == twime.TemplateOrderMassCancelRequest
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := func(side types.Side) (uint64, <-chan error) {
			result := make(chan error, 1)
			go func() { result <- tr.CancelAllOrders(ctx, "", side, twAccount) }()
			return twimetest.ClOrdID(g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)), result
		}
		buy, buyResult := start(types.SideBuy)
		sell, sellResult := start(types.SideSell)
		r := twime.OrderCancelResponse{ClOrdID: 41, TradingSessionID: o.TradingSessionID,
			OrderID: o.OrderID, OrderQty: 1, Flags: twime.FlagMassCancel}
		g.Push(r)
		// Even a changed wire ID must not redirect the conflict to another waiter.
		r.ClOrdID = sell
		g.Push(r)
		g.Push(twime.OrderMassCancelResponse{ClOrdID: buy, TotalAffectedOrders: 1})
		g.Push(twime.OrderMassCancelResponse{ClOrdID: sell})
		buyErr, sellErr := <-buyResult, <-sellResult
		synctest.Wait()
		// Only the owner gets the correlation error. The other waiter
		// loses its session before either summary can be applied.
		state := c.TWIMEState()
		if !moex.IsProtocol(buyErr) || errors.Is(buyErr, state.Err) || !moex.IsProtocol(sellErr) || !errors.Is(sellErr, state.Err) ||
			!errors.Is(state.Err, ErrTWIMEApply) || state.Applied != 2 || state.Next != 3 || !c.TWIMEFillConflict() ||
			!c.twimeIntents[buy].massConflict || c.twimeIntents[sell].massConflict ||
			c.twimeIntents[sell].kind != twimeReqMassCancel || len(c.twimeMassSummaries) != 0 {
			t.Fatal("conflict attributed to wrong request", buyErr, sellErr, state)
		}
	})
}
