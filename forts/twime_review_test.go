package forts

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestTWIMERecoveredLeaves(t *testing.T) {
	for _, managed := range []bool{false, true} {
		for _, left := range []uint32{0, 1} {
			t.Run("managed="+strconv.FormatBool(managed)+"/left="+strconv.Itoa(int(left)), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c := pipeClient(t, nil, nil)
					if managed {
						if err := c.SetTWIMEApply(confirmReply); err != nil {
							t.Fatal(err)
						}
					}
					g, conn := twimetest.NewPipe(t)
					connectPipe(t, c, g, conn)
					updates := c.Trading().WatchOpenOrders(t.Context())
					ack, fill := bindingAck(), bindingFill()
					ack.OrderQty, fill.OrderQty = left, left
					g.Record(ack)
					g.Record(fill)
					g.Push(twime.Sequence{NextSeqNo: g.NextSeq()})
					g.Expect(twime.TemplateRetransmitRequest, time.Second)
					synctest.Wait()
					state := c.TWIMEState()
					if state.Applied != 2 || state.Err != nil || c.TWIMEFillConflict() || len(updates) != 2 || c.Account().GetSymbolPosition(twSymbol).Quantity != 1 {
						t.Fatal("recovered execution dropped", state, len(updates))
					}
					<-updates
					if got := <-updates; got.Quantity != int64(left)+1 || got.CumQty != 1 || got.LeavesQty != int64(left) {
						t.Fatal(got)
					}
				})
			})
		}
	}
}

type pauseEmptyBookLogger struct {
	moex.Logger
	release <-chan struct{}
}

func (l pauseEmptyBookLogger) Warn(string, ...moex.Field) { <-l.release }

func TestTWIMEAutoCancelBlockedBeforeWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, conn := twimetest.NewPipe(t)
		release := make(chan struct{})
		grants := 0
		c := pipeClient(t, nil, func(_ context.Context, _ uint16, _ uint64) bool {
			grants++
			if grants == 1 {
				// Stop the reader inside onEmptyBook after the cancel has
				// passed sendReady but before its final write check.
				g.Push(twime.EmptyBook{TradingSessionID: 12})
				synctest.Wait()
			}
			return true
		})
		c.logger = pauseEmptyBookLogger{Logger: c.logger, release: release}
		leg := connectPipe(t, c, g, conn)
		req := types.CancelOrderRequest{ClientOrderID: "42", OrderID: 1, Symbol: twSymbol}
		_, err := c.Trading().CancelOrder(t.Context(), req)
		state := c.TWIMEState()
		close(release)
		synctest.Wait()
		var sdkErr *moex.Error
		if !errors.Is(err, twime.ErrRecovering) || moex.IsNetwork(err) || !moex.IsInvalidRequest(err) ||
			!errors.As(err, &sdkErr) || sdkErr.Code != "SendBlocked" {
			t.Fatal("local refusal misclassified", err)
		}
		if !state.Connected || state.Recovering || state.Decoded != 1 || state.Applied != 0 ||
			len(g.Inbound()) != 0 || len(c.TWIMEUncertainIDs()) != 0 || state.PendingBudget != 0 {
			t.Fatal("blocked cancel escaped or changed session state", state)
		}
		checkNoWaiters(t, leg)
		if _, err := c.Trading().CancelOrder(t.Context(), req); err != nil || grants != 2 {
			t.Fatal("cancel after application", err, grants)
		}
		g.Expect(twime.TemplateOrderCancelRequest, time.Second)
	})
}

func TestTWIMEConflictAtWrite(t *testing.T) {
	for _, tc := range []struct {
		op     string
		reject bool
	}{{"create", false}, {"replace", false}, {"create", true}, {"replace", true}} {
		t.Run(tc.op+"/reject="+strconv.FormatBool(tc.reject), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var grants []uint64
				c := pipeClient(t, nil, func(_ context.Context, _ uint16, id uint64) bool { grants = append(grants, id); return true })
				c.cfg.TWIME.TradingRate = 1
				g, conn := twimetest.NewPipe(t)
				l := connectPipe(t, c, g, conn)
				tr := c.Trading()
				o, err := tr.CreateOrder(t.Context(), pipeOrder("41"))
				if err != nil {
					t.Fatal(err)
				}
				g.Expect(twime.TemplateNewOrderSingle, time.Second)
				done := make(chan error, 1)
				go func() {
					var err error
					if tc.op == "create" {
						_, err = tr.CreateOrder(t.Context(), pipeOrder("42"))
					} else {
						_, err = tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{ClientOrderID: "42", OrderID: o.OrderID, NewPrice: decimal.NewFromInt(2)})
					}
					done <- err
				}()
				synctest.Wait()
				if len(done) != 0 || c.TWIMEState().Waits == 0 {
					t.Fatal("request did not wait for budget")
				}
				if tc.reject {
					// An unnumbered conflict leaves the session available for cancels.
					g.Push(twime.BusinessMessageReject{ClOrdID: 41})
				} else {
					bad := bindingAck()
					bad.OrderID++
					g.Push(bad)
				}
				synctest.Wait()
				if !c.TWIMEFillConflict() {
					t.Fatal("missing response conflict")
				}
				err = <-done
				if len(g.Inbound()) != 0 || !slices.Equal(grants, []uint64{41}) || len(c.TWIMEUncertainIDs()) != 0 {
					t.Fatal("queued request escaped conflict", err, grants)
				}
				checkNoWaiters(t, l)
				if !tc.reject {
					state := c.TWIMEState()
					if !moex.IsProtocol(err) || !errors.Is(err, ErrTWIMEApply) || state.Connected || state.Applied != 1 || state.Next != 2 {
						t.Fatal("queued request survived failed application", err, state)
					}
					return
				}
				if !errors.Is(err, ErrTWIMESendRevoked) {
					t.Fatal("queued request not revoked", err)
				}
				if _, err := tr.CancelOrder(t.Context(), types.CancelOrderRequest{OrderID: o.OrderID, ClientOrderID: "42"}); err != nil {
					t.Fatal(err)
				}
				g.Expect(twime.TemplateOrderCancelRequest, time.Second)
				if _, err := tr.CancelFutures(t.Context(), twAccount); err != nil {
					t.Fatal(err)
				}
				g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
			})
		})
	}
}

func TestTWIMEDirectoryPositionKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		g, conn := twimetest.NewPipe(t)
		connectPipe(t, c, g, conn)
		tr := c.Trading()
		tr.SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
		g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() != twime.TemplateNewOrderSingle {
				return false
			}
			id := twimetest.ClOrdID(f)
			side := twime.Side(f.Body[38])
			g.Push(twime.NewOrderSingleResponse{ClOrdID: id, OrderID: int64(id) * 10, Price: 100000, SecurityID: alumID, TradingSessionID: futureSession, Side: side, OrderQty: 2})
			g.Push(twime.ExecutionSingleReport{ClOrdID: id, OrderID: int64(id) * 10, TrdMatchID: 1, LastPx: 100000, LastQty: 1, OrderQty: 1, SecurityID: alumID, TradingSessionID: futureSession, Side: side})
			return true
		})
		for i, symbol := range []string{"ALUM-9.26", "ANU6"} {
			req := pipeOrder(strconv.Itoa(41 + i))
			req.Symbol, req.Quantity = symbol, 2
			if i == 1 {
				req.Side = types.SideSell
				req.ExpectedSecurityID = alumID
			}
			if _, err := tr.CreateOrder(t.Context(), req); err != nil {
				t.Fatal(err)
			}
			g.Expect(twime.TemplateNewOrderSingle, time.Second)
			synctest.Wait()
		}
		if c.TWIMEState().Applied != 4 || c.TWIMEFillConflict() || len(c.positions.positions) != 1 || c.Account().GetSymbolPosition("ANU6").Quantity != 0 {
			t.Fatal("split position", c.positions.positions)
		}
		if len(tr.GetOpenOrders("ANU6")) != 2 || len(tr.GetOpenOrders("ALUM-9.26")) != 2 {
			t.Fatal("alias filter lost orders")
		}
	})
}

func TestTWIMEAmbiguousPositionKey(t *testing.T) {
	c := pipeClient(t, nil, nil)
	tr := c.Trading()
	d := orderDirectoryFixture(t)
	tr.SetFuturesDirectory(d, futureSession, time.Minute)
	price := decimal.NewFromInt(1)
	if _, err := tr.orderParams(t.Context(), "ALUM-9.26", alumID, price, 1, false); err != nil {
		t.Fatal(err)
	}
	// The next complete generation assigns the same primary symbol to
	// two IDs. A unique alias or explicit ID cannot disambiguate a
	// position indexed by that primary symbol.
	generation := uint64(time.Now().Add(-750 * time.Millisecond).UnixNano())
	for _, line := range []byte{'A', 'B'} {
		frames := futureFrames(t, line, generation)
		copy(frames[4].Data[24+4:], "ANU6")
		feedFuture(t, d, frames...)
	}
	for _, id := range []int32{0, alumID} {
		if _, err := tr.orderParams(t.Context(), "ALUM-9.26", id, price, 1, true); !errors.Is(err, ErrAmbiguousSymbol) {
			t.Fatal("ambiguous position key", id, err)
		}
	}
}

func TestTWIMEExternalReplacementSide(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(strconv.FormatBool(managed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := pipeClient(t, nil, nil)
				if managed {
					if err := c.SetTWIMEApply(confirmReply); err != nil {
						t.Fatal(err)
					}
				}
				g, conn := twimetest.NewPipe(t)
				connectPipe(t, c, g, conn)
				tr := c.Trading()
				req := types.ModifyOrderRequest{ClientOrderID: "41", Symbol: twSymbol, OrderID: 409, NewPrice: decimal.NewFromInt(1), NewQuantity: 2, ClOrdLinkID: 17}
				o, err := tr.ModifyOrder(t.Context(), req)
				if err != nil || o.Side != "" {
					t.Fatal(o, err)
				}
				fill := bindingFill()
				fill.Side = twime.SideSell
				if managed {
					fill.ClOrdID = twime.NullUint64
				}
				g.Push(fill)
				synctest.Wait()
				got := tr.GetOpenOrders(twSymbol)
				if len(got) != 1 || got[0].Side != types.SideSell || got[0].CumQty != 1 || c.Account().GetSymbolPosition(twSymbol).Quantity != -1 {
					t.Fatal("first execution did not bind side", got, c.TWIMEState())
				}
				fill.TrdMatchID++
				fill.OrderQty = 0
				fill.Side = twime.SideBuy
				g.Push(fill)
				synctest.Wait()
				if c.Account().GetSymbolPosition(twSymbol).Quantity != -1 || (!c.TWIMEFillConflict() && !errors.Is(c.TWIMEState().Err, ErrTWIMEApply)) {
					t.Fatal("opposite side accepted")
				}
			})
		})
	}
}

func TestTWIMEAutoSkipUsed(t *testing.T) {
	g, conn := twimetest.NewPipe(t)
	c := pipeClient(t, nil, nil)
	c.twimeClOrdID.Store(40)
	connectPipe(t, c, g, conn)
	tr := c.Trading()
	for _, id := range []string{"", "042", "43"} {
		if _, err := tr.CreateOrder(t.Context(), pipeOrder(id)); err != nil {
			t.Fatal(err)
		}
		g.Expect(twime.TemplateNewOrderSingle, time.Second)
	}
	if _, err := tr.CreateOrder(t.Context(), pipeOrder("42")); !errors.Is(err, ErrTWIMERequestReserved) {
		t.Fatal(err)
	}
	if _, err := tr.CancelFutures(t.Context(), twAccount); err != nil {
		t.Fatal(err)
	}
	if id := twimetest.ClOrdID(g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)); id != 44 {
		t.Fatal(id)
	}
	if _, err := tr.CreateOrder(t.Context(), pipeOrder("45")); err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	o, err := tr.CreateOrder(t.Context(), pipeOrder(""))
	if err != nil || o.ClientOrderID != "46" {
		t.Fatal(o, err)
	}
}

func TestTWIMEUncertainHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, conn := twimetest.NewPipe(t)
		c := pipeClient(t, nil, nil)
		connectPipe(t, c, g, conn)
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
			return f.Template() == twime.TemplateNewOrderSingle && twimetest.ClOrdID(f) != 42
		})
		for _, id := range []string{"43", "42", "41"} {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			_, err := c.Trading().CreateOrder(ctx, pipeOrder(id))
			cancel()
			if (id == "42" && err != nil) || (id != "42" && !errors.Is(err, context.DeadlineExceeded)) {
				t.Fatal(id, err)
			}
		}
		if len(c.twimeUncertain) != 2 || len(c.twimeRequests) != 3 {
			t.Fatal("uncertain outcomes must be indexed separately from used IDs")
		}
		ids := c.TWIMEUncertainIDs()
		if !slices.Equal(ids, []uint64{41, 43}) {
			t.Fatal(ids)
		}
		ids[0] = 0
		if !slices.Equal(c.TWIMEUncertainIDs(), []uint64{41, 43}) {
			t.Fatal("shared diagnostic slice")
		}
		if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder("042")); !errors.Is(err, ErrTWIMERequestReserved) {
			t.Fatal(err)
		}
	})
}

func BenchmarkTWIMEUncertainIDs(b *testing.B) {
	for _, count := range []int{0, 100000} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			c := pipeClient(b, nil, nil)
			c.initTWIMERequestsLocked()
			for i := 1; i <= count; i++ {
				c.twimeRequests[uint64(i)] = struct{}{}
			}
			b.ReportAllocs()
			for b.Loop() {
				if len(c.TWIMEUncertainIDs()) != 0 {
					b.Fatal("unexpected uncertain IDs")
				}
			}
		})
	}
}
