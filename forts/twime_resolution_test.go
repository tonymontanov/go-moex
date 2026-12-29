package forts

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestResolutionPinsLeg(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		c.cfg.SIMBA.InstrumentsGroupA = "pipe"
		started, resume := make(chan struct{}), make(chan struct{})
		c.trading.resolveSIMBA = func(context.Context, string) (int32, error) {
			close(started)
			<-resume
			return alumID, nil
		}
		g, conn := twimetest.NewPipe(t)
		l := connectPipe(t, c, g, conn)
		result := make(chan error, 1)
		go func() {
			req := pipeOrder("41")
			req.Symbol = "ANU6"
			_, err := c.Trading().CreateOrder(t.Context(), req)
			result <- err
		}()
		<-started
		g.Drop()
		<-l.retired
		next, pipe := twimetest.NewPipe(t)
		connectPipe(t, c, next, pipe)
		close(resume)
		if err := <-result; err == nil || len(next.Inbound()) != 0 || c.symbolFor(alumID) != "" {
			t.Fatal("old request reached new session", err)
		}
		if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder("42")); err != nil {
			t.Fatal(err)
		}
		next.Expect(twime.TemplateNewOrderSingle, time.Second)
	})
}

func TestResolutionExternalCancel(t *testing.T) {
	for _, mode := range []string{"expiry", "directory", "generation", "cache", "recovered", "unchanged"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started, resume := make(chan struct{}), make(chan struct{})
				c := pipeClient(t, nil, func(_ context.Context, template uint16, _ uint64) bool {
					if template == twime.TemplateOrderCancelRequest {
						close(started)
						<-resume
					}
					return true
				})
				g, conn := twimetest.NewPipe(t)
				if mode == "expiry" {
					g.SetKeepalive(directoryExpiryKeepaliveMS)
				}
				l := connectPipe(t, c, g, conn)
				tr := c.Trading()
				d := orderDirectoryFixture(t)
				if mode == "cache" {
					c.SetSecurityID("ANU6", alumID)
				} else {
					tr.SetFuturesDirectory(d, futureSession, 2*time.Second)
				}
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderCancelRequest {
						return false
					}
					g.Push(twime.OrderCancelResponse{ClOrdID: twimetest.ClOrdID(f), OrderID: 410, OrderQty: 1, TradingSessionID: futureSession})
					return true
				})
				result := make(chan error, 1)
				go func() {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					_, err := tr.CancelOrder(ctx, types.CancelOrderRequest{ClientOrderID: "41", OrderID: 410, Symbol: "ANU6"})
					result <- err
				}()
				<-started
				switch mode {
				case "expiry":
					time.Sleep(3 * time.Second)
				case "directory":
					tr.SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
				case "generation":
					generation := uint64(time.Now().Add(-750 * time.Millisecond).UnixNano())
					for _, line := range []byte{'A', 'B'} {
						feedFuture(t, d, futureFrames(t, line, generation)...)
					}
				case "cache":
					c.SetSecurityID("ANU6", alumID+1)
				case "recovered":
					g.Push(twime.NewOrderSingleResponse{ClOrdID: 42, OrderID: 410, Price: 100000,
						SecurityID: twSecurityID, TradingSessionID: futureSession, Side: twime.SideBuy, OrderQty: 1})
					synctest.Wait()
					if len(tr.GetOpenOrders(twSymbol)) != 1 {
						t.Fatal("missing recovered order")
					}
				}
				close(resume)
				err := <-result
				if mode == "unchanged" {
					if err != nil {
						t.Fatal(err)
					}
					f := g.Expect(twime.TemplateOrderCancelRequest, time.Second)
					if binary.LittleEndian.Uint32(f.Body[16:]) != alumID {
						t.Fatal("wrong external cancel target")
					}
				} else if !errors.Is(err, ErrTWIMESendRevoked) || len(g.Inbound()) != 0 {
					t.Fatal("external cancellation escaped revocation", err)
				}
				if err := l.sess.Err(); err != nil {
					t.Fatal("session failed during external cancellation", err)
				}
				checkNoWaiters(t, l)
			})
		})
	}
}

func TestResolutionPositionKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		c.SetSecurityID("ALUM-9.26", alumID)
		c.Account().SeedPosition("ALUM-9.26", 2, decimal.NewFromInt(1))
		g, conn := twimetest.NewPipe(t)
		connectPipe(t, c, g, conn)
		tr := c.Trading()
		tr.SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
		err := tr.CancelAllOrders(t.Context(), "ANU6", "", "")
		if err != nil || c.symbolFor(alumID) != "ALUM-9.26" {
			t.Fatal("cancellation changed the accounting key", err)
		}
		g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
		req := pipeOrder("41")
		req.Symbol = "ANU6"
		if _, err := tr.CreateOrder(t.Context(), req); !errors.Is(err, ErrDefinitionMismatch) || len(g.Inbound()) != 0 {
			t.Fatal("rekeyed existing position", err)
		}
		fill := managedExecution(77)
		fill.SecurityID, fill.TradingSessionID = alumID, futureSession
		g.Push(fill)
		synctest.Wait()
		if c.Account().GetSymbolPosition("ALUM-9.26").Quantity != 3 || c.Account().GetSymbolPosition("ANU6").Quantity != 0 {
			t.Fatal("split position")
		}
		g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() != twime.TemplateOrderCancelRequest {
				return false
			}
			g.Push(twime.OrderCancelResponse{ClOrdID: twimetest.ClOrdID(f), OrderID: 410, OrderQty: 1, TradingSessionID: futureSession})
			return true
		})
		if _, err := tr.CancelOrder(t.Context(), types.CancelOrderRequest{OrderID: 410, Symbol: "ANU6", Side: types.SideBuy}); err != nil {
			t.Fatal(err)
		}
		g.Expect(twime.TemplateOrderCancelRequest, time.Second)
		fill.OrderID, fill.TrdMatchID, fill.OrderQty = 410, 78, 0
		g.Push(fill)
		synctest.Wait()
		if c.Account().GetSymbolPosition("ALUM-9.26").Quantity != 4 || c.Account().GetSymbolPosition("ANU6").Quantity != 0 {
			t.Fatal("late execution split the position")
		}
	})
}

func TestResolutionObservation(t *testing.T) {
	c := pipeClient(t, nil, nil)
	c.cfg.SIMBA.InstrumentsGroupA = "pipe"
	c.trading.resolveSIMBA = func(context.Context, string) (int32, error) { return alumID, nil }
	g, conn := twimetest.NewPipe(t)
	connectPipe(t, c, g, conn)
	req := pipeOrder("41")
	req.Symbol, req.Side = "ANU6", "invalid"
	if _, err := c.Trading().CreateOrder(t.Context(), req); !moex.IsInvalidRequest(err) || c.symbolFor(alumID) != "" {
		t.Fatal("rejected observation was published", err)
	}
	req.Side = types.SideBuy
	if _, err := c.Trading().CreateOrder(t.Context(), req); err != nil || c.symbolFor(alumID) != req.Symbol {
		t.Fatal("confirmed observation was lost", err)
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
}

func TestResolutionRejectedOrder(t *testing.T) {
	c := pipeClient(t, nil, func(context.Context, uint16, uint64) bool { return false })
	c.SetSecurityID("ANU6", alumID+1)
	g, conn := twimetest.NewPipe(t)
	l := connectPipe(t, c, g, conn)
	tr := c.Trading()
	tr.SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
	for _, side := range []types.Side{"invalid", types.SideBuy} {
		req := pipeOrder("41")
		req.Symbol, req.Side = "ALUM-9.26", side
		_, err := tr.CreateOrder(t.Context(), req)
		if !moex.IsInvalidRequest(err) || errors.Is(err, ErrTWIMESendRevoked) != (side == types.SideBuy) {
			t.Fatal("wrong rejection", err)
		}
		if id, ok := c.SecurityIDFor("ANU6"); !ok || id != alumID+1 {
			t.Fatal("rejected request repaired the cache", id)
		}
		if err := tr.CancelAllOrders(t.Context(), "ANU6", "", ""); !errors.Is(err, ErrDefinitionMismatch) || len(g.Inbound()) != 0 {
			t.Fatal("lost cache conflict", err)
		}
		checkNoWaiters(t, l)
	}
}

func TestResolutionGuardPermit(t *testing.T) {
	var grants int
	c := pipeClient(t, nil, func(_ context.Context, template uint16, _ uint64) bool {
		if template == twime.TemplateOrderMassCancelRequest {
			grants++
		}
		return true
	})
	g, conn := twimetest.NewPipe(t)
	connectPipe(t, c, g, conn)
	tr := c.Trading()
	if _, err := tr.CreateOrder(t.Context(), pipeOrder("41")); err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	c.SetSecurityID(twSymbol, twSecurityID+1)
	if err := tr.CancelAllOrders(t.Context(), twSymbol, "", ""); !errors.Is(err, ErrTWIMESendRevoked) || grants != 0 || len(g.Inbound()) != 0 {
		t.Fatal("conflict consumed a permit", grants, err)
	}
	c.SetSecurityID(twSymbol, twSecurityID)
	if err := tr.CancelAllOrders(t.Context(), twSymbol, "", ""); err != nil || grants != 1 {
		t.Fatal("valid cancellation lost permit", grants, err)
	}
	g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
}

func TestResolutionFinishBeforeNotify(t *testing.T) {
	c := pipeClient(t, nil, nil)
	g, conn := twimetest.NewPipe(t)
	l := connectPipe(t, c, g, conn)
	// Block fan-out after Resolve, making a deferred cleanup observable.
	c.orderWatchMu.Lock()
	defer c.orderWatchMu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := c.Trading().CreateOrder(ctx, pipeOrder("41")); err != nil {
		t.Fatal(err)
	}
	checkNoWaiters(t, l)
}

func TestResolutionReleaseDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		g, conn := twimetest.NewPipe(t)
		connectPipe(t, c, g, conn)
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
			return f.Template() == twime.TemplateOrderMassCancelRequest
		})
		tr := c.Trading()
		tr.SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := tr.CancelAllOrders(ctx, "ANU6", "", ""); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		f := g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
		id := twimetest.ClOrdID(f)
		c.twimeRequestsMu.Lock()
		p := c.twimeIntents[id]
		c.twimeRequestsMu.Unlock()
		if !p.authorized || p.source != nil {
			t.Fatal("lost intent or retained directory")
		}
		g.Push(twime.OrderMassCancelResponse{ClOrdID: id})
		synctest.Wait()
		if c.TWIMEState().Applied != 1 {
			t.Fatal("late response lost")
		}
	})
}
