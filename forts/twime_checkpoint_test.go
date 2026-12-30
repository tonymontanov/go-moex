package forts

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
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

func checkpointConfig() moex.TWIMEConfig {
	return moex.TWIMEConfig{Addr: "spectra-t1.moex.com:9001", UnixSocket: "/fixture/9001",
		Credentials: "TEST", Account: twAccount, Journal: moex.NewGuardedTWIMEJournal(io.Discard)}
}

func checkpointClient(t *testing.T) *Client {
	t.Helper()
	c := pipeClient(t, moex.NewGuardedTWIMEJournal(io.Discard), nil)
	c.cfg.TWIME.Addr = "spectra-t1.moex.com:9000"
	return c
}

func checkpointFixture() TWIMECheckpoint {
	first := managedExecution(10)
	first.LastQty, first.LastPx = 5, 200000
	return TWIMECheckpoint{PreviousServerNext: 2, ConfirmedNext: 2, Session: 12, SecurityID: twSecurityID, Account: twAccount, Symbol: twSymbol,
		Quantity: 5, AvgEntryPrice: decimal.NewFromInt(2), Fills: []TWIMECheckpointFill{first}}
}

func readCheckpointPipe(t *testing.T, cp *TWIMECheckpoint, verify TWIMEVerifyHistory, messages ...twime.Marshaler) (TWIMEHistory, error) {
	t.Helper()
	g, pipe := twimetest.NewPipe(t)
	g.SetKeepalive(60000)
	for _, m := range messages {
		g.Record(m)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	return readTWIMEHistory(ctx, checkpointConfig(), g.NextSeq(), cp, verify,
		func(context.Context, string) (net.Conn, error) { return pipe, nil })
}

func TestTWIMERestoredPositionKey(t *testing.T) {
	for _, path := range []string{"order", "unmatched", "late-directory", "connected", "primary"} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				buy := managedExecution(10)
				buy.SecurityID, buy.TradingSessionID, buy.OrderQty = alumID, futureSession, 0
				cp := TWIMECheckpoint{PreviousServerNext: 2, ConfirmedNext: 2, Session: futureSession,
					SecurityID: alumID, Account: twAccount, Symbol: "ALUM-9.26",
					Quantity: 1, AvgEntryPrice: decimal.NewFromInt(1), Fills: []TWIMECheckpointFill{buy}}
				h, err := readCheckpointPipe(t, &cp, func(context.Context, TWIMECheckpoint, uint64, []TWIMEOrderEvent) error {
					return nil
				}, buy)
				if err != nil {
					t.Fatal(err)
				}
				c := checkpointClient(t)
				c.SetSecurityID(cp.Symbol, alumID)
				if path == "order" || path == "unmatched" || path == "primary" {
					c.Trading().SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
				}
				if err := c.SetTWIMEApply(confirmReply); err != nil {
					t.Fatal(err)
				}
				symbol := cp.Symbol
				if path == "primary" {
					symbol = "ANU6"
				}
				if err := c.RestoreTWIMEExecutions(h, symbol, cp.Session); err != nil {
					t.Fatal(err)
				}
				if path == "late-directory" {
					c.Trading().SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
				}
				g, conn := twimetest.NewPipe(t)
				g.SetNextSeq(h.Next)
				connectPipe(t, c, g, conn)
				if path == "connected" {
					req := pipeOrder("40")
					req.Symbol, req.ExpectedSecurityID = cp.Symbol, alumID+1
					if _, err := c.Trading().CreateOrder(t.Context(), req); !moex.IsInvalidRequest(err) {
						t.Fatal("accepted incorrect security ID", err)
					}
					c.Trading().SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
				}
				for _, symbol := range []string{cp.Symbol, "ANU6"} {
					position := c.Account().GetSymbolPosition(symbol)
					id, err := c.MarketData().ResolveSecurityID(t.Context(), symbol)
					if err != nil || id != alumID || c.MarketData().bookSymbol(id, symbol) != "ANU6" ||
						position.Symbol != "ANU6" || position.Quantity != 1 {
						t.Fatal("inconsistent restored instrument", symbol, id, position, err)
					}
				}
				sell := buy
				sell.OrderID, sell.TrdMatchID, sell.Side, sell.LastPx = 410, 11, twime.SideSell, 200000
				if path != "unmatched" {
					sell.ClOrdID = 41
					g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
						if f.Template() != twime.TemplateNewOrderSingle {
							return false
						}
						g.Push(twime.NewOrderSingleResponse{ClOrdID: twimetest.ClOrdID(f), OrderID: sell.OrderID,
							SecurityID: alumID, TradingSessionID: futureSession, Side: sell.Side, Price: sell.LastPx, OrderQty: 1})
						return true
					})
					req := pipeOrder("41")
					req.Symbol, req.Side, req.Price = "ANU6", types.SideSell, decimal.NewFromInt(2)
					if _, err := c.Trading().CreateOrder(t.Context(), req); err != nil {
						t.Fatal("cannot close restored position", err)
					}
					g.Expect(twime.TemplateNewOrderSingle, time.Second)
				} else {
					c.rememberSecurityID("ANU6", alumID)
				}
				g.Push(sell)
				last := g.Push(sell)
				synctest.Wait()
				if state := c.TWIMEState(); state.Applied != last || state.Err != nil || c.TWIMEFillConflict() {
					t.Fatal("duplicate sell not reconciled", state)
				}
				p := c.Account().GetSymbolPosition("ANU6")
				if len(c.positions.positions) != 1 || p.Quantity != 0 || !p.AvgEntryPrice.IsZero() || !p.RealizedPnL.Equal(decimal.NewFromInt(1)) {
					t.Fatalf("after sell: ALUM-9.26=%d ANU6=%d PnL=%s entries=%d state=%+v",
						c.Account().GetSymbolPosition(cp.Symbol).Quantity, p.Quantity, p.RealizedPnL, len(c.positions.positions), c.TWIMEState())
				}
			})
		})
	}
}

func TestTWIMERestoredPositionDuringApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const alias = "ALUM-9.26"
		buy := managedExecution(10)
		buy.SecurityID, buy.TradingSessionID, buy.OrderQty = alumID, futureSession, 0
		h, err := readCheckpointPipe(t, nil, nil, buy)
		if err != nil {
			t.Fatal(err)
		}
		c := checkpointClient(t)
		c.SetSecurityID(alias, alumID)
		d := orderDirectoryFixture(t)
		if err := c.SetTWIMEApply(func(a TWIMEApplication) (uint64, error) {
			c.Trading().SetFuturesDirectory(d, futureSession, time.Minute)
			return a.SeqNo, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := c.RestoreTWIMEExecutions(h, alias, futureSession); err != nil {
			t.Fatal(err)
		}
		g, conn := twimetest.NewPipe(t)
		connectPipe(t, c, g, conn)
		sell := buy
		sell.OrderID, sell.TrdMatchID, sell.Side, sell.LastPx = 410, 11, twime.SideSell, 200000
		last := g.Push(sell)
		synctest.Wait()
		p := c.Account().GetSymbolPosition(alias)
		if c.TWIMEState().Applied != last || len(c.positions.positions) != 1 || p.Quantity != 0 ||
			p.Symbol != alias || !p.RealizedPnL.Equal(decimal.NewFromInt(1)) {
			t.Fatal("accounting key moved during apply", p, c.TWIMEState())
		}
		c.rememberSecurityID("ANU6", alumID)
		buy.OrderID, buy.TrdMatchID = 411, 12
		last = g.Push(buy)
		synctest.Wait()
		p = c.Account().GetSymbolPosition("ANU6")
		if c.TWIMEState().Applied != last || len(c.positions.positions) != 1 || p.Symbol != alias ||
			p.Quantity != 1 || !p.RealizedPnL.Equal(decimal.NewFromInt(1)) {
			t.Fatal("feed split bound position", p, c.TWIMEState())
		}
	})
}

func TestTWIMERestoredPositionBoundaries(t *testing.T) {
	const alias = "ALUM-9.26"
	buy := managedExecution(10)
	buy.SecurityID, buy.TradingSessionID, buy.OrderQty, buy.LastQty = alumID, futureSession, 0, 2
	sell := buy
	sell.OrderID, sell.TrdMatchID, sell.Side, sell.LastQty, sell.LastPx, sell.Timestamp = 112, 11, twime.SideSell, 1, 200000, 123000000
	h, err := readCheckpointPipe(t, nil, nil, buy, sell)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"full", "late", "conflict", "wrong-session", "incomplete", "reseed"} {
		t.Run(mode, func(t *testing.T) {
			c := checkpointClient(t)
			c.SetSecurityID(alias, alumID)
			d := orderDirectoryFixture(t)
			session := int32(futureSession)
			switch mode {
			case "conflict":
				c.SetSecurityID("ANU6", alumID+1)
			case "wrong-session":
				session++
			case "incomplete":
				d = &FuturesDirectory{}
			}
			late := mode == "late" || mode == "reseed"
			if !late {
				c.Trading().SetFuturesDirectory(d, session, time.Minute)
			}
			err := c.RestoreTWIMEExecutions(h, alias, futureSession)
			if mode == "conflict" || mode == "wrong-session" || mode == "incomplete" {
				if !errors.Is(err, errInvalidHistory) || c.twimeRestored || len(c.positions.positions) != 0 ||
					len(c.twimeFills) != 0 || c.symbolFor(alumID) != alias {
					t.Fatal("published conflicting history", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if mode == "reseed" {
				c.Account().SeedPosition(alias, 3, decimal.NewFromInt(1))
				c.Trading().SetFuturesDirectory(d, session, time.Minute)
				if c.Account().GetSymbolPosition(alias).Quantity != 3 || c.symbolFor(alumID) != alias {
					t.Fatal("migrated manual position")
				}
				return
			}
			if late {
				c.Trading().SetFuturesDirectory(d, session, time.Minute)
			}
			p := c.Account().GetSymbolPosition(alias)
			if len(c.positions.positions) != 1 || p.Symbol != "ANU6" || p.Quantity != 1 || p.UpdatedAtMs != 123 ||
				!p.AvgEntryPrice.Equal(decimal.NewFromInt(1)) || !p.RealizedPnL.Equal(decimal.NewFromInt(1)) {
				t.Fatal("lost recovered accounting", p)
			}
			if c.MarketData().bookSymbol(alumID, "custom") != "custom" || c.MarketData().bookSymbol(alumID+1, alias) != alias {
				t.Fatal("rewrote unrelated book label")
			}
		})
	}
}

func restoredAliasClient(t *testing.T) *Client {
	t.Helper()
	buy := managedExecution(10)
	buy.SecurityID, buy.TradingSessionID, buy.OrderQty = alumID, futureSession, 0
	h, err := readCheckpointPipe(t, nil, nil, buy)
	if err != nil {
		t.Fatal(err)
	}
	c := checkpointClient(t)
	c.SetSecurityID("ALUM-9.26", alumID)
	if err := c.RestoreTWIMEExecutions(h, "ALUM-9.26", futureSession); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestPositionKeyDirectoryCompletion(t *testing.T) {
	for _, first := range []string{"account", "book"} {
		t.Run(first, func(t *testing.T) {
			c := restoredAliasClient(t)
			var d FuturesDirectory
			c.Trading().SetFuturesDirectory(&d, futureSession, time.Minute)
			generation := uint64(time.Now().Add(-time.Second).UnixNano())
			feedFuture(t, &d, futureFrames(t, 'A', generation)...)
			if c.MarketData().bookSymbol(alumID, "ALUM-9.26") != "ALUM-9.26" ||
				c.Account().GetSymbolPosition("ALUM-9.26").Quantity != 1 {
				t.Fatal("one line changed the position key")
			}
			feedFuture(t, &d, futureFrames(t, 'B', generation)...)
			if first == "book" {
				if got := c.MarketData().bookSymbol(alumID, "ALUM-9.26"); got != "ANU6" {
					t.Fatal("wrong book label", got)
				}
				if _, ok := c.SecurityIDFor("ANU6"); !ok {
					t.Error("book renamed before position migration")
				}
			}
			for _, name := range []string{"ANU6", "ALUM-9.26"} {
				if p := c.Account().GetSymbolPosition(name); p.Quantity != 1 || p.Symbol != "ANU6" {
					t.Fatal("missing position after both lines", name, p)
				}
			}
		})
	}
}

func TestPositionKeyBookGeneration(t *testing.T) {
	c := restoredAliasClient(t)
	d := orderDirectoryFixture(t)
	c.Trading().SetFuturesDirectory(d, futureSession, time.Minute)
	if got := c.MarketData().bookSymbol(alumID, "ALUM-9.26"); got != "ANU6" {
		t.Fatal("missing confirmed label", got)
	}
	generation := uint64(time.Now().Add(-750 * time.Millisecond).UnixNano())
	for _, line := range []byte{'A', 'B'} {
		frames := futureFrames(t, line, generation)
		copy(frames[4].Data[24+4:], "ANU6")
		feedFuture(t, d, frames...)
		if got := c.MarketData().bookSymbol(alumID, "ALUM-9.26"); got != "ALUM-9.26" {
			t.Errorf("reused cached label after line %c: %s", line, got)
		}
	}
}

func TestPositionKeyRejectedRequest(t *testing.T) {
	for _, mode := range []string{"side", "guard", "directory-during-guard", "zero-byte"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := restoredAliasClient(t)
				started, resume := make(chan struct{}), make(chan struct{})
				if err := c.SetTWIMESendGuard(func(context.Context, uint16, uint64) bool {
					if mode == "directory-during-guard" {
						close(started)
						<-resume
						return true
					}
					return mode == "zero-byte"
				}); err != nil {
					t.Fatal(err)
				}
				g, conn := twimetest.NewPipe(t)
				if mode == "zero-byte" {
					conn = faultConn{Conn: conn, mode: "zero"}
				}
				connectPipe(t, c, g, conn)
				req := pipeOrder("41")
				req.Symbol, req.ExpectedSecurityID = "ALUM-9.26", alumID
				if mode == "side" {
					req.Side = "invalid"
				}
				result := make(chan error, 1)
				go func() {
					_, err := c.Trading().CreateOrder(t.Context(), req)
					result <- err
				}()
				if mode == "directory-during-guard" {
					<-started
					c.Trading().SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
					close(resume)
				}
				err := <-result
				rejected := errors.Is(err, ErrTWIMESendRevoked)
				switch mode {
				case "side":
					rejected = moex.IsInvalidRequest(err)
				case "zero-byte":
					rejected = moex.IsNetwork(err)
				}
				if !rejected || len(g.Inbound()) != 0 {
					t.Fatal("expected local rejection", err)
				}
				if mode != "directory-during-guard" {
					c.Trading().SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
				}
				if p := c.Account().GetSymbolPosition("ANU6"); p.Quantity != 1 || p.Symbol != "ANU6" {
					t.Fatal("rejected request froze position", p)
				}
			})
		})
	}
}

func BenchmarkTWIMEPositionFill(b *testing.B) {
	c := pipeClient(b, nil, nil)
	l := twimeLeg{c: c}
	a := TWIMEApplication{}
	a.TemplateID, a.Execution = twime.TemplateExecutionSingleReport, managedExecution(10)
	a.Execution.OrderQty = 0
	order := a.Execution.OrderID
	for b.Loop() {
		c.openOrders[order] = &types.OrderInfo{OrderID: order, SecurityID: twSecurityID, TradingSessionID: 12,
			Symbol: twSymbol, Side: types.SideBuy, Quantity: 1, LeavesQty: 1}
		var reply twimeReply
		if err := l.validateApplication(&a, &reply); err != nil {
			b.Fatal(err)
		}
		l.onFill(&reply.fill, reply.pending)
		delete(c.twimeFills, reply.fill.key)
	}
}

func TestPositionKeyLateFill(t *testing.T) {
	for _, mode := range []string{"confirmed", "timeout", "before-ack"} {
		t.Run(mode, func(t *testing.T) {
			testLateFill(t, mode)
		})
	}
}

func testLateFill(t *testing.T, mode string) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		c.SetSecurityID("ALUM-9.26", alumID)
		g, conn := twimetest.NewPipe(t)
		connectPipe(t, c, g, conn)
		fill := func(id uint64) uint64 {
			return g.Push(twime.ExecutionSingleReport{ClOrdID: id, OrderID: int64(id) * 10, TrdMatchID: int64(id),
				SecurityID: alumID, TradingSessionID: futureSession, Side: twime.SideBuy, LastQty: 1, LastPx: 100000})
		}
		g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() != twime.TemplateNewOrderSingle {
				return false
			}
			id := twimetest.ClOrdID(f)
			if id == 42 {
				switch mode {
				case "timeout":
					return true
				case "before-ack":
					fill(41)
				}
			}
			g.Push(twime.NewOrderSingleResponse{ClOrdID: id, OrderID: int64(id) * 10, Price: 100000,
				SecurityID: alumID, TradingSessionID: futureSession, Side: twime.SideBuy, OrderQty: 1})
			return true
		})
		for _, id := range []string{"41", "42"} {
			req := pipeOrder(id)
			req.Symbol = "ALUM-9.26"
			if id == "42" {
				c.Trading().SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
				req.Symbol = "ANU6"
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			o, err := c.Trading().CreateOrder(ctx, req)
			cancel()
			g.Expect(twime.TemplateNewOrderSingle, time.Second)
			if mode == "timeout" && id == "42" {
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("expected timeout after transmission", err)
				}
				continue
			}
			if err != nil || o.Symbol != req.Symbol {
				t.Fatal(o, err)
			}
		}
		ids := []uint64{41, 42}
		if mode == "timeout" {
			ids = []uint64{42, 41}
		}
		for i, id := range ids {
			last := fill(id)
			synctest.Wait()
			for _, symbol := range []string{"ALUM-9.26", "ANU6"} {
				p := c.Account().GetSymbolPosition(symbol)
				if c.TWIMEState().Applied != last || len(c.positions.positions) != 1 || p.Symbol != "ANU6" || p.Quantity != int64(i+1) {
					t.Fatal("late fill not visible", symbol, p, c.TWIMEState())
				}
			}
		}
	})
}

func TestTWIMERestoredClOrdIDs(t *testing.T) {
	for _, mode := range []string{"checkpoint", "full"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cp := checkpointFixture()
				cp.Fills[0].ClOrdID = 41
				fill := managedExecution(11)
				fill.ClOrdID, fill.OrderID = 42, 420
				ack := bindingAck()
				ack.ClOrdID, ack.TradingSessionID = 43, cp.Session
				var start *TWIMECheckpoint
				if mode == "checkpoint" {
					start = &cp
				}
				h, err := readCheckpointPipe(t, start, func(context.Context, TWIMECheckpoint, uint64, []TWIMEOrderEvent) error {
					return nil
				}, cp.Fills[0], fill, ack)
				if err != nil {
					t.Fatal(err)
				}
				c := checkpointClient(t)
				if err := c.SetTWIMEApply(confirmReply); err != nil {
					t.Fatal(err)
				}
				if err := c.RestoreTWIMEExecutions(h, twSymbol, cp.Session); err != nil {
					t.Fatal(err)
				}
				g, conn := twimetest.NewPipe(t)
				g.SetNextSeq(h.Next)
				connectPipe(t, c, g, conn)
				for _, id := range []string{"041", "42", "43"} {
					if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder(id)); !errors.Is(err, ErrTWIMERequestReserved) {
						t.Errorf("restored ID %s: got %v, want ErrTWIMERequestReserved", id, err)
					}
				}
				if len(g.Inbound()) != 0 {
					t.Fatal("sent a request with a restored ID")
				}
				c.twimeClOrdID.Store(40)
				o, err := c.Trading().CreateOrder(t.Context(), pipeOrder(""))
				if err != nil || o.ClientOrderID != "44" {
					t.Fatal("automatic ID did not skip restored IDs", o, err)
				}
				g.Expect(twime.TemplateNewOrderSingle, time.Second)

				// Reservation must not turn a later fill into a settled-ID conflict.
				fill.TrdMatchID++
				fill.OrderQty--
				last := g.Push(fill)
				synctest.Wait()
				if state := c.TWIMEState(); state.Applied != last || state.Err != nil || c.TWIMEFillConflict() ||
					c.Account().GetSymbolPosition(twSymbol).Quantity != 7 {
					t.Fatal("late execution after restore", state)
				}
			})
		})
	}
}

func TestTWIMECheckpointUsedClOrdIDs(t *testing.T) {
	cp := checkpointFixture()
	cp.UsedClOrdIDs = []uint64{41, 43}
	h, err := readCheckpointPipe(t, &cp, func(_ context.Context, start TWIMECheckpoint, _ uint64, events []TWIMEOrderEvent) error {
		if !slices.Equal(start.UsedClOrdIDs, cp.UsedClOrdIDs) || len(events) != 0 {
			return errors.New("wrong checkpoint or nonempty suffix")
		}
		start.UsedClOrdIDs[0] = 42
		return nil
	}, cp.Fills[0])
	if err != nil {
		t.Fatal(err)
	}
	cp.UsedClOrdIDs[1] = 42
	c := checkpointClient(t)
	if err := c.SetTWIMEApply(confirmReply); err != nil {
		t.Fatal(err)
	}
	if err := c.RestoreTWIMEExecutions(h, twSymbol, cp.Session); err != nil {
		t.Fatal(err)
	}
	c.twimeClOrdID.Store(40)
	g, conn := twimetest.NewPipe(t)
	g.SetNextSeq(h.Next)
	connectPipe(t, c, g, conn)
	for _, want := range []uint64{42, 44} {
		if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder("")); err != nil {
			t.Fatal(err)
		}
		if id := twimetest.ClOrdID(g.Expect(twime.TemplateNewOrderSingle, time.Second)); id != want {
			t.Fatalf("generated ID %d, want %d", id, want)
		}
	}
}

func TestTWIMECheckpointRestore(t *testing.T) {
	cp := checkpointFixture()
	sell := managedExecution(11)
	sell.Side, sell.LastQty, sell.LastPx = twime.SideSell, 2, 300000
	messages := []twime.Marshaler{cp.Fills[0], cp.Fills[0], sell, sell}
	for i := 5; i <= 1001; i++ {
		messages = append(messages, twime.SystemEvent{EventID: int64(i), TradingSessionID: 12})
	}
	messages[1000] = twime.EmptyBook{TradingSessionID: 12, Timestamp: 43}
	if h, err := readCheckpointPipe(t, nil, nil, messages...); !errors.Is(err, twime.ErrRecovery) || h.proof != nil {
		t.Fatal("over-limit history silently shortened", h.First, err)
	}
	verified := false
	h, err := readCheckpointPipe(t, &cp, func(_ context.Context, start TWIMECheckpoint, next uint64, events []TWIMEOrderEvent) error {
		if start.ConfirmedNext != 2 || start.Quantity != 5 || start.Session != 12 || start.Account != twAccount ||
			start.SecurityID != twSecurityID || start.Symbol != twSymbol || !start.AvgEntryPrice.Equal(decimal.NewFromInt(2)) ||
			next != 1002 || len(events) != 1000 || events[0].Seq != 2 || events[0].Trade != 10 ||
			events[3].Kind != "system" || events[3].EventID != 5 || events[999].Kind != "empty-book" || events[999].Timestamp != 43 ||
			events[1].Seq != 3 || events[1].Trade != 11 || events[1].Side != "sell" || events[2].Seq != 4 {
			return errors.New("wrong checkpoint or events")
		}
		start.Fills[0].LastQty++
		events[1].Quantity++
		verified = true
		return nil
	}, messages...)
	if err != nil || !verified || h.ServerNext != 1002 || h.ConfirmedNext != 2 || h.First != 2 || h.Next != 1002 || len(h.Hashes) != 1000 {
		t.Fatal(err, verified, h.First, h.Next)
	}
	if _, ok := h.OrderEvents(); ok {
		t.Fatal("suffix published as full history")
	}
	cp.Fills[0].LastPx++
	cp.Quantity++
	c := checkpointClient(t)
	if err := c.SetTWIMEApply(confirmReply); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*TWIMEHistory){
		func(h *TWIMEHistory) { h.First-- },
		func(h *TWIMEHistory) { h.Next-- },
		func(h *TWIMEHistory) { h.ServerNext-- },
		func(h *TWIMEHistory) { h.ConfirmedNext-- },
		func(h *TWIMEHistory) { h.SystemEvents-- },
		func(h *TWIMEHistory) { h.Hashes[0][0] ^= 1 },
		func(h *TWIMEHistory) { h.Hashes = h.Hashes[1:] },
	} {
		bad := h
		bad.Hashes = slices.Clone(h.Hashes)
		mutate(&bad)
		if c.RestoreTWIMEExecutions(bad, twSymbol, 12) == nil {
			t.Fatal("tampered proof accepted")
		}
	}
	for _, field := range []string{"session", "symbol", "security", "account", "login", "endpoint", "journal"} {
		other := checkpointClient(t)
		symbol, session := twSymbol, int32(12)
		switch field {
		case "session":
			session++
		case "symbol":
			symbol = "OTHER"
			other.SetSecurityID(symbol, twSecurityID)
		case "security":
			other.SetSecurityID(symbol, twSecurityID+1)
		case "account":
			other.cfg.TWIME.Account = "TEST002"
		case "login":
			other.cfg.TWIME.Credentials = "OTHER"
		case "endpoint":
			other.cfg.TWIME.Addr = "spectra-t0.moex.com:59000"
		case "journal":
			other.cfg.TWIME.Journal = moex.NewTWIMEJournal(io.Discard)
		}
		if other.RestoreTWIMEExecutions(h, symbol, session) == nil || other.TWIMEState().Next != 0 || other.twimeRestored {
			t.Fatal("accepted foreign checkpoint", field)
		}
	}
	if c.TWIMEState().Next != 0 || len(c.twimeFills) != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != 0 {
		t.Fatal("failed restore published state")
	}
	if err := c.RestoreTWIMEExecutions(h, twSymbol, 12); err != nil {
		t.Fatal(err)
	}
	p := c.Account().GetSymbolPosition(twSymbol)
	if p.Quantity != 3 || !p.AvgEntryPrice.Equal(decimal.NewFromInt(2)) || !p.RealizedPnL.Equal(decimal.NewFromInt(2)) ||
		len(c.twimeFills) != 2 || c.TWIMEState().Next != 1002 || c.TWIMEState().ServerNext != 1002 || c.TWIMEState().Applied != 1001 || c.TWIMEState().Connected {
		t.Fatal(p, c.TWIMEState())
	}
	if c.RestoreTWIMEExecutions(h, twSymbol, 12) == nil {
		t.Fatal("repeated restore")
	}
	reset, conn := twimetest.NewPipe(t)
	if err := c.ConnectTWIMEConn(t.Context(), conn); !errors.Is(err, twime.ErrRecovery) || c.TWIMEState().Next != 1002 {
		t.Fatal("accepted reset after restore", err)
	}
	reset.Expect(twime.TemplateEstablish, time.Second)
	if len(reset.Inbound()) != 0 {
		t.Fatal("request after reset")
	}
	g, conn := twimetest.NewPipe(t)
	g.SetNextSeq(1002)
	g.Record(sell)
	g.Record(managedExecution(12))
	l := connectPipe(t, c, g, conn)
	request := g.Expect(twime.TemplateRetransmitRequest, time.Second)
	if binary.LittleEndian.Uint64(request.Body[8:]) != 1002 || binary.LittleEndian.Uint32(request.Body[16:]) != 2 {
		t.Fatal("wrong continuation")
	}
	select {
	case <-l.sess.Recovered():
	case <-time.After(time.Second):
		t.Fatal("recovery stalled")
	}
	if state := c.TWIMEState(); state.Applied != 1003 || state.Err != nil || c.Account().GetSymbolPosition(twSymbol).Quantity != 4 {
		t.Fatal(state, c.Account().GetSymbolPosition(twSymbol))
	}
}

func TestTWIMECheckpointBoundaries(t *testing.T) {
	accept := func(context.Context, TWIMECheckpoint, uint64, []TWIMEOrderEvent) error { return nil }
	cp := checkpointFixture()
	for _, name := range []string{"account", "session", "security", "symbol", "price", "zero", "future", "reset-in-gap", "no-verifier", "tail", "unguarded", "zero-id", "null-id"} {
		cfg, bad, verify := checkpointConfig(), cp, accept
		switch name {
		case "zero-id":
			bad.UsedClOrdIDs = []uint64{0}
		case "null-id":
			bad.UsedClOrdIDs = []uint64{twime.NullUint64}
		case "account":
			bad.Account = "TEST002"
		case "session":
			bad.Session = twime.NullInt32
		case "security":
			bad.SecurityID = 0
		case "symbol":
			bad.Symbol = ""
		case "price":
			bad.AvgEntryPrice = decimal.Zero
		case "zero":
			bad.ConfirmedNext = 0
		case "future":
			bad.ConfirmedNext = 4
		case "reset-in-gap":
			bad.PreviousServerNext = 4
		case "no-verifier":
			verify = nil
		case "tail":
			cfg.Addr, cfg.UnixSocket = "spectra-t1.moex.com:9000", "/fixture/9000"
		case "unguarded":
			cfg.Journal = moex.NewTWIMEJournal(io.Discard)
		}
		if h, err := ReadTWIMEHistoryFrom(t.Context(), cfg, 3, bad, verify); !errors.Is(err, errInvalidHistory) || h.proof != nil {
			t.Fatal(name, err)
		}
	}
	refused := errors.New("owner cannot verify checkpoint")
	h, err := readCheckpointPipe(t, &cp, func(context.Context, TWIMECheckpoint, uint64, []TWIMEOrderEvent) error {
		return refused
	}, cp.Fills[0])
	if !errors.Is(err, refused) || h.proof != nil {
		t.Fatal("unverified checkpoint", err)
	}
	cp.PreviousServerNext, cp.ConfirmedNext, cp.Quantity, cp.Fills = 1, 1, -3, nil
	h, err = readCheckpointPipe(t, &cp, accept)
	c := checkpointClient(t)
	if err != nil || h.First != 1 || h.Next != 1 || len(h.Hashes) != 0 || c.RestoreTWIMEExecutions(h, twSymbol, 12) != nil ||
		c.Account().GetSymbolPosition(twSymbol).Quantity != -3 || c.TWIMEState().Next != 1 {
		t.Fatal("empty range lost the opening position", err)
	}
	for _, mode := range []string{"wrong-session", "wrong-instrument", "system", "empty-book", "new", "null-new", "null-cancel", "unsupported", "conflict", "overflow", "null-trade"} {
		t.Run(mode, func(t *testing.T) {
			cp := checkpointFixture()
			fill := managedExecution(11)
			var event twime.Marshaler
			switch mode {
			case "wrong-session":
				fill.TradingSessionID++
			case "wrong-instrument":
				fill.SecurityID++
			case "system":
				event = twime.SystemEvent{TradingSessionID: 13}
			case "empty-book":
				event = twime.EmptyBook{TradingSessionID: 13}
			case "new":
				event = twime.NewOrderSingleResponse{TradingSessionID: 12, SecurityID: twSecurityID + 1, Side: twime.SideBuy}
			case "null-new":
				event = twime.NewOrderSingleResponse{TradingSessionID: 12, SecurityID: twSecurityID, Side: twime.SideBuy, OrderQty: twime.NullUint32}
			case "null-cancel":
				event = twime.OrderCancelResponse{TradingSessionID: 12, Flags: twime.FlagCancel, OrderQty: twime.NullUint32}
			case "unsupported":
				event = twime.ExecutionMultilegReport{}
			case "conflict":
				fill.TrdMatchID = 10
			case "overflow":
				cp.Quantity = math.MaxInt64
			case "null-trade":
				fill.TrdMatchID = twime.NullInt64
			}
			if event == nil {
				event = fill
			}
			h, err := readCheckpointPipe(t, &cp, accept, cp.Fills[0], event)
			c := checkpointClient(t)
			if err == nil {
				err = c.RestoreTWIMEExecutions(h, twSymbol, 12)
			}
			if !errors.Is(err, errInvalidHistory) || c.TWIMEState().Next != 0 || len(c.twimeFills) != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != 0 {
				t.Fatal(err, c.TWIMEState())
			}
		})
	}
}

func TestTWIMEHistoryMissingReject(t *testing.T) {
	for _, reject := range []twime.Marshaler{twime.FloodReject{ClOrdID: 41}, twime.SessionReject{ClOrdID: 41}, twime.BusinessMessageReject{ClOrdID: 41}} {
		t.Run(twime.TemplateName(reject.Template()), func(t *testing.T) {
			first, last := twime.SystemEvent{EventID: 1, TradingSessionID: 12}, twime.SystemEvent{EventID: 2, TradingSessionID: 12}
			h, err := readCheckpointPipe(t, nil, nil, first, reject, last)
			events, ok := h.OrderEvents()
			if err != nil || !ok || h.First != 1 || h.Next != 3 || h.SystemEvents != 2 || len(events) != 0 {
				t.Fatal("session reject appeared in history", err, h.Next, events)
			}
			c, g, l := managedPipe(t, confirmReply)
			g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
				if f.Template() != twime.TemplateNewOrderSingle {
					return false
				}
				g.Drop()
				return true
			})
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			req := pipeOrder("41")
			if _, err := c.Trading().CreateOrder(ctx, req); err == nil {
				t.Fatal("lost reply treated as success")
			}
			g.Expect(twime.TemplateNewOrderSingle, time.Second)
			select {
			case <-l.retired:
			case <-ctx.Done():
				t.Fatal("not retired")
			}
			next, conn := twimetest.NewPipe(t)
			if next.Record(first) != 1 || next.Record(reject) != 0 || next.Record(last) != 2 {
				t.Fatal("session reject consumed a sequence number")
			}
			l = connectPipe(t, c, next, conn)
			next.Expect(twime.TemplateRetransmitRequest, time.Second)
			select {
			case <-l.sess.Recovered():
			case <-ctx.Done():
				t.Fatal("no recovery")
			}
			if state := c.TWIMEState(); !state.Connected || state.Applied != 2 || !slices.Equal(c.TWIMEUncertainIDs(), []uint64{41}) {
				t.Fatal("missing reply resolved an uncertain request", state, c.TWIMEUncertainIDs())
			}
			if _, err := c.Trading().CreateOrder(ctx, req); !errors.Is(err, ErrTWIMERequestReserved) || len(next.Inbound()) != 0 {
				t.Fatal("retry after missing reject", err)
			}
		})
	}
}

func TestTWIMEPriceLiveAndRecovery(t *testing.T) {
	newOrder := bindingAck()
	newOrder.TradingSessionID, newOrder.Price = 12, -50000
	replace := twime.OrderReplaceResponse{ClOrdID: 42, TradingSessionID: 12, PrevOrderID: 410,
		OrderID: 411, Price: -50000, OrderQty: 1}
	fill := managedExecution(11)
	fill.LastPx = -50000
	zero, reserved := fill, fill
	zero.LastPx, reserved.LastPx = 0, twime.NullInt64
	for _, tc := range []struct {
		name string
		row  twime.Marshaler
	}{
		{"negative-fill", fill},
		{"zero-fill", zero},
		{"reserved-fill", reserved},
		{"negative-new", newOrder},
		{"negative-replace", replace},
	} {
		t.Run(tc.name+"/live", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				c, g, leg := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
					calls++
					return a.SeqNo, nil
				})
				if r, ok := tc.row.(twime.OrderReplaceResponse); ok {
					// Match a pre-existing intent so correlation alone cannot reject the reply.
					p := twimePending{kind: twimeReqReplace, authorized: true, mode: twime.ReplaceModeChangeOrderQty,
						orderID: r.PrevOrderID, sessionID: r.TradingSessionID, price: r.Price, qty: int64(r.OrderQty)}
					if _, err := reserveTWIMERequest(leg, leg.orderCorrelator, clOrdKey(r.ClOrdID), p); err != nil {
						t.Fatal(err)
					}
				}
				g.Push(tc.row)
				synctest.Wait()
				state := c.TWIMEState()
				if calls != 0 || state.Decoded != 1 || state.Applied != 0 || !errors.Is(state.Err, ErrTWIMEApply) ||
					len(c.twimeFills)+len(c.positions.positions)+len(c.openOrders) != 0 {
					t.Error("invalid live price", calls, state)
				}
			})
		})
		t.Run(tc.name+"/recovery", func(t *testing.T) {
			cp := checkpointFixture()
			verified := false
			h, err := readCheckpointPipe(t, &cp, func(context.Context, TWIMECheckpoint, uint64, []TWIMEOrderEvent) error {
				verified = true
				return nil
			}, cp.Fills[0], tc.row)
			if !errors.Is(err, errInvalidHistory) || verified || h.proof != nil {
				t.Error("invalid checkpoint suffix", verified, err)
			}

			h, err = readCheckpointPipe(t, nil, nil, tc.row)
			if err != nil {
				t.Fatal(err)
			}
			if events, ok := h.OrderEvents(); ok || len(events) != 0 {
				t.Error("published invalid recovery price", events)
			}
			c := checkpointClient(t)
			if err := c.RestoreTWIMEExecutions(h, twSymbol, 12); !errors.Is(err, errInvalidHistory) ||
				c.twimeRestored || len(c.twimeFills)+len(c.positions.positions)+len(c.twimeReplacements) != 0 {
				t.Error("restored invalid price", err)
			}
		})
	}
	t.Run("negative-checkpoint-fill", func(t *testing.T) {
		cp := checkpointFixture()
		cp.Fills[0].LastPx = -50000
		h, err := readCheckpointPipe(t, &cp, func(context.Context, TWIMECheckpoint, uint64, []TWIMEOrderEvent) error {
			t.Error("invalid checkpoint passed to verifier")
			return nil
		}, cp.Fills[0])
		if !errors.Is(err, errInvalidHistory) || h.proof != nil {
			t.Fatal("invalid checkpoint price", err)
		}
	})
}

func TestTWIMEHistoryFullRecovery(t *testing.T) {
	fill := managedExecution(10)
	h, err := readCheckpointPipe(t, nil, nil, twime.SystemEvent{TradingSessionID: 12}, fill, twime.EmptyBook{TradingSessionID: 12})
	events, ok := h.OrderEvents()
	if err != nil || !ok || h.ConfirmedNext != 0 || h.First != 1 || h.Next != 4 || h.SystemEvents != 1 ||
		len(events) != 1 || events[0].Seq != 2 || events[0].Trade != 10 {
		t.Fatal("legacy recovery", err, h.First, h.Next, events)
	}
	c := checkpointClient(t)
	if err := c.RestoreTWIMEExecutions(h, twSymbol, 12); err != nil || c.Account().GetSymbolPosition(twSymbol).Quantity != 1 || c.TWIMEState().Next != 0 {
		t.Fatal("full recovery altered the working cursor", err, c.TWIMEState())
	}
}

func TestTWIMEHistoryRejectsIncompleteReplies(t *testing.T) {
	fill := managedExecution(10)
	fill.ClOrdID = 41
	iceberg := twime.NewOrderIcebergResponse{ClOrdID: 42, OrderID: 420, DisplayOrderID: 421,
		TradingSessionID: fill.TradingSessionID, SecurityID: fill.SecurityID, Side: fill.Side,
		Price: fill.LastPx, OrderQty: 5, DisplayQty: 1}
	h, err := readCheckpointPipe(t, nil, nil, fill, iceberg)
	if err != nil || len(h.Hashes) != 2 {
		t.Fatal("expected both numbered replies", err, len(h.Hashes))
	}
	if _, ok := h.OrderEvents(); ok {
		t.Fatal("incomplete order history reported as complete")
	}
	c := checkpointClient(t)
	err = c.RestoreTWIMEExecutions(h, twSymbol, fill.TradingSessionID)
	if !errors.Is(err, errInvalidHistory) || c.twimeRestored || len(c.twimeHistoryIDs) != 0 ||
		len(c.twimeFills) != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != 0 {
		t.Fatal("restored partial history with an iceberg reply", err, c.twimeHistoryIDs)
	}
}

func TestTWIMERecoveryTimeout(t *testing.T) {
	const timeout = 100 * time.Millisecond
	ignoreRequest := func(_ *twimetest.Gateway, f twime.Frame) bool {
		return f.Template() == twime.TemplateRetransmitRequest
	}
	t.Run("trading", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := pipeClient(t, nil, nil)
			c.cfg.TWIME.RecoveryTimeout = timeout
			g, conn := twimetest.NewPipe(t)
			connectPipe(t, c, g, conn)
			g.Record(twime.SystemEvent{EventID: 1, TradingSessionID: 12})
			g.Push(twime.Sequence{NextSeqNo: 2})
			g.Expect(twime.TemplateRetransmitRequest, time.Second)
			time.Sleep(2 * timeout)
			if state := c.TWIMEState(); !state.Connected || state.Recovering || state.Applied != 1 {
				t.Fatal("completed replay left a timeout armed", state)
			}
			g.SetScript(ignoreRequest)
			g.Push(twime.Sequence{NextSeqNo: 3})
			g.Expect(twime.TemplateRetransmitRequest, time.Second)
			time.Sleep(timeout)
			synctest.Wait()
			state := c.TWIMEState()
			if state.Connected || !errors.Is(state.Err, twime.ErrRecovery) || state.Next != 2 || state.ServerNext != 3 {
				t.Fatal("second recovery did not time out at the resume point", state)
			}
		})
	})
	t.Run("history", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cfg := checkpointConfig()
			cfg.RecoveryTimeout = timeout
			g, conn := twimetest.NewPipe(t)
			g.SetNextSeq(2)
			g.SetScript(ignoreRequest)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			start := time.Now()
			h, err := readTWIMEHistory(ctx, cfg, 2, nil, nil, func(context.Context, string) (net.Conn, error) { return conn, nil })
			if !errors.Is(err, twime.ErrRecovery) || h.Next != 0 || time.Since(start) != timeout {
				t.Fatal("expected empty history at recovery timeout", h.Next, err, time.Since(start))
			}
		})
	})
}

func TestTWIMECheckpointServerAdvance(t *testing.T) {
	c, g, l := managedPipe(t, confirmReply)
	g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool { return f.Template() == twime.TemplateRetransmitRequest })
	g.Push(twime.Sequence{NextSeqNo: 9})
	g.Expect(twime.TemplateRetransmitRequest, time.Second)
	if state := c.TWIMEState(); !state.Recovering || state.InitialNext != 1 || state.Next != 9 || state.ServerNext != 9 {
		t.Fatal("live recovery", state)
	}
	g.Push(twime.Sequence{NextSeqNo: 12})
	select {
	case <-l.retired:
	case <-time.After(time.Second):
		t.Fatal("session did not retire")
	}
	state := c.TWIMEState()
	if !errors.Is(state.Err, twime.ErrRecovery) || state.Next != 1 || state.InitialNext != 1 || state.Applied != 0 || state.ServerNext != 12 {
		t.Fatal("retired recovery", state)
	}
	backward, pipe := twimetest.NewPipe(t)
	backward.SetNextSeq(10)
	if err := c.ConnectTWIMEConn(t.Context(), pipe); !errors.Is(err, twime.ErrRecovery) {
		t.Fatal("reconnected below observed server position", err)
	}
	backward.Expect(twime.TemplateEstablish, time.Second)
	if len(backward.Inbound()) != 0 || c.TWIMEState().ServerNext != 12 {
		t.Fatal("replay issued across reset or server position lost")
	}
	next, pipe := twimetest.NewPipe(t)
	for i := int64(1); i < 12; i++ {
		next.Record(twime.SystemEvent{EventID: i, TradingSessionID: 12})
	}
	l = connectPipe(t, c, next, pipe)
	select {
	case <-l.sess.Recovered():
	case <-time.After(time.Second):
		t.Fatal("recovery stalled at the saved server position")
	}
	if state := c.TWIMEState(); !state.Connected || state.Applied != 11 || state.Next != 12 || state.ServerNext != 12 {
		t.Fatal("incorrect resumed state", state)
	}
}

func TestTWIMECheckpointMassCancel(t *testing.T) {
	for _, count := range []int32{0, 3, -1} {
		cp := checkpointFixture()
		ack := twime.OrderMassCancelResponse{ClOrdID: 41, Timestamp: 123, TotalAffectedOrders: count}
		called := false
		h, err := readCheckpointPipe(t, &cp, func(_ context.Context, _ TWIMECheckpoint, next uint64, events []TWIMEOrderEvent) error {
			called = true
			if next != 3 || len(events) != 1 {
				t.Fatal("incomplete mass cancel", next, events)
			}
			e := events[0]
			if e.Kind != "mass-cancel" || e.Seq != 2 || e.ClientID != 41 || e.Timestamp != 123 || e.TotalAffectedOrders != count ||
				e.Session != 0 || e.Security != 0 || e.Side != "" || e.Order != 0 {
				t.Fatal("invalid mass cancel", e)
			}
			return nil
		}, cp.Fills[0], ack)
		if count < 0 {
			if called || !errors.Is(err, errInvalidHistory) || h.proof != nil {
				t.Fatal("invalid count admitted", count, err)
			}
			continue
		}
		if err != nil || !called {
			t.Fatal("missing mass cancel", count, err)
		}
		c := checkpointClient(t)
		if err := c.RestoreTWIMEExecutions(h, twSymbol, cp.Session); err != nil || c.TWIMEState().Next != 3 || c.Account().GetSymbolPosition(twSymbol).Quantity != cp.Quantity {
			t.Fatal("mass cancel restore", err, c.TWIMEState())
		}
	}
	cp := checkpointFixture()
	ack := twime.OrderMassCancelResponse{ClOrdID: 42}
	unmatched := errors.New("unmatched mass cancel request")
	h, err := readCheckpointPipe(t, &cp, func(context.Context, TWIMECheckpoint, uint64, []TWIMEOrderEvent) error {
		return unmatched
	}, cp.Fills[0], ack)
	if !errors.Is(err, unmatched) || h.proof != nil {
		t.Fatal("unverified mass cancel", err)
	}
	full, err := readCheckpointPipe(t, nil, nil, ack)
	if _, ok := full.OrderEvents(); err != nil || ok {
		t.Fatal("unscoped legacy order history", err)
	}
}

func TestTWIMECheckpointRejectedLogin(t *testing.T) {
	c, g, l := managedPipe(t, confirmReply)
	g.Drop()
	select {
	case <-l.retired:
	case <-time.After(time.Second):
		t.Fatal("session did not retire")
	}
	// The first login fails before Dial can return a session. Its valid
	// acknowledgement still rules out the second login at a lower position.
	for _, server := range []uint64{1002, 10} {
		next, pipe := twimetest.NewPipe(t)
		next.SetNextSeq(server)
		if err := c.ConnectTWIMEConn(t.Context(), pipe); !errors.Is(err, twime.ErrRecovery) {
			t.Fatal("admitted unsafe recovery", server, err)
		}
		next.Expect(twime.TemplateEstablish, time.Second)
		state := c.TWIMEState()
		if state.ServerNext != 1002 || state.Next != 1 || state.Applied != 0 || state.Connected || len(next.Inbound()) != 0 {
			t.Fatal("lost rejected login boundary", server, state)
		}
	}
}

type resetDeadlineConn struct{ net.Conn }

func (c resetDeadlineConn) SetDeadline(d time.Time) error {
	if d.IsZero() {
		return io.ErrClosedPipe
	}
	return c.Conn.SetDeadline(d)
}

func TestTWIMECheckpointDeadlineResetFailure(t *testing.T) {
	c, g, l := managedPipe(t, confirmReply)
	g.Drop()
	select {
	case <-l.retired:
	case <-time.After(time.Second):
		t.Fatal("session did not retire")
	}
	next, pipe := twimetest.NewPipe(t)
	next.SetNextSeq(9)
	next.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
		return f.Template() == twime.TemplateRetransmitRequest
	})
	err := c.ConnectTWIMEConn(t.Context(), resetDeadlineConn{pipe})
	next.Expect(twime.TemplateEstablish, time.Second)
	next.Expect(twime.TemplateRetransmitRequest, time.Second)
	var recovery *twime.RecoveryStartError
	if !errors.Is(err, io.ErrClosedPipe) || !errors.As(err, &recovery) || recovery.ServerNext != 9 {
		t.Errorf("lost recovery boundary or transport error: %v", err)
	}
	state := c.TWIMEState()
	if state.ServerNext != 9 || state.Next != 1 || state.Applied != 0 || state.Connected {
		t.Error("advanced or lost cursor", state)
	}
	lower, conn := twimetest.NewPipe(t)
	lower.SetNextSeq(8)
	if err := c.ConnectTWIMEConn(t.Context(), conn); !errors.Is(err, twime.ErrRecovery) {
		t.Fatal("accepted a lower server position", err)
	}
	lower.Expect(twime.TemplateEstablish, time.Second)
	if len(lower.Inbound()) != 0 || c.TWIMEState().ServerNext != 9 {
		t.Fatal("retried from the lower position", c.TWIMEState())
	}
}

func TestTWIMEFreshDeadlineResetFailure(t *testing.T) {
	c := pipeClient(t, nil, nil)
	g, conn := twimetest.NewPipe(t)
	g.SetNextSeq(9)
	if err := c.ConnectTWIMEConn(t.Context(), resetDeadlineConn{conn}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	if state := c.TWIMEState(); state.ServerNext != 0 || state.Next != 0 {
		t.Fatal("fresh login created a resume cursor", state)
	}
	next, pipe := twimetest.NewPipe(t)
	next.SetNextSeq(9)
	connectPipe(t, c, next, pipe)
}
