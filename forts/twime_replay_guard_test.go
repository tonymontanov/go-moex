package forts

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestTWIMERepeatedExecution(t *testing.T) {
	g, conn := twimetest.NewPipe(t)
	c := pipeClient(t, nil, nil)
	leg := connectPipe(t, c, g, conn)
	updates := c.Trading().WatchOpenOrders(t.Context())
	a := twime.ExecutionSingleReport{ClOrdID: twime.NullUint64, OrderID: 111, TrdMatchID: 77, TradingSessionID: 12, SecurityID: twSecurityID, Side: twime.SideBuy, LastPx: 100000, LastQty: 1, OrderQty: 2}
	g.Push(a)
	g.Push(a)
	b := a
	b.TrdMatchID++
	b.OrderQty--
	g.Push(b)
	if nextUpdate(t, updates).CumQty != 1 || nextUpdate(t, updates).CumQty != 2 || c.Account().GetSymbolPosition(twSymbol).Quantity != 2 || c.TWIMEFillConflict() {
		t.Fatal("duplicate fill")
	}
	b.OrderID++
	g.Push(b)
	if nextUpdate(t, updates).OrderID != b.OrderID || c.TWIMEFillConflict() || c.Account().GetSymbolPosition(twSymbol).Quantity != 3 {
		t.Fatal("different order treated as duplicate")
	}
	a.LastQty = 4
	g.Push(a)
	select {
	case <-leg.sess.Done():
	case <-time.After(time.Second):
		t.Fatal("conflicting execution did not stop delivery")
	}
	if state := c.TWIMEState(); !errors.Is(state.Err, ErrTWIMEApply) || state.Applied != 4 || state.Next != 5 ||
		!c.TWIMEFillConflict() || len(updates) != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != 3 {
		t.Fatal("conflicting execution", state)
	}
	if _, err := c.Trading().CreateOrder(t.Context(), types.CreateOrderRequest{Symbol: twSymbol, Quantity: 1, Side: types.SideBuy, Price: decimalFromSIMBAMantissa(100000)}); err == nil {
		t.Fatal("create after conflict")
	}
}

func TestTWIMEUnixNoTCPFallback(t *testing.T) {
	g := twimetest.New(t)
	cfg := moex.DefaultConfig()
	cfg.TWIME.Addr = g.Addr()
	cfg.TWIME.UnixSocket = filepath.Join(t.TempDir(), "t1")
	cfg.TWIME.Credentials = "TEST"
	cfg.TWIME.Account = twAccount
	root, err := moex.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c := NewClient(root)
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if c.Connect(ctx) == nil {
		t.Fatal("unexpected fallback")
	}
	ln, err := net.Listen("unix", cfg.TWIME.UnixSocket)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	seen := make(chan bool, 1)
	go func() {
		conn, e := ln.Accept()
		if e == nil {
			defer conn.Close()
			var b [1]byte
			conn.SetReadDeadline(time.Now().Add(time.Second))
			_, e = conn.Read(b[:])
		}
		seen <- e == nil
	}()
	if c.Connect(ctx) == nil {
		t.Fatal("unexpected handshake")
	}
	select {
	case ok := <-seen:
		if !ok {
			t.Fatal("no establish")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestTWIMEImmediateFillOrder(t *testing.T) {
	for _, before := range []bool{false, true} {
		g, conn := twimetest.NewPipe(t)
		c := pipeClient(t, nil, nil)
		connectPipe(t, c, g, conn)
		updates := c.Trading().WatchOpenOrders(t.Context())
		g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() != twime.TemplateNewOrderSingle {
				return false
			}
			id := twimetest.ClOrdID(f)
			a := twime.NewOrderSingleResponse{ClOrdID: id, OrderID: 111, OrderQty: 1, TradingSessionID: 12, Price: 100000, SecurityID: twSecurityID, Side: twime.SideBuy}
			fill := twime.ExecutionSingleReport{ClOrdID: id, OrderID: 111, TrdMatchID: 78, TradingSessionID: 12, SecurityID: twSecurityID, Side: twime.SideBuy, LastPx: 99000, LastQty: 1, OrderQty: 1}
			if before {
				g.Push(fill)
				g.Push(a)
			} else {
				g.Push(a)
				g.Push(fill)
			}
			g.Push(fill)
			fill.TrdMatchID++
			fill.OrderQty = 0
			fill.LastPx = 100000
			g.Push(fill)
			return true
		})
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		req := types.CreateOrderRequest{Symbol: twSymbol, Quantity: 2, Side: types.SideBuy, Price: decimalFromSIMBAMantissa(100000)}
		reply, err := c.Trading().CreateOrder(ctx, req)
		cancel()
		if err != nil || reply.Account != twAccount || reply.Quantity != 2 || reply.CumQty != 1 || !reply.Price.Equal(req.Price) {
			t.Fatal(before, reply, err)
		}
		for range 2 {
			a := nextUpdate(t, updates)
			if a.Quantity != 2 || a.CumQty != 1 || a.LeavesQty != 1 {
				t.Fatal(before, a)
			}
		}
		a := nextUpdate(t, updates)
		if a.Quantity != 2 || a.CumQty != 2 || a.LeavesQty != 0 || !a.AvgPx.Equal(decimalFromSIMBAMantissa(99500)) || c.Account().GetSymbolPosition(twSymbol).Quantity != 2 {
			t.Fatal(before, a)
		}
	}
}

func managedExecution(match int64) twime.ExecutionSingleReport {
	return twime.ExecutionSingleReport{ClOrdID: twime.NullUint64, OrderID: 111, TrdMatchID: match,
		TradingSessionID: 12, SecurityID: twSecurityID, Side: twime.SideBuy, LastPx: 100000, LastQty: 1, OrderQty: 2}
}

func TestManagedTWIMEExecutions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		var events []TWIMEApplication
		if err := c.SetTWIMEApply(func(a TWIMEApplication) (uint64, error) {
			events = append(events, a)
			return a.SeqNo, nil
		}); err != nil {
			t.Fatal(err)
		}
		g, conn := twimetest.NewPipe(t)
		connectPipe(t, c, g, conn)
		if c.SetTWIMEApply(nil) == nil {
			t.Fatal("disabled acknowledgement on a live session")
		}
		updates := c.Trading().WatchOpenOrders(t.Context())
		first := managedExecution(77)
		g.Push(first)
		g.Push(first)
		g.Push(managedExecution(78)) // Only the trade identity differs.
		synctest.Wait()
		state := c.TWIMEState()
		if state.Received != 3 || state.Decoded != 3 || state.Applied != 3 ||
			len(events) != 3 || events[0].Duplicate || !events[1].Duplicate || events[2].Duplicate ||
			events[0].Execution.TrdMatchID != 77 || events[2].Execution.TrdMatchID != 78 {
			t.Fatal(state, events)
		}
		if len(updates) != 2 || (<-updates).CumQty != 1 || (<-updates).CumQty != 2 || c.Account().GetSymbolPosition(twSymbol).Quantity != 2 {
			t.Fatal("wrong number of applied fills")
		}
		first.LastQty++
		g.Push(first)
		synctest.Wait()
		state = c.TWIMEState()
		if state.Applied != 3 || state.Decoded != 4 || state.Next != 4 || !errors.Is(state.Err, ErrTWIMEApply) ||
			!c.TWIMEFillConflict() || len(events) != 3 || len(updates) != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != 2 {
			t.Fatal("execution conflict", state)
		}
	})
}

func TestManagedTWIMERefusal(t *testing.T) {
	for _, mode := range []string{"missing", "null", "session", "order", "instrument", "overflow", "underflow", "wrong-ack", "queue-full", "short"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := pipeClient(t, nil, nil)
				fill := managedExecution(77)
				var initial int64
				switch mode {
				case "missing":
					fill.TrdMatchID = 0
				case "null":
					fill.TrdMatchID = twime.NullInt64
				case "session":
					fill.TradingSessionID = 0
				case "order":
					fill.OrderID = 0
				case "instrument":
					fill.SecurityID = 0
				case "overflow":
					initial = math.MaxInt64
				case "underflow":
					initial, fill.Side = math.MinInt64, twime.SideSell
				}
				c.Account().SeedPosition(twSymbol, initial, decimalFromSIMBAMantissa(fill.LastPx))
				queue := make(chan TWIMEApplication, 1)
				queue <- TWIMEApplication{}
				full := errors.New("owner queue full")
				calls := 0
				if err := c.SetTWIMEApply(func(a TWIMEApplication) (uint64, error) {
					calls++
					if mode == "queue-full" {
						select {
						case queue <- a:
						default:
							return 0, full
						}
					}
					return a.SeqNo + 1, nil
				}); err != nil {
					t.Fatal(err)
				}
				g, conn := twimetest.NewPipe(t)
				connectPipe(t, c, g, conn)
				if mode == "short" {
					raw := fill.Append(nil)
					binary.LittleEndian.PutUint16(raw, twime.BlockLengthExecutionSingleReport-1)
					g.Write(raw[:len(raw)-1])
				} else {
					g.Push(fill)
				}
				synctest.Wait()
				state := c.TWIMEState()
				if state.Connected || state.Received != 1 || state.Applied != 0 || state.Next != 1 || state.Err == nil ||
					c.Account().GetSymbolPosition(twSymbol).Quantity != initial || len(c.twimeFills) != 0 || len(c.openOrders) != 0 {
					t.Fatal(state)
				}
				if mode == "short" {
					var short *twime.ErrShortBlock
					if state.Decoded != 0 || !errors.As(state.Err, &short) {
						t.Fatal(state)
					}
				} else if state.Decoded != 1 || !errors.Is(state.Err, ErrTWIMEApply) {
					t.Fatal(state)
				}
				var wantCalls int
				if mode == "wrong-ack" || mode == "queue-full" {
					wantCalls = 1
				}
				if calls != wantCalls || mode == "queue-full" && !errors.Is(state.Err, full) {
					t.Fatal(calls, state.Err)
				}
				if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder("41")); err == nil || len(g.Inbound()) != 0 {
					t.Fatal("unexpected send", err)
				}
			})
		})
	}
}

func TestManagedTWIMEFinalRecoveryFailure(t *testing.T) {
	for _, stream := range []string{"live", "replay"} {
		t.Run(stream, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				replay := stream == "replay"
				grants := 0
				c := pipeClient(t, nil, func(context.Context, uint16, uint64) bool { grants++; return true })
				refused := errors.New("owner failed to apply final execution")
				release := make(chan struct{})
				if err := c.SetTWIMEApply(func(a TWIMEApplication) (uint64, error) {
					if a.SeqNo == 2 && a.Retransmitted == replay {
						<-release
						return a.SeqNo, refused
					}
					return a.SeqNo, nil
				}); err != nil {
					t.Fatal(err)
				}
				g, conn := twimetest.NewPipe(t)
				l := connectPipe(t, c, g, conn)
				if replay {
					g.Record(managedExecution(77))
					g.Record(managedExecution(78))
					g.Push(twime.Sequence{NextSeqNo: 3})
					g.Expect(twime.TemplateRetransmitRequest, time.Second)
				} else {
					g.Push(managedExecution(77))
					g.Push(managedExecution(78))
				}
				synctest.Wait()
				sent := make(chan error, 1)
				go func() {
					_, err := c.Trading().CreateOrder(t.Context(), pipeOrder("41"))
					sent <- err
				}()
				synctest.Wait()
				state := c.TWIMEState()
				if state.Recovering != replay || state.Received != 2 || state.Decoded != 2 || state.Applied != 1 ||
					len(c.twimeIntents) != 1 || c.twimeIntents[41].kind != twimeReqNew || len(l.orderCorrelator.pending) != 1 || len(g.Inbound()) != 0 || len(sent) != 0 {
					t.Errorf("missing pending order or premature send %+v", state)
				}
				close(release)
				synctest.Wait()
				state = c.TWIMEState()
				if err := <-sent; err == nil || grants != 0 || len(g.Inbound()) != 0 || len(c.TWIMEUncertainIDs()) != 0 ||
					state.Applied != 1 || state.Next != 2 || !errors.Is(state.Err, refused) || c.Account().GetSymbolPosition(twSymbol).Quantity != 1 {
					t.Fatal(err, grants, state)
				}
				checkNoWaiters(t, l)
			})
		})
	}
}

func TestManagedTWIMELostAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		release := make(chan struct{})
		// The owner has committed the trade but its acknowledgement
		// cannot reach the first session. It deduplicates replay by key.
		owned := make(map[int64]bool)
		deliveries := 0
		if err := c.SetTWIMEApply(func(a TWIMEApplication) (uint64, error) {
			deliveries++
			if !owned[a.Execution.TrdMatchID] {
				owned[a.Execution.TrdMatchID] = true
				<-release
			} else if !a.Retransmitted || a.SeqNo != 1 {
				t.Error("expected replay of sequence one")
			}
			return a.SeqNo, nil
		}); err != nil {
			t.Fatal(err)
		}
		g, conn := twimetest.NewPipe(t)
		l := connectPipe(t, c, g, conn)
		g.Push(managedExecution(77))
		synctest.Wait()
		g.Drop()
		// A failed Terminate observes the disconnect while the reader
		// is still in the callback.
		if err := c.Close(); err == nil {
			t.Error("disconnect not observed")
		}
		state := c.TWIMEState()
		if state.Applied != 0 || state.Next != 1 || state.Decoded != 1 || state.Err == nil || len(owned) != 1 {
			t.Error(state)
		}
		next, pipe := twimetest.NewPipe(t)
		next.Record(managedExecution(77))
		connectPipe(t, c, next, pipe)
		req := next.Expect(twime.TemplateRetransmitRequest, time.Second)
		synctest.Wait()
		close(release)
		synctest.Wait()
		state = c.TWIMEState()
		if binary.LittleEndian.Uint64(req.Body[8:]) != 1 || l.sess.Progress().Applied != 0 || state.Applied != 1 || state.Next != 2 ||
			deliveries != 2 || len(owned) != 1 || c.Account().GetSymbolPosition(twSymbol).Quantity != 1 {
			t.Fatal(state, deliveries, owned)
		}
	})
}

func TestManagedTWIMEPositionBoundary(t *testing.T) {
	for _, mode := range []string{"side", "seed"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := pipeClient(t, nil, nil)
				price := decimalFromSIMBAMantissa(100000)
				c.Account().SeedPosition(twSymbol, math.MaxInt64-1, price)
				if err := c.SetTWIMEApply(func(a TWIMEApplication) (uint64, error) {
					if mode == "seed" {
						c.Account().SeedPosition(twSymbol, math.MaxInt64, price)
					}
					return a.SeqNo, nil
				}); err != nil {
					t.Fatal(err)
				}
				g, conn := twimetest.NewPipe(t)
				connectPipe(t, c, g, conn)
				g.Push(managedExecution(77))
				var want uint64
				if mode == "side" {
					want = 1
					second := managedExecution(78)
					second.Side = twime.SideSell
					g.Push(second)
				}
				synctest.Wait()
				state := c.TWIMEState()
				if !errors.Is(state.Err, ErrTWIMEApply) || state.Applied != want || state.Decoded != want+1 ||
					c.Account().GetSymbolPosition(twSymbol).Quantity != math.MaxInt64 || uint64(len(c.twimeFills)) != want {
					t.Fatal(state)
				}
			})
		})
	}
}
