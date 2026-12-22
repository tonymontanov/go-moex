package forts

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestTWIMERepeatedExecution(t *testing.T) {
	g := twimetest.New(t)
	c := newTWIMEClient(t, g, nil)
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
	a.LastQty = 4
	g.Push(a)
	b.OrderID++
	g.Push(b)
	if nextUpdate(t, updates).OrderID != b.OrderID || !c.TWIMEFillConflict() || c.Account().GetSymbolPosition(twSymbol).Quantity != 3 {
		t.Fatal("conflict or different order")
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
		g := twimetest.New(t)
		c := newTWIMEClient(t, g, nil)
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
