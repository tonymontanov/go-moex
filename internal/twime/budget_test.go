package twime_test

import (
	"context"
	"errors"
	"math"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestLoginBudgetFloodRejectReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, conn := twimetest.NewPipe(t)
		g.SetFloodEach(1)
		cfg := moex.DefaultConfig()
		cfg.TWIME.Addr, cfg.TWIME.Credentials, cfg.TWIME.Account = g.Addr(), "TEST", "TEST001"
		cfg.TWIME.TradingRate = 2
		budget, err := cfg.TWIME.NewTradingBudget(1)
		if err != nil {
			t.Fatal(err)
		}
		root, err := moex.NewClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		c := root.Forts().(*forts.Client)
		c.SetSecurityID("TEST", 42)
		ctx := t.Context()
		if err := c.ConnectTWIMEConn(budget.Bind(ctx), conn); err != nil {
			t.Fatal(err)
		}
		order := types.CreateOrderRequest{ClientOrderID: "1", Symbol: "TEST", Price: decimal.NewFromInt(1), Quantity: 1, Side: types.SideBuy}
		if _, err := c.Trading().CreateOrder(ctx, order); !moex.IsRateLimit(err) {
			t.Fatal("expected gateway FloodReject", err)
		}
		g.Expect(twimetest.TemplateEstablish, time.Second)
		g.Expect(twimetest.TemplateNewOrderSingle, time.Second)
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}

		// Replace the stream immediately to exercise both live timers.
		next, stream := twimetest.NewPipe(t)
		next.SetNextSeq(g.NextSeq())
		if err := c.ConnectTWIMEConn(budget.Bind(ctx), stream); err != nil {
			t.Fatal(err)
		}
		next.Expect(twimetest.TemplateEstablish, time.Second)
		const penalty = 300 * time.Millisecond // NewPipe's FloodReject
		if state := c.TWIMEState(); state.PendingBudget != 1 || state.Penalty != penalty {
			t.Fatal("lost budget on reconnect", state)
		}
		refused := func(err error, wait time.Duration) {
			t.Helper()
			var be *moex.TWIMEBudgetError
			if !moex.IsRateLimit(err) || !errors.As(err, &be) || be.Wait != wait {
				t.Fatalf("local refusal %v, want delay %v", err, wait)
			}
		}
		cancel := types.CancelOrderRequest{ClientOrderID: "2", Symbol: "TEST", OrderID: 42, Side: types.SideBuy}
		if w, err := budget.Check(0, 1); err != nil || w != penalty {
			t.Fatal(w, err)
		}
		_, err = c.Trading().CancelOrder(ctx, cancel)
		refused(err, penalty)
		time.Sleep(penalty)
		order.ClientOrderID = "3"
		_, err = c.Trading().CreateOrder(ctx, order)
		refused(err, time.Second-penalty)
		if _, err := c.Trading().CancelOrder(ctx, cancel); err != nil {
			t.Fatal("reserved cancellation", err)
		}
		next.Expect(twime.TemplateOrderCancelRequest, time.Second)
		cancel.ClientOrderID = "4"
		if _, err := c.Trading().CancelOrder(ctx, cancel); !moex.IsInvalidRequest(err) {
			t.Fatal("closed order must be rejected before the budget check", err)
		}
		// Reuse the unsent request ID on a different external order.
		cancel.OrderID = 43
		_, err = c.Trading().CancelOrder(ctx, cancel)
		refused(err, time.Second-penalty)
		if state := c.TWIMEState(); state.PendingBudget != 2 || state.Penalty != 0 || len(next.Inbound()) != 0 {
			t.Fatal("unexpected charge or write", state)
		}
	})
}

func TestTradingRateMaxInt(t *testing.T) {
	cfg := moex.DefaultConfig()
	cfg.TWIME.Addr, cfg.TWIME.Credentials, cfg.TWIME.TradingRate = "pipe", "TEST", math.MaxInt
	t.Run("budget", func(t *testing.T) {
		if budget, err := cfg.TWIME.NewTradingBudget(0); !errors.Is(err, twime.ErrTradingRateOutOfRange) || budget != nil {
			t.Fatalf("expected invalid trading rate, got budget %v, error %v", budget, err)
		}
	})
	t.Run("connect", func(t *testing.T) {
		root, err := moex.NewClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		conn, peer := net.Pipe()
		_ = peer.Close()
		err = root.Forts().(*forts.Client).ConnectTWIMEConn(t.Context(), conn)
		if !moex.IsInvalidRequest(err) || moex.IsNetwork(err) || !errors.Is(err, twime.ErrTradingRateOutOfRange) {
			t.Fatalf("expected invalid trading rate, got %v", err)
		}
	})
}

func TestLoginBudgetMismatch(t *testing.T) {
	budget, err := (moex.TWIMEConfig{Credentials: "TEST", TradingRate: 3}).NewTradingBudget(1)
	if err != nil {
		t.Fatal(err)
	}
	var empty moex.TWIMETradingBudget
	if _, err := empty.Check(1, 0); err == nil {
		t.Fatal("uninitialized budget")
	}
	for _, cfg := range []twime.Config{{Credentials: "OTHER", TradingRate: 3}, {Credentials: "TEST", TradingRate: 4}} {
		cfg.Dialer = func(context.Context, string) (net.Conn, error) {
			t.Fatal("dialed with an incompatible budget")
			return nil, nil
		}
		if _, err := twime.Dial(budget.Bind(t.Context()), cfg); !errors.Is(err, twime.ErrBudgetMismatch) {
			t.Fatal("expected budget mismatch", err)
		}
	}
}

func TestLoginBudgetConnectError(t *testing.T) {
	cfg := moex.DefaultConfig()
	cfg.TWIME.Addr, cfg.TWIME.Credentials, cfg.TWIME.TradingRate = "pipe", "TEST", 3
	root, err := moex.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	c := root.Forts().(*forts.Client)
	for _, tc := range []struct {
		name, login string
		rate        int
	}{
		{"login", "OTHER", 3},
		{"rate", "TEST", 4},
		{"closed stream", "TEST", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budget, err := (moex.TWIMEConfig{Credentials: tc.login, TradingRate: tc.rate}).NewTradingBudget(1)
			if err != nil {
				t.Fatal(err)
			}
			// A compatible budget reaches Establish and sees a transport failure.
			conn, peer := net.Pipe()
			_ = peer.Close()
			err = c.ConnectTWIMEConn(budget.Bind(t.Context()), conn)
			if tc.login == cfg.TWIME.Credentials && tc.rate == cfg.TWIME.TradingRate {
				if !moex.IsNetwork(err) || moex.IsInvalidRequest(err) {
					t.Fatalf("expected network error, got %v", err)
				}
			} else if !moex.IsInvalidRequest(err) || moex.IsNetwork(err) || !errors.Is(err, moex.ErrTWIMEBudgetMismatch) {
				t.Fatalf("expected invalid request, network=%v, got %v", moex.IsNetwork(err), err)
			}
		})
	}
}
