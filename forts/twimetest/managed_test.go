package twimetest_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
)

// This test can also run unmodified in a downstream module.
func TestPublicTWIMEPipe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, conn := twimetest.NewPipe(t)
		cfg := moex.DefaultConfig()
		cfg.TWIME.Addr, cfg.TWIME.Credentials, cfg.TWIME.Account = g.Addr(), "TEST", "TEST001"
		root, err := moex.NewClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		c := root.Forts().(*forts.Client)
		c.SetSecurityID("TEST", 42)
		var replay forts.TWIMEApplication
		if err := c.SetTWIMEApply(func(a forts.TWIMEApplication) (uint64, error) {
			if a.Retransmitted {
				replay = a
			}
			return a.SeqNo, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := c.ConnectTWIMEConn(t.Context(), conn); err != nil {
			t.Fatal(err)
		}
		g.Expect(twimetest.TemplateEstablish, time.Second)
		g.Record(twimetest.ExecutionSingleReport{OrderID: 9, TrdMatchID: 7, TradingSessionID: 1,
			SecurityID: 42, Side: twimetest.SideBuy, LastQty: 1, LastPx: 100000})
		g.Push(twimetest.Sequence{NextSeqNo: g.NextSeq()})
		g.Expect(twimetest.TemplateRetransmitRequest, time.Second)
		if _, err := c.Trading().CreateOrder(t.Context(), types.CreateOrderRequest{
			ClientOrderID: "13", Symbol: "TEST", Price: decimal.NewFromInt(1), Quantity: 1, Side: types.SideBuy,
		}); err != nil {
			t.Fatal(err)
		}
		g.Expect(twimetest.TemplateNewOrderSingle, time.Second)
		synctest.Wait()
		state := c.TWIMEState()
		if replay.TemplateID != twimetest.TemplateExecutionSingleReport || replay.Execution.TrdMatchID != 7 ||
			replay.SeqNo != 1 || state.Applied != 2 || state.Decoded != 2 || state.Received != 2 ||
			c.Account().GetSymbolPosition("TEST").Quantity != 1 {
			t.Fatal(replay, state)
		}
	})
}
