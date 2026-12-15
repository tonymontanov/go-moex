package forts

import (
	"bytes"
	"context"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// Репетиция через публичный API. Все номера, объёмы и цены условные.
func TestTWIMEFuturesScenario(t *testing.T) {
	g := twimetest.New(t)
	var log bytes.Buffer
	j := moex.NewTWIMEJournal(&log)
	c := newTWIMEClient(t, g, func(cfg *moex.Config) { cfg.TWIME.Journal = j; cfg.TWIME.KeepaliveInterval = time.Minute })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tr := c.Trading()
	makeOrder := func(id string, qty int64, tif types.TimeInForce, day string) *types.OrderInfo {
		t.Helper()
		info, err := tr.CreateOrder(ctx, types.CreateOrderRequest{ClientOrderID: id, Symbol: twSymbol, ExpectedSecurityID: twSecurityID, Side: types.SideBuy, Price: decimal.NewFromInt(100), Quantity: qty, TimeInForce: tif, ExpireDateYYYYMMDD: day})
		if err != nil || info.LeavesQty != qty || info.SecurityID != twSecurityID {
			t.Fatal("order not accepted", err)
		}
		f := g.Expect(twime.TemplateNewOrderSingle, time.Second)
		expiry := binary.LittleEndian.Uint64(f.Body[8:])
		if (day == "") != (expiry == twime.NullTimestamp) {
			t.Fatal("invalid expiry")
		}
		return info
	}
	a := makeOrder("101", 5, types.TimeInForceDay, "")
	b := makeOrder("102", 6, types.TimeInForceGTD, "20270115")
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() != twime.TemplateOrderCancelRequest {
			return false
		}
		g.Push(twime.OrderCancelResponse{ClOrdID: twimetest.ClOrdID(f), OrderID: int64(binary.LittleEndian.Uint64(f.Body[8:])), OrderQty: 6, TradingSessionID: 6543})
		return true
	})
	canceled, err := tr.CancelOrder(ctx, types.CancelOrderRequest{OrderID: b.OrderID})
	if err != nil || canceled.OrderID != b.OrderID || canceled.LeavesQty != 0 {
		t.Fatal("cancel", err)
	}
	g.Expect(twime.TemplateOrderCancelRequest, time.Second)
	replaced, err := tr.ModifyOrder(ctx, types.ModifyOrderRequest{OrderID: a.OrderID, NewPrice: decimal.NewFromInt(99), NewQuantity: 5})
	if err != nil || replaced.OrderID == a.OrderID || replaced.SecurityID != twSecurityID {
		t.Fatal("replace", err)
	}
	g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
	for _, bad := range []string{"", "7654321", "5000%%%"} {
		if _, err := tr.CancelFutures(ctx, bad); !moex.IsInvalidRequest(err) {
			t.Fatal("ambiguous section accepted")
		}
	}
	pending := true
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() != twime.TemplateOrderMassCancelRequest {
			return false
		}
		count := int32(0)
		if pending {
			pending = false
			count = 1
			g.Push(twime.OrderCancelResponse{ClOrdID: twime.NullUint64, OrderID: replaced.OrderID, OrderQty: 5, TradingSessionID: 6543})
		}
		g.Push(twime.OrderMassCancelResponse{ClOrdID: twimetest.ClOrdID(f), TotalAffectedOrders: count})
		return true
	})
	for _, want := range []int64{1, 0} {
		count, err := tr.CancelFutures(ctx, twAccount)
		if err != nil || count != want {
			t.Fatal("cancel futures", err, count)
		}
		f := g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
		if f.Body[16] != byte(twime.SecurityTypeFuture) || f.Body[17] != byte(twime.SideAllOrders) || string(f.Body[18:25]) != twAccount || binary.LittleEndian.Uint32(f.Body[8:]) != 0 || binary.LittleEndian.Uint32(f.Body[12:]) != uint32(twime.NullInt32) {
			t.Fatal("wrong mass cancel scope")
		}
	}
	if len(tr.GetOpenOrders("")) != 0 {
		t.Fatal("working orders left")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	stats, err := j.Status()
	if err != nil || stats.Sent != 8 || stats.Received != 9 || strings.Contains(log.String(), twAccount) || strings.Contains(log.String(), "TEST") {
		t.Fatalf("incomplete or unsafe journal %+v %v", stats, err)
	}
	t.Log("\n" + log.String())
}
