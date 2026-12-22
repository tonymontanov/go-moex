package forts

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/fix"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func orderDirectoryFixture(t *testing.T) *FuturesDirectory {
	t.Helper()
	var d FuturesDirectory
	generation := uint64(time.Now().Add(-time.Second).UnixNano())
	for _, line := range []byte{'A', 'B'} {
		feedFuture(t, &d, futureFrames(t, line, generation)...)
	}
	return &d
}

func TestTWIMEConfirmedStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		g, conn := twimetest.NewPipe(t)
		l := connectPipe(t, c, g, conn)
		tr := c.Trading()
		tr.SetFuturesDirectory(orderDirectoryFixture(t), futureSession, 2*time.Second)
		req := pipeOrder("41")
		req.Symbol, req.ExpectedSecurityID = "ALUM-9.26", alumID
		update := types.ModifyOrderRequest{ClientOrderID: "42", OrderID: 410, Symbol: req.Symbol, ExpectedSecurityID: alumID, NewQuantity: 1}
		rejectBoth := func(price string, cause error) {
			t.Helper()
			req.Price = decimal.RequireFromString(price)
			update.NewPrice = req.Price
			_, e1 := tr.CreateOrder(t.Context(), req)
			_, e2 := tr.ModifyOrder(t.Context(), update)
			for _, err := range []error{e1, e2} {
				if !moex.IsInvalidRequest(err) || (cause != nil && !errors.Is(err, cause)) || errors.Is(err, ErrTWIMERequestReserved) {
					t.Fatalf("price %s accepted or rejected for wrong reason: %v", price, err)
				}
			}
			checkNoWaiters(t, l)
			if len(g.Inbound()) != 0 {
				t.Fatal("invalid price reached wire")
			}
		}
		rejectBoth("1.25", nil) // The A/B definition has a 0.5 step.
		rejectBoth("1.000001", nil)
		c.SetSecurityID(req.Symbol, alumID+1)
		rejectBoth("1.5", nil)
		c.SetSecurityID(req.Symbol, alumID)
		g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
			switch f.Template() {
			case twime.TemplateNewOrderSingle:
				g.Push(twime.NewOrderSingleResponse{ClOrdID: 41, OrderID: 410, Price: 150000, SecurityID: alumID,
					TradingSessionID: futureSession, Side: twime.SideBuy, OrderQty: 1})
			case twime.TemplateOrderReplaceRequest:
				g.Push(twime.OrderReplaceResponse{ClOrdID: 42, OrderID: 411, PrevOrderID: 410, Price: 200000, OrderQty: 1, TradingSessionID: futureSession})
			case twime.TemplateOrderCancelRequest:
				g.Push(twime.OrderCancelResponse{ClOrdID: 43, OrderID: 411, OrderQty: 1, TradingSessionID: futureSession})
			default:
				return false
			}
			return true
		})
		req.Price = decimal.RequireFromString("1.500000")
		o, err := tr.CreateOrder(t.Context(), req)
		if err != nil || o.SecurityID != alumID || o.Symbol != "ANU6" {
			t.Fatal(o, err)
		}
		f := g.Expect(twime.TemplateNewOrderSingle, time.Second)
		if binary.LittleEndian.Uint64(f.Body[16:]) != 150000 || binary.LittleEndian.Uint32(f.Body[24:]) != alumID {
			t.Fatal("new order wire price or security")
		}
		update.Symbol = ""
		update.NewPrice = decimal.NewFromInt(2)
		o, err = tr.ModifyOrder(t.Context(), update)
		if err != nil || o.OrderID != 411 || o.Symbol != "ANU6" {
			t.Fatal(o, err)
		}
		f = g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
		if binary.LittleEndian.Uint64(f.Body[16:]) != 200000 || binary.LittleEndian.Uint32(f.Body[32:]) != alumID {
			t.Fatal("replacement wire price or security")
		}
		req.ClientOrderID, update.ClientOrderID, update.OrderID = "44", "45", 411
		time.Sleep(3 * time.Second)
		rejectBoth("2.0", ErrDefinitionStale)
		tr.SetFuturesDirectory(nil, futureSession, time.Second)
		rejectBoth("2.0", ErrDirectoryIncomplete)
		c.SetSecurityID(req.Symbol, alumID+1)
		if _, err := tr.CancelOrder(t.Context(), types.CancelOrderRequest{ClientOrderID: "43", OrigClientOrderID: "042", Symbol: req.Symbol}); err != nil {
			t.Fatal(err)
		}
		f = g.Expect(twime.TemplateOrderCancelRequest, time.Second)
		if binary.LittleEndian.Uint32(f.Body[16:]) != alumID {
			t.Fatal("retargeted cancel")
		}
	})
}

func TestFIXExactOrderParameters(t *testing.T) {
	root, err := moex.NewClient(moex.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	c := NewClient(root)
	tr := c.Trading()
	if c.OrderEntryTransport() != moex.TransportFIX {
		t.Fatal("wrong transport")
	}
	tr.SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
	for _, tc := range []struct {
		price string
		qty   int64
	}{{"1.000001", 1}, {"1.25", 1}, {"0", 1}, {"100000000000", 1}, {"1", 0}, {"1", -1}} {
		price := decimal.RequireFromString(tc.price)
		_, e1 := tr.CreateOrder(t.Context(), types.CreateOrderRequest{Symbol: "ANU6", Quantity: tc.qty, Price: price, ClientOrderID: "041"})
		_, e2 := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{Symbol: "ANU6", NewQuantity: tc.qty, NewPrice: price, ClientOrderID: "GM1", OrigClientOrderID: "041"})
		_, disconnected := c.session()
		for _, err := range []error{e1, e2} {
			if !moex.IsInvalidRequest(err) || err.Error() == disconnected.Error() {
				t.Fatal("invalid terms reached FIX session", tc, err)
			}
		}
	}
	for _, kind := range []string{fix.MsgTypeNewOrderSingle, fix.MsgTypeOrderCancelReplace} {
		p, err := tr.orderParams("ANU6", 0, decimal.RequireFromString("1.500000"), math.MaxUint32, kind == fix.MsgTypeOrderCancelReplace)
		if err != nil {
			t.Fatal(err)
		}
		var m *fix.Message
		if kind == fix.MsgTypeNewOrderSingle {
			m = p.newFIXOrder("041", types.CreateOrderRequest{Symbol: "ANU6", Side: types.SideBuy})
		} else {
			m = p.replaceFIXOrder("GM1", types.ModifyOrderRequest{Symbol: "ANU6", Side: types.SideBuy, OrigClientOrderID: "041"})
		}
		raw := fix.Encode("SENDER", "FD", 42, "20251225-10:00:00.000", m)
		parsed, err := fix.Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		if err := fix.VerifyChecksum(raw, parsed); err != nil || parsed.MsgType() != kind {
			t.Fatal(parsed.MsgType(), err)
		}
		fields := map[int]string{fix.TagClOrdID: "041", fix.TagPrice: "1.50000", fix.TagOrderQty: "4294967295"}
		if kind == fix.MsgTypeOrderCancelReplace {
			fields[fix.TagClOrdID], fields[fix.TagOrigClOrdID] = "GM1", "041"
		}
		for tag, want := range fields {
			if got, _ := parsed.GetStr(tag); got != want {
				t.Fatalf("tag %d: %s", tag, got)
			}
		}
	}
}
