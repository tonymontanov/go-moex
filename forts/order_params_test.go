package forts

import (
	"context"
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

// Keep the pipe session alive while the directory ages for three seconds.
const directoryExpiryKeepaliveMS = 5000

func orderDirectoryFixture(t testing.TB) *FuturesDirectory {
	t.Helper()
	var d FuturesDirectory
	generation := uint64(time.Now().Add(-time.Second).UnixNano())
	for _, line := range []byte{'A', 'B'} {
		feedFuture(t, &d, futureFrames(t, line, generation)...)
	}
	return &d
}

func BenchmarkTWIMEOrderBinding(b *testing.B) {
	c := pipeClient(b, nil, nil)
	tr := c.Trading()
	tr.SetFuturesDirectory(orderDirectoryFixture(b), futureSession, time.Hour)
	price := decimal.NewFromInt(1)
	for b.Loop() {
		_, err := tr.orderParams(b.Context(), "ALUM-9.26", alumID, price, 1, false)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestTWIMEMassCancelCanonicalSymbol(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		c.SetSecurityID("ANU6", alumID+1)
		g, conn := twimetest.NewPipe(t)
		connectPipe(t, c, g, conn)
		tr := c.Trading()
		tr.SetFuturesDirectory(orderDirectoryFixture(t), futureSession, time.Minute)
		g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() != twime.TemplateNewOrderSingle {
				return false
			}
			g.Push(twime.NewOrderSingleResponse{ClOrdID: twimetest.ClOrdID(f), OrderID: 410,
				Price: 100000, SecurityID: alumID, TradingSessionID: futureSession, Side: twime.SideBuy, OrderQty: 1})
			return true
		})
		req := pipeOrder("41")
		req.Symbol, req.ExpectedSecurityID = "ALUM-9.26", alumID
		o, err := tr.CreateOrder(t.Context(), req)
		if err != nil || o.Symbol != "ANU6" || o.SecurityID != alumID {
			t.Fatal(o, err)
		}
		f := g.Expect(twime.TemplateNewOrderSingle, time.Second)
		if got := int32(binary.LittleEndian.Uint32(f.Body[24:])); got != alumID {
			t.Fatalf("new order SecurityID = %d, want %d", got, alumID)
		}
		if err := tr.CancelAllOrders(t.Context(), o.Symbol, types.SideBuy, ""); err != nil {
			t.Fatal(err)
		}
		f = g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
		if got := int32(binary.LittleEndian.Uint32(f.Body[12:])); got != o.SecurityID {
			t.Fatalf("6004 for %s: SecurityID = %d, want %d", o.Symbol, got, o.SecurityID)
		}
		if f.Body[17] != uint8(twime.SideBuy) || string(f.Body[18:25]) != twAccount {
			t.Fatal("mass cancel lost side or account")
		}
		for _, name := range []string{o.Symbol, req.Symbol} {
			if id, ok := c.SecurityIDFor(name); !ok || id != alumID {
				t.Fatal("inconsistent forward binding", name, id)
			}
		}
		if c.symbolFor(alumID) != o.Symbol || c.symbolFor(alumID+1) != "" {
			t.Fatal("stale reverse binding")
		}
		c.SetSecurityID(o.Symbol, alumID+1)
		if err := tr.CancelAllOrders(t.Context(), o.Symbol, "", ""); !errors.Is(err, ErrDefinitionMismatch) || len(g.Inbound()) != 0 {
			t.Fatal("retargeted mass cancel", err)
		}
		// Even matching new definitions cannot retarget the working order.
		var next FuturesDirectory
		generation := uint64(time.Now().Add(-time.Second).UnixNano())
		for _, line := range []byte{'A', 'B'} {
			frames := futureFrames(t, line, generation)
			binary.LittleEndian.PutUint32(frames[3].Data[24+29:], alumID+10)
			feedFuture(t, &next, frames...)
		}
		tr.SetFuturesDirectory(&next, futureSession, time.Minute)
		c.SetSecurityID(o.Symbol, alumID+10)
		if err := tr.CancelAllOrders(t.Context(), o.Symbol, "", ""); !errors.Is(err, ErrTWIMESendRevoked) || len(g.Inbound()) != 0 {
			t.Fatal("directory change retargeted a working order", err)
		}
	})
}

func TestTWIMEMassCancelDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		g, conn := twimetest.NewPipe(t)
		g.SetKeepalive(directoryExpiryKeepaliveMS)
		l := connectPipe(t, c, g, conn)
		tr := c.Trading()
		d := orderDirectoryFixture(t)
		tr.SetFuturesDirectory(d, futureSession, 2*time.Second)
		if err := tr.CancelAllOrders(t.Context(), "ALUM-9.26", "", twAccount); err != nil {
			t.Fatal(err)
		}
		f := g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
		if got := int32(binary.LittleEndian.Uint32(f.Body[12:])); got != alumID {
			t.Fatal("wrong alias target", got)
		}
		reject := func(symbol string, cause error) {
			t.Helper()
			err := tr.CancelAllOrders(t.Context(), symbol, "", "")
			if !moex.IsInvalidRequest(err) || !errors.Is(err, cause) || len(g.Inbound()) != 0 {
				t.Fatal("unconfirmed mass cancel", symbol, err)
			}
			checkNoWaiters(t, l)
		}
		reject(twSymbol, ErrInvalidFuture) // Seeded, absent from this directory.
		c.SetSecurityID("OTHER", alumID)
		reject("ANU6", ErrDefinitionMismatch)
		c.SetSecurityID("ANU6", alumID)
		tr.SetFuturesDirectory(d, futureSession+1, 2*time.Second)
		reject("ANU6", ErrDirectoryIncomplete)
		tr.SetFuturesDirectory(d, futureSession, 2*time.Second)
		time.Sleep(3 * time.Second)
		reject("ANU6", ErrDefinitionStale)
		if _, err := tr.CancelOrder(t.Context(), types.CancelOrderRequest{OrderID: 410, Symbol: "ANU6"}); !errors.Is(err, ErrDefinitionStale) || len(g.Inbound()) != 0 {
			t.Fatal("external cancel used stale cache", err)
		}
		tr.SetFuturesDirectory(nil, futureSession, time.Minute)
		reject("ANU6", ErrDirectoryIncomplete)
	})
}

func TestTWIMEMassCancelExplicitBinding(t *testing.T) {
	c := pipeClient(t, nil, nil)
	g, conn := twimetest.NewPipe(t)
	connectPipe(t, c, g, conn)
	tr := c.Trading()
	if err := tr.CancelAllOrders(t.Context(), twSymbol, types.SideBuy, ""); err != nil {
		t.Fatal(err)
	}
	f := g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
	if binary.LittleEndian.Uint32(f.Body[12:]) != twSecurityID || f.Body[16] != 0b111 || f.Body[17] != byte(twime.SideBuy) {
		t.Fatal("wrong explicit mass cancel target")
	}
	reject := func(account string) {
		t.Helper()
		if err := tr.CancelAllOrders(t.Context(), twSymbol, "", account); !moex.IsInvalidRequest(err) || len(g.Inbound()) != 0 {
			t.Fatal("unconfirmed target reached wire", err)
		}
	}
	reject("TEST002")
	c.rememberSecurityID(twSymbol, twSecurityID+1)
	reject("")
	c.rememberSecurityID(twSymbol, twSecurityID)
	reject("")
	c.SetSecurityID("OTHER", twSecurityID)
	if _, ok := c.SecurityIDFor(twSymbol); ok {
		t.Fatal("reassigned ID retained the old symbol")
	}
	reject("")
	for _, id := range []int32{0, -1, twime.NullInt32} {
		c.SetSecurityID(twSymbol, id)
		reject("")
	}
	if err := tr.CancelAllOrders(t.Context(), "", "", ""); err != nil {
		t.Fatal(err)
	}
	f = g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
	if binary.LittleEndian.Uint32(f.Body[12:]) != uint32(twime.NullInt32) || f.Body[17] != byte(twime.SideAllOrders) {
		t.Fatal("wrong unfiltered cancellation")
	}
}

func TestTWIMEMassCancelWorkingBinding(t *testing.T) {
	c := pipeClient(t, nil, nil)
	g, conn := twimetest.NewPipe(t)
	l := connectPipe(t, c, g, conn)
	tr := c.Trading()
	o, err := tr.CreateOrder(t.Context(), pipeOrder("41"))
	if err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	reject := func(symbol string) {
		t.Helper()
		if err := tr.CancelAllOrders(t.Context(), symbol, "", ""); !errors.Is(err, ErrTWIMESendRevoked) || len(g.Inbound()) != 0 {
			t.Fatal("working order binding lost", err)
		}
		checkNoWaiters(t, l)
	}
	c.SetSecurityID(o.Symbol, twSecurityID+1)
	reject(o.Symbol)
	c.SetSecurityID("OTHER", o.SecurityID)
	reject("OTHER")
	c.SetSecurityID(o.Symbol, o.SecurityID)
	if err := tr.CancelAllOrders(t.Context(), o.Symbol, "", ""); err != nil {
		t.Fatal(err)
	}
	f := g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
	if got := int32(binary.LittleEndian.Uint32(f.Body[12:])); got != o.SecurityID {
		t.Fatal("wrong restored binding", got)
	}
	replaced, err := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{
		ClientOrderID: "42", OrderID: o.OrderID, NewPrice: decimal.NewFromInt(2), NewQuantity: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
	c.SetSecurityID(o.Symbol, twSecurityID+1)
	reject(o.Symbol)
	if _, err := tr.CancelOrder(t.Context(), types.CancelOrderRequest{OrderID: replaced.OrderID}); err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateOrderCancelRequest, time.Second)
	if err := tr.CancelAllOrders(t.Context(), o.Symbol, "", ""); err != nil {
		t.Fatal("terminal order blocked new binding", err)
	}
	g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
}

func TestTWIMEMassCancelUnconfirmedOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		g, conn := twimetest.NewPipe(t)
		connectPipe(t, c, g, conn)
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
			return f.Template() == twime.TemplateNewOrderSingle
		})
		tr := c.Trading()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := tr.CreateOrder(ctx, pipeOrder("41")); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("expected a missing acknowledgement", err)
		}
		g.Expect(twime.TemplateNewOrderSingle, time.Second)
		c.SetSecurityID(twSymbol, twSecurityID+1)
		if err := tr.CancelAllOrders(t.Context(), twSymbol, "", ""); !errors.Is(err, ErrTWIMESendRevoked) || len(g.Inbound()) != 0 {
			t.Fatal("retargeted an unconfirmed order", err)
		}
		c.SetSecurityID(twSymbol, twSecurityID)
		if err := tr.CancelAllOrders(t.Context(), twSymbol, "", ""); err != nil {
			t.Fatal(err)
		}
		f := g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
		if binary.LittleEndian.Uint32(f.Body[12:]) != twSecurityID {
			t.Fatal("wrong target after timeout")
		}
	})
}

func TestTWIMEMassCancelExpiredAtWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, func(_ context.Context, template uint16, _ uint64) bool {
			if template == twime.TemplateOrderMassCancelRequest {
				time.Sleep(3 * time.Second)
			}
			return true
		})
		g, conn := twimetest.NewPipe(t)
		g.SetKeepalive(directoryExpiryKeepaliveMS)
		l := connectPipe(t, c, g, conn)
		tr := c.Trading()
		tr.SetFuturesDirectory(orderDirectoryFixture(t), futureSession, 2*time.Second)
		err := tr.CancelAllOrders(t.Context(), "ANU6", "", "")
		if !errors.Is(err, ErrTWIMESendRevoked) || len(g.Inbound()) != 0 || len(c.TWIMEUncertainIDs()) != 0 {
			t.Fatal("expired mass cancel escaped authorization", err)
		}
		if err := l.sess.Err(); err != nil {
			t.Fatal("session failed during directory expiry", err)
		}
		checkNoWaiters(t, l)
	})
}

func TestTWIMEConfirmedStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := pipeClient(t, nil, nil)
		g, conn := twimetest.NewPipe(t)
		g.SetKeepalive(directoryExpiryKeepaliveMS)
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
		rejectBoth("-0.5", nil) // Exact and on tick, but negative.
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
	if p, err := tr.orderParams(t.Context(), "ANU6", 0, decimal.RequireFromString("-0.5"), 1, false); err != nil || p.price != -50000 {
		t.Fatal("signed FIX price", p.price, err)
	}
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
		p, err := tr.orderParams(t.Context(), "ANU6", 0, decimal.RequireFromString("1.500000"), math.MaxUint32, kind == fix.MsgTypeOrderCancelReplace)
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
