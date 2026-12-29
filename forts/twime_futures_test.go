package forts

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// Репетиция через публичный API. Все номера, объёмы и цены условные.
func TestTWIMEFuturesScenario(t *testing.T) {
	g, conn := twimetest.NewPipe(t)
	var log bytes.Buffer
	j := moex.NewTWIMEJournal(&log)
	c := pipeClient(t, j, nil)
	bindMassFuture(t, c)
	connectPipe(t, c, g, conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tr := c.Trading()
	le := binary.LittleEndian
	// Отдельная модель заявок по разделам. Сторонний остаток не меняется.
	const foreign int64 = 999999
	active := map[int64]string{foreign: "7654321"}
	makeOrder := func(id string, qty int64, tif types.TimeInForce, day string) *types.OrderInfo {
		t.Helper()
		info, err := tr.CreateOrder(ctx, types.CreateOrderRequest{ClientOrderID: id, Symbol: twSymbol, ExpectedSecurityID: twSecurityID, Side: types.SideBuy, Price: decimal.NewFromInt(100), Quantity: qty, TimeInForce: tif, ExpireDateYYYYMMDD: day})
		if err != nil || info.LeavesQty != qty || info.SecurityID != twSecurityID {
			t.Fatal("order not accepted", err)
		}
		f := g.Expect(twime.TemplateNewOrderSingle, time.Second)
		expiry := binary.LittleEndian.Uint64(f.Body[8:])
		wantExpiry, wantTIF := twime.NullTimestamp, twime.TimeInForceDay
		if day != "" {
			wantExpiry = uint64(time.Date(2027, 1, 15, 20, 59, 59, 0, time.UTC).UnixNano())
			wantTIF = twime.TimeInForceGTD
		}
		if expiry != wantExpiry || f.Body[37] != byte(wantTIF) || f.Body[38] != byte(twime.SideBuy) || le.Uint64(f.Body[16:]) != 10000000 || le.Uint32(f.Body[24:]) != twSecurityID || le.Uint32(f.Body[32:]) != uint32(qty) || string(f.Body[40:47]) != twAccount || strconv.FormatUint(twimetest.ClOrdID(f), 10) != id || info.ClientOrderID != id || info.OrderID <= 0 || active[info.OrderID] != "" {
			t.Fatal("не совпали поля постановки или подтверждения")
		}
		active[info.OrderID] = string(f.Body[40:47])
		return info
	}
	a := makeOrder("101", 5, types.TimeInForceDay, "")
	b := makeOrder("102", 6, types.TimeInForceGTD, "20270115")
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() != twime.TemplateOrderCancelRequest {
			return false
		}
		g.Push(twime.OrderCancelResponse{ClOrdID: twimetest.ClOrdID(f), OrderID: int64(binary.LittleEndian.Uint64(f.Body[8:])), OrderQty: 6, TradingSessionID: 6543, Flags: twime.FlagCancel})
		return true
	})
	canceled, err := tr.CancelOrder(ctx, types.CancelOrderRequest{OrderID: b.OrderID})
	if err != nil || canceled.OrderID != b.OrderID || canceled.LeavesQty != 0 {
		t.Fatal("cancel", err)
	}
	cancelFrame := g.Expect(twime.TemplateOrderCancelRequest, time.Second)
	target := int64(le.Uint64(cancelFrame.Body[8:]))
	if target != b.OrderID || active[target] != string(cancelFrame.Body[21:28]) {
		t.Fatal("неверная область отмены")
	}
	delete(active, target)
	replaced, err := tr.ModifyOrder(ctx, types.ModifyOrderRequest{OrderID: a.OrderID, NewPrice: decimal.NewFromInt(99), NewQuantity: 5})
	if err != nil || replaced.OrderID == a.OrderID || replaced.SecurityID != twSecurityID {
		t.Fatal("replace", err)
	}
	replaceFrame := g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
	old := int64(le.Uint64(replaceFrame.Body[8:]))
	if old != a.OrderID || active[old] != string(replaceFrame.Body[39:46]) || le.Uint64(replaceFrame.Body[16:]) != 9900000 || le.Uint32(replaceFrame.Body[24:]) != 5 || replaced.OrderID <= 0 || active[replaced.OrderID] != "" {
		t.Fatal("неверная замена")
	}
	active[replaced.OrderID] = active[old]
	delete(active, old)
	for _, bad := range []string{"", "7654321", "5000%%%"} {
		if _, err := tr.CancelFutures(ctx, bad); !moex.IsInvalidRequest(err) {
			t.Fatal("ambiguous section accepted")
		}
	}

	replacementID := twimetest.ClOrdID(replaceFrame)
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() != twime.TemplateOrderMassCancelRequest {
			return false
		}
		count := int32(0)
		for id, account := range active {
			if account != string(f.Body[18:25]) {
				continue
			}
			delete(active, id)
			count++
			g.Push(twime.OrderCancelResponse{ClOrdID: replacementID, OrderID: id, OrderQty: 5, TradingSessionID: 6543, Flags: twime.FlagMassCancel})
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
	if len(active) != 1 || active[foreign] != "7654321" || len(tr.GetOpenOrders("")) != 0 || c.TWIMEFillConflict() {
		t.Fatal("working orders left or conflicting response")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	stats, err := j.Status()
	if err != nil || stats.Sent != 8 || stats.Received != 9 || strings.Contains(log.String(), "TEST") {
		t.Fatalf("incomplete or unsafe journal %+v %v", stats, err)
	}
	t.Log("\n" + log.String())
}

func TestTWIMEReplaceCorrelation(t *testing.T) {
	for _, tc := range []string{"previous", "collision", "price", "quantity", "link", "zero"} {
		t.Run(tc, func(t *testing.T) {
			g := twimetest.New(t)
			c := newTWIMEClient(t, g, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			tr := c.Trading()
			create := func(id string) *types.OrderInfo {
				a, err := tr.CreateOrder(ctx, types.CreateOrderRequest{ClientOrderID: id, Symbol: twSymbol, Side: types.SideBuy, Price: decimal.NewFromInt(100), Quantity: 1, TimeInForce: types.TimeInForceDay})
				if err != nil {
					t.Fatal(err)
				}
				return a
			}
			a, b := create("101"), create("102")
			g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
				if f.Template() != twime.TemplateOrderReplaceRequest {
					return false
				}
				r := twime.OrderReplaceResponse{ClOrdID: twimetest.ClOrdID(f), PrevOrderID: a.OrderID, OrderID: 9999, Price: 9900000, OrderQty: 1, ClOrdLinkID: 7, TradingSessionID: 6543}
				switch tc {
				case "previous":
					r.PrevOrderID = b.OrderID
				case "collision":
					r.OrderID = b.OrderID
				case "price":
					r.Price++
				case "quantity":
					r.OrderQty++
				case "link":
					r.ClOrdLinkID++
				case "zero":
					r.OrderID = 0
				}
				g.Push(r)
				return true
			})
			info, err := tr.ModifyOrder(ctx, types.ModifyOrderRequest{OrderID: a.OrderID, ClientOrderID: "103", NewPrice: decimal.NewFromInt(99), NewQuantity: 1, ClOrdLinkID: 7})
			if info != nil || err == nil || ctx.Err() != nil {
				t.Errorf("неверный результат замены %v %v", info, err)
			}
			c.openOrdersMu.Lock()
			defer c.openOrdersMu.Unlock()
			if len(c.openOrders) != 2 || c.openOrders[a.OrderID].LeavesQty != 1 || c.openOrders[b.OrderID].ClientOrderID != "102" || c.openOrders[b.OrderID].LeavesQty != 1 || c.clOrdToOrder["103"] != 0 {
				t.Error("искажены заявки")
			}
		})
	}
}

func TestTWIMEReplacePreserve(t *testing.T) {
	g := twimetest.New(t)
	c := newTWIMEClient(t, g, nil)
	testTWIMEReplacePreserve(t, c, g)
}

func TestTWIMEReplacePreservePipe(t *testing.T) {
	c, g, _ := managedPipe(t, nil)
	testTWIMEReplacePreserve(t, c, g)
}

func testTWIMEReplacePreserve(t *testing.T, c *Client, g *twimetest.Gateway) {
	tr := c.Trading()
	// A request can return before its order updates have been published.
	updates := tr.WatchOpenOrders(t.Context())
	a, err := tr.CreateOrder(t.Context(), types.CreateOrderRequest{ClientOrderID: "111", Symbol: twSymbol, Side: types.SideBuy, Price: decimal.NewFromInt(100), Quantity: 3})
	if err != nil {
		t.Fatal(err)
	}
	if got := nextUpdate(t, updates); got.OrderID != a.OrderID || got.Status != types.OrdStatusNew {
		t.Fatal("unexpected creation update", got)
	}
	b, err := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{OrderID: a.OrderID, ClientOrderID: "112", NewPrice: decimal.NewFromInt(99)})
	if err != nil || b.LeavesQty != 3 || b.CumQty != 0 {
		t.Fatal("остаток после замены", b, err)
	}
	if got := nextUpdate(t, updates); got.OrderID != a.OrderID || got.Status != types.OrdStatusCanceled || got.LeavesQty != 0 {
		t.Fatal("unexpected replaced order update", got)
	}
	if got := nextUpdate(t, updates); got.OrderID != b.OrderID || got.Status != types.OrdStatusNew || got.CumQty != 0 || got.LeavesQty != 3 {
		t.Fatal("unexpected successor update", got)
	}
	c.openOrdersMu.RLock()
	ack, ok := c.twimeReplacements[112]
	c.openOrdersMu.RUnlock()
	if !ok {
		t.Fatal("нет связи")
	}
	fill := twime.ExecutionSingleReport{ClOrdID: 112, OrderID: b.OrderID, TrdMatchID: 1, TradingSessionID: 6543, SecurityID: twSecurityID, Side: twime.SideBuy, LastPx: 9900000, LastQty: 1, OrderQty: 2}
	g.Push(fill)
	g.Push(ack)
	fill.TrdMatchID++
	fill.OrderQty--
	g.Push(fill)
	if nextUpdate(t, updates).CumQty != 1 || nextUpdate(t, updates).CumQty != 2 || c.TWIMEFillConflict() {
		t.Fatal("повтор замены изменил исполнение")
	}
	fill.TrdMatchID++
	fill.OrderQty--
	g.Push(fill)
	if nextUpdate(t, updates).CumQty != 3 || c.TWIMEFillConflict() {
		t.Fatal("lost final execution")
	}
	leg := c.twime()
	ack.Price++
	failed := g.Push(ack)
	select {
	case <-leg.sess.Done():
	case <-time.After(time.Second):
		t.Fatal("conflicting replacement did not stop delivery")
	}
	if state := c.TWIMEState(); !errors.Is(state.Err, ErrTWIMEApply) || state.Next != failed ||
		state.Applied != failed-1 || !c.TWIMEFillConflict() || len(updates) != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != 3 {
		t.Fatal("conflicting replacement", state)
	}
}

func TestTWIMEWrongCancelTarget(t *testing.T) {
	g := twimetest.New(t)
	c := newTWIMEClient(t, g, nil)
	tr := c.Trading()
	a, err := tr.CreateOrder(t.Context(), types.CreateOrderRequest{ClientOrderID: "111", Symbol: twSymbol, Side: types.SideBuy, Price: decimal.NewFromInt(100), Quantity: 3})
	if err != nil {
		t.Fatal(err)
	}
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() != twime.TemplateOrderCancelRequest {
			return false
		}
		g.Push(twime.OrderCancelResponse{ClOrdID: twimetest.ClOrdID(f), OrderID: a.OrderID + 1, OrderQty: 3, TradingSessionID: 6543})
		return true
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	b, err := tr.CancelOrder(ctx, types.CancelOrderRequest{OrderID: a.OrderID})
	if err == nil || ctx.Err() != nil || b != nil || !c.TWIMEFillConflict() {
		t.Fatal("подтверждена чужая отмена", b, err)
	}
}

func TestTWIMECancelQuantityFromResponse(t *testing.T) {
	g := twimetest.New(t)
	c := newTWIMEClient(t, g, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tr := c.Trading()
	o, err := tr.CreateOrder(ctx, types.CreateOrderRequest{ClientOrderID: "12", Symbol: twSymbol, Side: types.SideBuy, Price: decimal.NewFromInt(100), Quantity: 1, TimeInForce: types.TimeInForceDay})
	if err != nil {
		t.Fatal(err)
	}
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() != twime.TemplateOrderCancelRequest {
			return false
		}
		g.Push(twime.OrderCancelResponse{ClOrdID: twimetest.ClOrdID(f), OrderID: o.OrderID, OrderQty: 0, TradingSessionID: 6543})
		return true
	})
	ack, err := tr.CancelOrder(ctx, types.CancelOrderRequest{OrderID: o.OrderID, ClientOrderID: "57"})
	if err != nil || ack.Quantity != 1 || ack.TWIMECancelQty != 0 || ack.TWIMECancelID != 57 {
		t.Fatal("количество из кеша выдано за снятое", ack, err)
	}
}

func partialTWIMEOrder(t *testing.T, c *Client, g *twimetest.Gateway) *types.OrderInfo {
	t.Helper()
	req := pipeOrder("41")
	req.Quantity, req.ClOrdLinkID = 10, 17
	updates := c.Trading().WatchOpenOrders(t.Context())
	o, err := c.Trading().CreateOrder(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	nextUpdate(t, updates)
	g.Push(twime.ExecutionSingleReport{ClOrdID: 41, OrderID: o.OrderID, TradingSessionID: o.TradingSessionID,
		ClOrdLinkID: 17, SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 1, LastQty: 4, LastPx: 100000, OrderQty: 6})
	got := nextUpdate(t, updates)
	if got.CumQty != 4 || got.LeavesQty != 6 {
		t.Fatal(got)
	}
	return got
}

func TestTWIMEReplacePartialDefault(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mode      types.TWIMEReplaceMode
		wire      byte
		qty, left int64
	}{
		{"default-keep", "", 0, 0, 6},
		{"default-set", "", 1, 8, 8},
		{"keep", types.TWIMEReplaceKeepLeaves, 0, 0, 6},
		{"set", types.TWIMEReplaceSetLeaves, 1, 8, 8},
		{"total", types.TWIMEReplaceSetTotal, 3, 8, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, g, _ := managedPipe(t, nil)
			o := partialTWIMEOrder(t, c, g)
			got, err := c.Trading().ModifyOrder(t.Context(), types.ModifyOrderRequest{
				OrderID: o.OrderID, ClientOrderID: "42", NewPrice: decimal.NewFromInt(2), NewQuantity: tc.qty, ReplaceMode: tc.mode})
			if err != nil || got.OrderID == o.OrderID || got.CumQty != 4 || got.LeavesQty != tc.left ||
				got.Quantity != 4+tc.left || !got.AvgPx.Equal(o.AvgPx) || c.Account().GetSymbolPosition(twSymbol).Quantity != 4 {
				t.Fatal(got, err)
			}
			frame := g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
			if frame.Body[37] != tc.wire || binary.LittleEndian.Uint32(frame.Body[24:]) != uint32(tc.qty) {
				t.Fatal("wrong wire mode or quantity")
			}
		})
	}
}

func TestTWIMEReplaceUnpriced(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode types.TWIMEReplaceMode
		qty  int64
	}{
		{"keep", types.TWIMEReplaceKeepLeaves, 0},
		{"set", types.TWIMEReplaceSetLeaves, 3},
		{"default-keep", "", 0},
		{"default-set", "", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, g, _ := managedPipe(t, nil)
			tr := c.Trading()
			updates := tr.WatchOpenOrders(t.Context())
			left := max(1, tc.qty)
			g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
				switch f.Template() {
				case twime.TemplateNewOrderSingle:
					g.Push(bindingAck()) // One of two contracts already matched.
				case twime.TemplateOrderReplaceRequest:
					g.Push(twime.OrderReplaceResponse{ClOrdID: twimetest.ClOrdID(f), PrevOrderID: 410, OrderID: 411,
						TradingSessionID: 6543, Price: 200000, OrderQty: uint32(left), Flags: twime.FlagReplace})
				default:
					return false
				}
				return true
			})
			order := pipeOrder("41")
			order.Quantity, order.ClOrdLinkID = 2, 17
			if _, err := tr.CreateOrder(t.Context(), order); err != nil {
				t.Fatal(err)
			}
			g.Expect(twime.TemplateNewOrderSingle, time.Second)
			if got := nextUpdate(t, updates); got.CumQty != 1 || got.LeavesQty != 1 || !got.AvgPx.IsZero() {
				t.Fatal("expected one fill awaiting its execution report", got)
			}
			req := types.ModifyOrderRequest{ClientOrderID: "42", OrigClientOrderID: "41",
				NewPrice: decimal.NewFromInt(2), NewQuantity: tc.qty, ReplaceMode: tc.mode}
			if _, err := tr.ModifyOrder(t.Context(), req); !moex.IsInvalidRequest(err) || len(g.Inbound()) != 0 ||
				c.TWIMEFillConflict() || len(c.TWIMEUncertainIDs()) != 0 {
				t.Fatal("expected local refusal", err, "frames", len(g.Inbound()), "conflict", c.TWIMEFillConflict())
			}
			g.Push(bindingFill())
			if got := nextUpdate(t, updates); got.CumQty != 1 || got.AvgPx.IsZero() {
				t.Fatal("execution did not price the fill", got)
			}
			got, err := tr.ModifyOrder(t.Context(), req)
			if err != nil || got.OrderID != 411 || got.CumQty != 1 || got.LeavesQty != left {
				t.Fatal("retry with the same ID failed", got, err)
			}
			g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
		})
	}
}

func TestTWIMEReplaceUnpricedDuringGuard(t *testing.T) {
	for _, mode := range []twime.ReplaceMode{twime.ReplaceModeDontChangeOrderQty, twime.ReplaceModeChangeOrderQty} {
		c := pipeClient(t, nil, nil)
		c.initTWIMERequestsLocked()
		c.openOrders[410] = &types.OrderInfo{OrderID: 410, LeavesQty: 1}
		c.twimeIntents[42] = twimePending{kind: twimeReqReplace, mode: mode, orderID: 410, securityID: twSecurityID, symbol: twSymbol}
		var grants int
		l := twimeLeg{c: c, guard: func(context.Context, uint16, uint64) bool {
			grants++
			c.twimeOrders[410] = twimeOrderState{unpriced: 1}
			return true
		}}
		if l.authorize(t.Context(), twime.TemplateOrderReplaceRequest, 42) || grants != 1 || c.twimeIntents[42].authorized {
			t.Errorf("mode %d allowed an unpriced target after guard", mode)
		}
	}
}

func TestTWIMEReplaceProfile(t *testing.T) {
	c, g, _ := managedPipe(t, nil)
	o := partialTWIMEOrder(t, c, g)
	req := types.ModifyOrderRequest{ClientOrderID: "42", OrderID: o.OrderID, Symbol: twSymbol, NewPrice: decimal.NewFromInt(2)}
	for _, tc := range []struct {
		mode types.TWIMEReplaceMode
		qty  int64
	}{
		{"2", 6}, {"4", 8}, {"03", 8}, {types.TWIMEReplaceKeepLeaves, 8},
		{types.TWIMEReplaceSetLeaves, 0}, {types.TWIMEReplaceSetTotal, 0},
		{types.TWIMEReplaceSetTotal, -1}, {types.TWIMEReplaceSetTotal, int64(twime.NullUint32)},
	} {
		req.ReplaceMode, req.NewQuantity = tc.mode, tc.qty
		if _, err := c.Trading().ModifyOrder(t.Context(), req); !moex.IsInvalidRequest(err) {
			t.Fatal("accepted invalid mode or quantity", tc, err)
		}
	}
	req.OrderID, req.NewQuantity, req.ReplaceMode = 9999, 8, types.TWIMEReplaceSetTotal
	if _, err := c.Trading().ModifyOrder(t.Context(), req); !moex.IsInvalidRequest(err) || len(g.Inbound()) != 0 {
		t.Fatal("untracked total replacement or invalid request on wire", err)
	}
	root, err := moex.NewClient(moex.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if _, err := NewClient(root).Trading().ModifyOrder(t.Context(), req); !moex.IsInvalidRequest(err) {
		t.Fatal("FIX accepted explicit TWIME mode", err)
	}
	req.OrderID = o.OrderID
	if _, err := c.Trading().ModifyOrder(t.Context(), req); err != nil {
		t.Fatal("invalid request reserved ID", err)
	}
}

func TestTWIMEReplaceTotalExecution(t *testing.T) {
	for _, when := range []string{"before-reply", "immediate", "after-reply"} {
		t.Run(when, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, g, _ := managedPipe(t, confirmReply)
				o := partialTWIMEOrder(t, c, g)
				r := twime.OrderReplaceResponse{ClOrdID: 42, PrevOrderID: o.OrderID, OrderID: 411, Price: 200000,
					TradingSessionID: o.TradingSessionID, ClOrdLinkID: 18, OrderQty: 4, Flags: twime.FlagReplace}
				fill := twime.ExecutionSingleReport{ClOrdID: 42, OrderID: r.OrderID, TradingSessionID: o.TradingSessionID,
					ClOrdLinkID: 18, SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 2, LastQty: 1, LastPx: 200000, OrderQty: 3}
				if when != "after-reply" {
					r.OrderQty = 3
				}
				if when == "before-reply" {
					fill.ClOrdID, fill.ClOrdLinkID, fill.OrderID, fill.OrderQty = 41, 17, o.OrderID, 5
				}
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderReplaceRequest {
						return false
					}
					if when == "before-reply" {
						g.Push(fill)
					}
					g.Push(r)
					return true
				})
				got, err := c.Trading().ModifyOrder(t.Context(), types.ModifyOrderRequest{OrderID: o.OrderID,
					ClientOrderID: "42", ClOrdLinkID: 18, NewPrice: decimal.NewFromInt(2), NewQuantity: 8, ReplaceMode: types.TWIMEReplaceSetTotal})
				if err != nil || got.Quantity != 8 || got.LeavesQty != int64(r.OrderQty) || got.CumQty != 8-got.LeavesQty {
					t.Fatal(got, err)
				}
				g.Push(fill)
				g.Push(r)
				g.Push(fill)
				synctest.Wait()
				orders := c.Trading().GetOpenOrders(twSymbol)
				if len(orders) != 1 || orders[0].Quantity != 8 || orders[0].CumQty != 5 || orders[0].LeavesQty != 3 ||
					!orders[0].AvgPx.Equal(decimal.New(12, -1)) || c.Account().GetSymbolPosition(twSymbol).Quantity != 5 ||
					c.TWIMEState().Err != nil || c.TWIMEFillConflict() {
					t.Fatal("execution counted incorrectly", orders, c.TWIMEState())
				}
			})
		})
	}
}

func TestTWIMEReplaceLatePredecessorFill(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		mode                  types.TWIMEReplaceMode
		request               int64
		ack                   uint32
		total, left, unpriced int64
	}{
		{"total", types.TWIMEReplaceSetTotal, 8, 4, 8, 3, 0},
		{"total-already-counted", types.TWIMEReplaceSetTotal, 8, 3, 8, 3, 0},
		{"keep", types.TWIMEReplaceKeepLeaves, 0, 6, 10, 5, 0},
		{"set", types.TWIMEReplaceSetLeaves, 8, 8, 13, 8, 0},
		{"set-own-match", types.TWIMEReplaceSetLeaves, 8, 7, 13, 7, 1},
		{"filled", types.TWIMEReplaceSetTotal, 5, 1, 5, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, g, _ := managedPipe(t, confirmReply)
				o := partialTWIMEOrder(t, c, g)
				tr := c.Trading()
				ack := twime.OrderReplaceResponse{ClOrdID: 42, PrevOrderID: o.OrderID, OrderID: 411, Price: 200000,
					TradingSessionID: o.TradingSessionID, ClOrdLinkID: 18, OrderQty: tc.ack, Flags: twime.FlagReplace}
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderReplaceRequest {
						return false
					}
					g.Push(ack)
					return true
				})
				got, err := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{OrderID: o.OrderID,
					ClientOrderID: "42", ClOrdLinkID: 18, NewPrice: decimal.NewFromInt(2), NewQuantity: tc.request, ReplaceMode: tc.mode})
				if err != nil || got.OrderID != ack.OrderID || got.LeavesQty != int64(tc.ack) {
					t.Fatal(got, err)
				}
				synctest.Wait()
				updates := tr.WatchOpenOrders(t.Context())
				fill := twime.ExecutionSingleReport{ClOrdID: 41, OrderID: o.OrderID, TradingSessionID: o.TradingSessionID,
					ClOrdLinkID: 17, SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 2, LastQty: 1, LastPx: 200000, OrderQty: 5}
				g.Push(fill)
				g.Push(fill)
				synctest.Wait()
				if pos := c.Account().GetSymbolPosition(twSymbol); pos.Quantity != 5 || c.TWIMEState().Err != nil || c.TWIMEFillConflict() {
					t.Fatal("late execution", pos, c.TWIMEState())
				}
				open := tr.GetOpenOrders(twSymbol)
				if tc.left == 0 {
					if len(open) != 0 || len(c.workingTWIME) != 0 {
						t.Fatal("filled successor still working", open)
					}
				} else if len(open) != 1 || open[0].OrderID != ack.OrderID || open[0].Quantity != tc.total ||
					open[0].LeavesQty != tc.left || open[0].CumQty != 5+tc.unpriced || !open[0].AvgPx.Equal(decimal.New(12, -1)) {
					t.Fatalf("successor after late fill: %+v", c.openOrders[ack.OrderID])
				}
				if len(updates) != 2 {
					t.Fatal("expected one update per order", len(updates))
				}
				old, next := <-updates, <-updates
				if old.OrderID != o.OrderID || old.Status != types.OrdStatusCanceled || old.LeavesQty != 0 || old.CumQty != 5 ||
					next.OrderID != ack.OrderID || next.Quantity != tc.total || next.CumQty != 5+tc.unpriced || next.LeavesQty != tc.left ||
					!next.AvgPx.Equal(old.AvgPx) || c.twimeOrders[next.OrderID].unpriced != tc.unpriced ||
					(tc.left == 0 && next.Status != types.OrdStatusFilled) || (tc.left > 0 && next.Status != types.OrdStatusPartiallyFilled) {
					t.Fatal("inconsistent order updates", old, next)
				}
				if tc.left == 0 {
					fill.TrdMatchID++
					fill.OrderQty--
					g.Push(fill)
					synctest.Wait()
					if !errors.Is(c.TWIMEState().Err, ErrTWIMEApply) || len(updates) != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != 5 {
						t.Fatal("execution exceeded the replacement total", c.TWIMEState())
					}
				}
			})
		})
	}
}

func TestTWIMEReplaceLateExternalFillChain(t *testing.T) {
	for _, lateAck := range []bool{false, true} {
		t.Run(strconv.FormatBool(lateAck), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, g, _ := managedPipe(t, nil)
				tr := c.Trading()
				// The first order was placed outside the client. Set a new remainder,
				// then keep it across a second replacement.
				first, err := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{ClientOrderID: "42", Symbol: twSymbol,
					OrderID: 410, NewPrice: decimal.NewFromInt(2), NewQuantity: 3, ReplaceMode: types.TWIMEReplaceSetLeaves})
				if err != nil {
					t.Fatal(err)
				}
				last, err := tr.ModifyOrder(t.Context(), types.ModifyOrderRequest{ClientOrderID: "43",
					OrderID: first.OrderID, NewPrice: decimal.NewFromInt(3), ReplaceMode: types.TWIMEReplaceKeepLeaves})
				if err != nil {
					t.Fatal(err)
				}
				if lateAck {
					ack := bindingAck()
					ack.Side, ack.OrderQty = twime.SideSell, 7
					g.Push(ack)
				}
				fill := bindingFill()
				fill.Side, fill.LastQty, fill.OrderQty = twime.SideSell, 2, 5
				g.Push(fill)
				synctest.Wait()
				open := tr.GetOpenOrders(twSymbol)
				if len(open) != 1 || open[0].OrderID != last.OrderID || open[0].Side != types.SideSell ||
					open[0].Quantity != 5 || open[0].CumQty != 2 || open[0].LeavesQty != 3 ||
					c.openOrders[first.OrderID].Status != types.OrdStatusCanceled || c.Account().GetSymbolPosition(twSymbol).Quantity != -2 {
					t.Fatal("late external fill", open, c.TWIMEState())
				}
			})
		})
	}
}

func TestTWIMELateFillGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, g, _ := managedPipe(t, confirmReply)
		o := partialTWIMEOrder(t, c, g)
		g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() != twime.TemplateOrderReplaceRequest {
				return false
			}
			ack := twime.OrderReplaceResponse{ClOrdID: twimetest.ClOrdID(f), TradingSessionID: o.TradingSessionID,
				PrevOrderID: o.OrderID, OrderID: o.OrderID + 1, Price: 200000, OrderQty: 3, Flags: twime.FlagReplace}
			if ack.ClOrdID == 43 {
				ack.PrevOrderID++
				ack.OrderID++
				ack.OrderQty = 2
			}
			g.Push(ack)
			return true
		})
		req := types.ModifyOrderRequest{ClientOrderID: "42", OrderID: o.OrderID, NewPrice: decimal.NewFromInt(2),
			NewQuantity: 8, ReplaceMode: types.TWIMEReplaceSetTotal}
		next, err := c.Trading().ModifyOrder(t.Context(), req)
		if err != nil || next.LeavesQty != 3 || next.CumQty != 5 {
			t.Fatal(next, err)
		}
		g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
		fill := bindingFill()
		fill.OrderQty = 4 // Two contracts left the old book, only one has a report.
		g.Push(fill)
		synctest.Wait()
		req.OrderID, req.ClientOrderID = next.OrderID, "43"
		if _, err := c.Trading().ModifyOrder(t.Context(), req); !moex.IsInvalidRequest(err) || len(g.Inbound()) != 0 {
			t.Fatal("total replacement passed a predecessor gap", err)
		}
		fill.TrdMatchID++
		g.Push(fill)
		synctest.Wait()
		got, err := c.Trading().ModifyOrder(t.Context(), req)
		if err != nil || got.CumQty != 6 || got.LeavesQty != 2 || c.Account().GetSymbolPosition(twSymbol).Quantity != 6 {
			t.Fatal("missing execution did not restore the chain", got, err)
		}
	})
}

func TestTWIMELateFillOriginalAckGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, g, _ := managedPipe(t, nil)
		g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() != twime.TemplateNewOrderSingle {
				return false
			}
			first := bindingFill()
			first.LastQty, first.OrderQty = 4, 6
			g.Push(first)
			return true
		})
		req := pipeOrder("41")
		req.Quantity, req.ClOrdLinkID = 10, 17
		o, err := c.Trading().CreateOrder(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"42", "43"} {
			o, err = c.Trading().ModifyOrder(t.Context(), types.ModifyOrderRequest{ClientOrderID: id,
				OrderID: o.OrderID, NewPrice: decimal.NewFromInt(2), NewQuantity: 8, ReplaceMode: types.TWIMEReplaceSetLeaves})
			if err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if !c.twimeOrders[o.OrderID].canSetTotal(o) {
			t.Fatal("expected a complete chain before the original acknowledgement")
		}
		ack := bindingAck()
		ack.OrderQty = 5
		g.Push(ack)
		synctest.Wait()
		if c.twimeOrders[o.OrderID].canSetTotal(c.openOrders[o.OrderID]) {
			t.Fatal("original acknowledgement revealed a missing fill")
		}
		missing := bindingFill()
		missing.TrdMatchID++
		missing.OrderQty = 5
		g.Push(missing)
		synctest.Wait()
		last := c.openOrders[o.OrderID]
		if !c.twimeOrders[o.OrderID].canSetTotal(last) || last.CumQty != 5 || last.LeavesQty != 8 ||
			c.Account().GetSymbolPosition(twSymbol).Quantity != 5 {
			t.Fatal("missing fill did not restore the last successor", last, c.TWIMEState())
		}
	})
}

func TestTWIMELateFillCanceledSuccessor(t *testing.T) {
	for _, tc := range []struct {
		name    string
		id      uint64
		removed uint32
	}{
		{"addressed", 43, 4},
		{"unsolicited", twime.NullUint64, 4},
		{"room-for-fill", 43, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls int
				c, g, _ := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
					calls++
					return a.SeqNo, nil
				})
				o := partialTWIMEOrder(t, c, g)
				next, err := c.Trading().ModifyOrder(t.Context(), types.ModifyOrderRequest{OrderID: o.OrderID,
					ClientOrderID: "42", NewPrice: decimal.NewFromInt(2), NewQuantity: 8, ReplaceMode: types.TWIMEReplaceSetTotal})
				if err != nil || next.LeavesQty != 4 {
					t.Fatal(next, err)
				}
				g.Push(twime.OrderCancelResponse{ClOrdID: tc.id, OrderID: next.OrderID, OrderQty: tc.removed,
					TradingSessionID: next.TradingSessionID, Flags: twime.FlagCancel})
				synctest.Wait()
				if calls != 4 || c.openOrders[next.OrderID].Status != types.OrdStatusCanceled {
					t.Fatal("cancel not committed", c.TWIMEState())
				}
				fill := bindingFill()
				fill.OrderQty = 5
				seq := g.Push(fill)
				synctest.Wait()
				state, pos := c.TWIMEState(), c.Account().GetSymbolPosition(twSymbol)
				got := c.openOrders[next.OrderID]
				if tc.removed == 4 {
					if !errors.Is(state.Err, ErrTWIMEApply) || state.Next != seq || calls != 4 || pos.Quantity != 4 || got.CumQty != 4 {
						t.Fatal("fill consumed canceled contracts", calls, state, pos, got)
					}
				} else if state.Err != nil || calls != 5 || pos.Quantity != 5 || got.CumQty != 5 ||
					got.Status != types.OrdStatusCanceled || got.TWIMECancelQty != 3 || got.Quantity != 8 {
					t.Fatal("compatible fill rejected", calls, state, pos, got)
				}
			})
		})
	}
}

func TestTWIMELateFillChainSide(t *testing.T) {
	for _, order := range []string{"ack-first", "fill-first", "matching", "wrong-link"} {
		t.Run(order, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls int
				c, g, _ := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
					calls++
					return a.SeqNo, nil
				})
				first, err := c.Trading().ModifyOrder(t.Context(), types.ModifyOrderRequest{ClientOrderID: "42",
					Symbol: twSymbol, OrderID: 410, NewPrice: decimal.NewFromInt(2), NewQuantity: 3})
				if err != nil {
					t.Fatal(err)
				}
				last, err := c.Trading().ModifyOrder(t.Context(), types.ModifyOrderRequest{ClientOrderID: "43",
					OrderID: first.OrderID, NewPrice: decimal.NewFromInt(3)})
				if err != nil {
					t.Fatal(err)
				}
				ack := bindingAck()
				ack.Side = twime.SideSell
				fill := bindingFill()
				fill.ClOrdID, fill.OrderID, fill.ClOrdLinkID, fill.OrderQty = twime.NullUint64, last.OrderID, 0, 2
				if order == "matching" || order == "wrong-link" {
					fill.Side = twime.SideSell
				}
				if order == "wrong-link" {
					fill.ClOrdLinkID = 19
				}
				var seq uint64
				wantSide, wantPosition := types.SideSell, int64(0)
				if order == "fill-first" {
					g.Push(fill)
					seq = g.Push(ack)
					wantSide, wantPosition = types.SideBuy, 1
				} else {
					g.Push(ack)
					seq = g.Push(fill)
				}
				synctest.Wait()
				state, pos := c.TWIMEState(), c.Account().GetSymbolPosition(twSymbol)
				if order == "matching" {
					if state.Err != nil || calls != 4 || pos.Quantity != -1 {
						t.Fatal("consistent side rejected", calls, state, pos)
					}
				} else if !errors.Is(state.Err, ErrTWIMEApply) || state.Next != seq || calls != 3 || pos.Quantity != wantPosition {
					t.Fatal("conflict reached owner or position", calls, state, pos)
				}
				for _, id := range []int64{ack.OrderID, first.OrderID, last.OrderID} {
					if got := c.openOrders[id]; got.Side != wantSide {
						t.Fatal("inconsistent chain side", got)
					}
				}
			})
		})
	}
}

func TestTWIMEReplaceSuccessorFillBeforeReply(t *testing.T) {
	for _, tc := range []struct {
		name        string
		mode        types.TWIMEReplaceMode
		qty         int64
		left, reply uint32
		cum         int64
	}{
		{"total", types.TWIMEReplaceSetTotal, 8, 3, 3, 5},
		{"total-stale", types.TWIMEReplaceSetTotal, 8, 3, 4, 5},
		{"total-interleaved", types.TWIMEReplaceSetTotal, 8, 2, 2, 6},
		{"total-null-client", types.TWIMEReplaceSetTotal, 8, 2, 2, 6},
		{"keep", types.TWIMEReplaceKeepLeaves, 0, 5, 6, 5},
		{"set", types.TWIMEReplaceSetLeaves, 8, 7, 7, 5},
		{"filled", types.TWIMEReplaceSetLeaves, 1, 0, 1, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, g, _ := managedPipe(t, confirmReply)
				o := partialTWIMEOrder(t, c, g)
				ack := twime.OrderReplaceResponse{ClOrdID: 42, PrevOrderID: o.OrderID, OrderID: 411, Price: 200000,
					TradingSessionID: o.TradingSessionID, ClOrdLinkID: 18, OrderQty: tc.reply, Flags: twime.FlagReplace}
				fill := twime.ExecutionSingleReport{ClOrdID: 42, OrderID: ack.OrderID, TradingSessionID: o.TradingSessionID,
					ClOrdLinkID: 18, SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 2, LastQty: 1, LastPx: 200000, OrderQty: tc.left}
				if tc.name == "total-null-client" {
					fill.OrderQty++
				}
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderReplaceRequest {
						return false
					}
					g.Push(fill)
					g.Push(fill)
					if tc.name == "total-interleaved" {
						g.Push(twime.ExecutionSingleReport{ClOrdID: 41, OrderID: o.OrderID, TradingSessionID: o.TradingSessionID,
							ClOrdLinkID: 17, SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 3, LastQty: 1, LastPx: 100000, OrderQty: 5})
					} else if tc.name == "total-null-client" {
						next := fill
						next.ClOrdID, next.TrdMatchID, next.LastPx, next.OrderQty = twime.NullUint64, 3, 100000, tc.left
						g.Push(next)
					}
					g.Push(ack)
					return true
				})
				got, err := c.Trading().ModifyOrder(t.Context(), types.ModifyOrderRequest{OrderID: o.OrderID,
					ClientOrderID: "42", ClOrdLinkID: 18, NewPrice: decimal.NewFromInt(2), NewQuantity: tc.qty, ReplaceMode: tc.mode})
				status := types.OrdStatusPartiallyFilled
				if tc.left == 0 {
					status = types.OrdStatusFilled
				}
				// One contract at 2, all other contracts at 1.
				avg := decimal.NewFromInt(tc.cum + 1).Div(decimal.NewFromInt(tc.cum))
				if err != nil || got.OrderID != ack.OrderID || got.ClientOrderID != "42" || got.Status != status ||
					got.Quantity != tc.cum+int64(tc.left) || got.CumQty != tc.cum || got.LeavesQty != int64(tc.left) || !got.AvgPx.Equal(avg) {
					t.Fatal("wrong successor", got, err, c.TWIMEState().Err)
				}
				g.Push(fill)
				g.Push(ack)
				synctest.Wait()
				if tc.name == "total-null-client" {
					next, ok := c.TWIMEExecution(o.TradingSessionID, twSecurityID, ack.OrderID, 3)
					if !ok || next.ClientID != twime.NullUint64 {
						t.Fatal("wire client ID changed", next)
					}
				}
				exec, ok := c.TWIMEExecution(o.TradingSessionID, twSecurityID, ack.OrderID, fill.TrdMatchID)
				orders := c.Trading().GetOpenOrders(twSymbol)
				if !ok || exec.ClientID != 42 || c.Account().GetSymbolPosition(twSymbol).Quantity != tc.cum ||
					c.openOrders[o.OrderID].Status != types.OrdStatusCanceled || c.twimeOrders[ack.OrderID].unpriced != 0 ||
					(tc.left == 0 && len(orders) != 0) || (tc.left > 0 && (len(orders) != 1 || orders[0].OrderID != ack.OrderID)) ||
					c.TWIMEState().Err != nil || c.TWIMEFillConflict() {
					t.Fatal("wrong state after replay", exec, orders, c.TWIMEState())
				}
			})
		})
	}
}

func TestTWIMEReplaceSuccessorConflict(t *testing.T) {
	for _, conflict := range []string{"previous-order", "excess", "different-successor", "cumulative-excess", "cumulative-excess-null-client", "predecessor-excess"} {
		t.Run(conflict, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, g, _ := managedPipe(t, nil)
				o := partialTWIMEOrder(t, c, g)
				fill := twime.ExecutionSingleReport{ClOrdID: 42, OrderID: 411, TradingSessionID: o.TradingSessionID,
					ClOrdLinkID: 18, SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 2, LastQty: 1, LastPx: 200000, OrderQty: 3}
				wantPosition, wantLeaves := int64(4), int64(6)
				switch conflict {
				case "previous-order":
					fill.OrderID = o.OrderID
				case "excess":
					fill.OrderQty++
				case "different-successor":
					wantPosition++
				case "predecessor-excess":
					fill.LastQty, fill.OrderQty = 4, 0
					wantPosition = 8
				case "cumulative-excess", "cumulative-excess-null-client":
					fill.OrderQty = 2
					wantPosition, wantLeaves = 6, 5
				}
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderReplaceRequest {
						return false
					}
					g.Push(fill)
					if conflict == "different-successor" {
						g.Push(twime.OrderReplaceResponse{ClOrdID: 42, PrevOrderID: o.OrderID, OrderID: 412, Price: 200000,
							TradingSessionID: o.TradingSessionID, ClOrdLinkID: 18, OrderQty: 3, Flags: twime.FlagReplace})
					} else if conflict == "cumulative-excess" || conflict == "cumulative-excess-null-client" || conflict == "predecessor-excess" {
						g.Push(twime.ExecutionSingleReport{ClOrdID: 41, OrderID: o.OrderID, TradingSessionID: o.TradingSessionID,
							ClOrdLinkID: 17, SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 3, LastQty: 1, LastPx: 100000, OrderQty: 5})
						if conflict == "predecessor-excess" {
							return true
						}
						fill.TrdMatchID, fill.LastQty, fill.OrderQty = 4, 3, 0
						if conflict == "cumulative-excess-null-client" {
							fill.ClOrdID = twime.NullUint64
						}
						g.Push(fill)
					}
					return true
				})
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				got, err := c.Trading().ModifyOrder(ctx, types.ModifyOrderRequest{OrderID: o.OrderID,
					ClientOrderID: "42", ClOrdLinkID: 18, NewPrice: decimal.NewFromInt(2), NewQuantity: 8, ReplaceMode: types.TWIMEReplaceSetTotal})
				synctest.Wait()
				if got != nil || !moex.IsProtocol(err) || !c.TWIMEFillConflict() || c.openOrders[o.OrderID].LeavesQty != wantLeaves ||
					c.Account().GetSymbolPosition(twSymbol).Quantity != wantPosition || c.openOrders[412] != nil {
					t.Fatal("invalid successor accepted", got, err, c.Account().GetSymbolPosition(twSymbol).Quantity, c.TWIMEState())
				}
			})
		})
	}
}

func TestTWIMEReplaceCompetingSuccessors(t *testing.T) {
	for _, second := range []string{"execution", "reply"} {
		t.Run(second, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, g, _ := managedPipe(t, confirmReply)
				o := partialTWIMEOrder(t, c, g)
				g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
					return f.Template() == twime.TemplateOrderReplaceRequest
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 2)
				for _, id := range []string{"42", "43"} {
					go func() {
						_, err := c.Trading().ModifyOrder(ctx, types.ModifyOrderRequest{OrderID: o.OrderID, ClientOrderID: id,
							NewPrice: decimal.NewFromInt(2), NewQuantity: 4})
						done <- err
					}()
					g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
				}
				fill := twime.ExecutionSingleReport{ClOrdID: 42, OrderID: 411, TradingSessionID: o.TradingSessionID,
					SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 2, LastQty: 1, LastPx: 200000, OrderQty: 3}
				g.Push(fill)
				if second == "execution" {
					fill.ClOrdID, fill.OrderID, fill.TrdMatchID = 43, 412, 3
					g.Push(fill)
				} else {
					g.Push(twime.OrderReplaceResponse{ClOrdID: 43, PrevOrderID: o.OrderID, OrderID: 412,
						TradingSessionID: o.TradingSessionID, Price: 200000, OrderQty: 4, Flags: twime.FlagReplace})
				}
				synctest.Wait()
				cancel()
				firstErr, secondErr := <-done, <-done
				state := c.TWIMEState()
				pos := c.Account().GetSymbolPosition(twSymbol).Quantity
				if !errors.Is(state.Err, ErrTWIMEApply) || state.Applied != 3 || pos != 5 || c.openOrders[412] != nil ||
					c.clOrdToOrder["42"] != 411 || c.clOrdToOrder["43"] != 0 || firstErr == nil || secondErr == nil {
					t.Fatal("competing successor accepted", pos, state, firstErr, secondErr)
				}
			})
		})
	}
}

func TestTWIMEReplaceCanceledSuccessor(t *testing.T) {
	for _, tc := range []struct {
		name  string
		id    uint64
		flags twime.Flags
		left  uint32
	}{
		{"addressed", 43, twime.FlagCancel, 2},
		{"unsolicited", twime.NullUint64, twime.FlagCOD, 2},
		{"mass", twime.NullUint64, twime.FlagMassCancel, 2},
		{"matching", 43, twime.FlagCancel, 3},
		{"stale", 43, twime.FlagCancel, 4},
		{"excess-before", 43, twime.FlagCancel, 3},
		{"excess-after", 43, twime.FlagCancel, 3},
		{"valid-late", 43, twime.FlagCancel, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, g, _ := managedPipe(t, nil)
				o := partialTWIMEOrder(t, c, g)
				late := twime.ExecutionSingleReport{ClOrdID: 42, OrderID: 411, TradingSessionID: o.TradingSessionID,
					SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 3, LastQty: 1, LastPx: 200000}
				canceled := uint32(3)
				if tc.name == "valid-late" {
					canceled, late.OrderQty = 2, 2
				}
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderReplaceRequest {
						return false
					}
					g.Push(twime.ExecutionSingleReport{ClOrdID: 42, OrderID: 411, TradingSessionID: o.TradingSessionID,
						SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 2, LastQty: 1, LastPx: 200000, OrderQty: 3})
					g.Push(twime.OrderCancelResponse{ClOrdID: tc.id, OrderID: 411, TradingSessionID: o.TradingSessionID,
						OrderQty: canceled, Flags: tc.flags})
					if tc.name == "excess-before" {
						g.Push(late)
					}
					g.Push(twime.OrderReplaceResponse{ClOrdID: 42, PrevOrderID: o.OrderID, OrderID: 411,
						TradingSessionID: o.TradingSessionID, Price: 200000, OrderQty: tc.left, Flags: twime.FlagReplace})
					return true
				})
				got, err := c.Trading().ModifyOrder(t.Context(), types.ModifyOrderRequest{OrderID: o.OrderID,
					ClientOrderID: "42", NewPrice: decimal.NewFromInt(2), NewQuantity: 4})
				if tc.name == "excess-after" || tc.name == "valid-late" {
					g.Push(late)
				}
				synctest.Wait()
				pos := c.Account().GetSymbolPosition(twSymbol).Quantity
				if tc.name == "valid-late" {
					if err != nil || pos != 6 || c.openOrders[411].CumQty != 6 || c.openOrders[411].Status != types.OrdStatusCanceled || c.TWIMEFillConflict() {
						t.Fatal("valid late fill lost", pos, err, c.TWIMEState())
					}
					return
				}
				if pos != 5 || c.openOrders[411].Status != types.OrdStatusCanceled {
					t.Fatal("wrong position or cancellation", pos, c.TWIMEState())
				}
				if tc.name == "excess-after" {
					if err != nil || !c.TWIMEFillConflict() || c.TWIMEState().Applied != 5 || c.openOrders[411].CumQty != 5 {
						t.Fatal("excess late fill accepted", err, c.TWIMEState())
					}
				} else if tc.left < 3 || tc.name == "excess-before" {
					if got != nil || !moex.IsProtocol(err) || !c.TWIMEFillConflict() || c.TWIMEState().Applied != 4 ||
						c.openOrders[o.OrderID].LeavesQty != 6 || c.openOrders[411].CumQty != 1 {
						t.Fatal("replacement contradicts cancellation", got, err, c.TWIMEState())
					}
				} else if err != nil || got.Status != types.OrdStatusCanceled || got.Quantity != 8 || got.CumQty != 5 ||
					got.LeavesQty != 0 || got.TWIMECancelQty != 3 || c.TWIMEFillConflict() {
					t.Fatal("valid cancellation lost", got, err)
				}
			})
		})
	}
}

func TestTWIMEReplaceInterleavedChain(t *testing.T) {
	for _, name := range []string{"matching", "excess", "external-side", "external-link"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls int
				c, g, _ := managedPipe(t, func(a TWIMEApplication) (uint64, error) {
					calls++
					return a.SeqNo, nil
				})
				req := types.ModifyOrderRequest{ClientOrderID: "42", Symbol: twSymbol, OrderID: 410,
					NewPrice: decimal.NewFromInt(2), NewQuantity: 3, ReplaceMode: types.TWIMEReplaceSetLeaves}
				if name == "matching" || name == "excess" {
					o := partialTWIMEOrder(t, c, g)
					req.OrderID, req.NewQuantity, req.ReplaceMode = o.OrderID, 8, types.TWIMEReplaceSetTotal
				}
				middle, err := c.Trading().ModifyOrder(t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
				// The last order trades before its reply. A late report on the
				// first order must respect this binding through the middle order.
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderReplaceRequest {
						return false
					}
					early := bindingFill()
					early.ClOrdID, early.OrderID, early.ClOrdLinkID = 43, 412, 0
					g.Push(early)
					reply := twime.OrderReplaceResponse{ClOrdID: 43, PrevOrderID: middle.OrderID, OrderID: 412,
						TradingSessionID: middle.TradingSessionID, Price: 200000, OrderQty: 1, Flags: twime.FlagReplace}
					if name == "external-link" {
						g.Push(reply)
						early.TrdMatchID++
						early.ClOrdID, early.ClOrdLinkID, early.OrderQty = twime.NullUint64, 19, 0
						g.Push(early)
						return true
					}
					if name == "external-side" {
						ack := bindingAck()
						ack.Side = twime.SideSell
						g.Push(ack)
						return true
					}
					late := bindingFill()
					late.OrderQty = 5
					if name == "excess" {
						late.LastQty, late.OrderQty = 2, 4
					}
					g.Push(late)
					g.Push(reply)
					return true
				})
				req.ClientOrderID, req.OrderID, req.NewQuantity = "43", middle.OrderID, 7
				if name == "external-link" {
					req.NewQuantity = 2
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				last, err := c.Trading().ModifyOrder(ctx, req)
				synctest.Wait()
				state, pos := c.TWIMEState(), c.Account().GetSymbolPosition(twSymbol)
				switch name {
				case "matching":
					if err != nil || calls != 6 || pos.Quantity != 6 || last.CumQty != 6 || last.LeavesQty != 1 ||
						!c.twimeOrders[last.OrderID].canSetTotal(last) {
						t.Fatal("late execution not joined once", calls, pos, last, err, state)
					}
				case "excess":
					if !errors.Is(state.Err, ErrTWIMEApply) || calls != 4 || pos.Quantity != 5 ||
						c.openOrders[middle.OrderID].CumQty != 4 || c.openOrders[412].CumQty != 1 {
						t.Fatal("late execution exceeded pending total", calls, pos, state)
					}
				case "external-side":
					if !errors.Is(state.Err, ErrTWIMEApply) || calls != 2 || pos.Quantity != 1 ||
						c.openOrders[410].Side != types.SideBuy || c.openOrders[middle.OrderID].Side != types.SideBuy {
						t.Fatal("late acknowledgement contradicted early execution", calls, pos, state)
					}
				case "external-link":
					if !errors.Is(state.Err, ErrTWIMEApply) || calls != 3 || pos.Quantity != 1 ||
						c.openOrders[412].ClOrdLinkID != 0 || c.openOrders[412].CumQty != 1 {
						t.Fatal("successor lost its zero link", calls, pos, state)
					}
				}
			})
		})
	}
}

func TestTWIMEReplaceCancelBinding(t *testing.T) {
	for _, test := range []string{"null", "zero", "wrong-id", "order", "session", "link", "quantity", "cod", "mass", "keep", "set", "not-reached", "unexpected-7018", "excess-7018"} {
		t.Run(test, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, g, _ := managedPipe(t, nil)
				o := partialTWIMEOrder(t, c, g)
				req := types.ModifyOrderRequest{OrderID: o.OrderID, ClientOrderID: "42", ClOrdLinkID: 18,
					NewPrice: decimal.NewFromInt(2), NewQuantity: 4, ReplaceMode: types.TWIMEReplaceSetTotal}
				r := twime.OrderCancelResponse{ClOrdID: 42, OrderID: o.OrderID, TradingSessionID: o.TradingSessionID,
					ClOrdLinkID: 17, OrderQty: 6, Flags: twime.FlagCancel}
				switch test {
				case "null":
					r.ClOrdID = twime.NullUint64
				case "zero":
					r.ClOrdID = 0
				case "wrong-id":
					r.ClOrdID = 43
				case "order":
					r.OrderID++
				case "session":
					r.TradingSessionID++
				case "link":
					r.ClOrdLinkID++
				case "quantity":
					r.OrderQty--
				case "cod":
					r.Flags |= twime.FlagCOD
				case "mass":
					r.Flags |= twime.FlagMassCancel
				case "keep":
					req.ReplaceMode, req.NewQuantity = types.TWIMEReplaceKeepLeaves, 0
				case "set":
					req.ReplaceMode = types.TWIMEReplaceSetLeaves
				case "not-reached", "excess-7018":
					req.NewQuantity = 8
				}
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderReplaceRequest {
						return false
					}
					if test == "unexpected-7018" || test == "excess-7018" {
						var left uint32
						if test == "excess-7018" {
							left = 5
						}
						g.Push(twime.OrderReplaceResponse{ClOrdID: 42, PrevOrderID: o.OrderID, OrderID: 411, TradingSessionID: o.TradingSessionID,
							Price: 200000, ClOrdLinkID: 18, OrderQty: left})
					} else {
						g.Push(r)
					}
					return true
				})
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				got, err := c.Trading().ModifyOrder(ctx, req)
				synctest.Wait()
				if got != nil || !slices.Equal(c.TWIMEUncertainIDs(), []uint64{42}) || c.Account().GetSymbolPosition(twSymbol).Quantity != 4 {
					t.Fatal("false confirmation", got, err)
				}
				if test == "null" || test == "wrong-id" || test == "zero" {
					old := c.openOrders[o.OrderID]
					wantErr := context.DeadlineExceeded
					if test == "zero" {
						wantErr = ErrTWIMEApply
						if state := c.TWIMEState(); state.Applied != 2 || state.Next != 3 || !moex.IsProtocol(err) {
							t.Fatal("invalid cancel acknowledged", state, err)
						}
					}
					if !errors.Is(err, wantErr) || c.twimeIntents[42].kind != twimeReqReplace ||
						old.TWIMECancelID == 42 || c.TWIMEFillConflict() != (test == "zero") {
						t.Fatal("unrelated response consumed intent", err)
					}
					if test == "null" && (old.Status != types.OrdStatusCanceled || old.TWIMECancelID != 0 || old.TWIMECancelQty != 0) {
						t.Fatal("unsolicited cancel bound to request", old)
					}
				} else if !moex.IsProtocol(err) || !c.TWIMEFillConflict() || c.openOrders[o.OrderID].LeavesQty != 6 {
					t.Fatal("invalid replacement accepted", err)
				}
			})
		})
	}
}

func TestTWIMEReplaceTargetReachedDuringSend(t *testing.T) {
	c, g, _ := managedPipe(t, confirmReply)
	o := partialTWIMEOrder(t, c, g)
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() != twime.TemplateOrderReplaceRequest {
			return false
		}
		g.Push(twime.ExecutionSingleReport{ClOrdID: 41, OrderID: o.OrderID, TradingSessionID: o.TradingSessionID,
			ClOrdLinkID: 17, SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 2, LastQty: 1, LastPx: 100000, OrderQty: 5})
		// Let the gateway resolve the target against the updated remainder.
		return false
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	got, err := c.Trading().ModifyOrder(ctx, types.ModifyOrderRequest{ClientOrderID: "42", ClOrdLinkID: 18, OrderID: o.OrderID,
		NewPrice: decimal.NewFromInt(2), NewQuantity: 5, ReplaceMode: types.TWIMEReplaceSetTotal})
	if err != nil || got.Status != types.OrdStatusCanceled || got.TWIMECancelID != 42 || got.TWIMECancelQty != 5 ||
		got.CumQty != 5 || got.LeavesQty != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != 5 {
		t.Fatal(got, err)
	}
}

func TestTWIMEReplaceTotalRequiresCompleteChain(t *testing.T) {
	c, g, _ := managedPipe(t, nil)
	o := partialTWIMEOrder(t, c, g)
	updates := c.Trading().WatchOpenOrders(t.Context())
	// Only one of the two contracts missing from the remainder was reported.
	g.Push(twime.ExecutionSingleReport{ClOrdID: 41, OrderID: o.OrderID, TradingSessionID: o.TradingSessionID,
		ClOrdLinkID: 17, SecurityID: twSecurityID, Side: twime.SideBuy, TrdMatchID: 2, LastQty: 1, LastPx: 100000, OrderQty: 4})
	if got := nextUpdate(t, updates); got.CumQty != 5 || got.LeavesQty != 4 {
		t.Fatal(got)
	}
	req := types.ModifyOrderRequest{ClientOrderID: "42", OrderID: o.OrderID, NewPrice: decimal.NewFromInt(2),
		NewQuantity: 8, ReplaceMode: types.TWIMEReplaceSetTotal}
	if _, err := c.Trading().ModifyOrder(t.Context(), req); !moex.IsInvalidRequest(err) {
		t.Fatal("incomplete chain", err)
	}
	req.ReplaceMode = types.TWIMEReplaceSetLeaves
	successor, err := c.Trading().ModifyOrder(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
	req.OrderID, req.ClientOrderID, req.ReplaceMode = successor.OrderID, "43", types.TWIMEReplaceSetTotal
	if _, err := c.Trading().ModifyOrder(t.Context(), req); !moex.IsInvalidRequest(err) || len(g.Inbound()) != 0 {
		t.Fatal("replacement hid an execution gap", err)
	}
}

func TestTWIMEReplaceCancelReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, g, _ := managedPipe(t, nil)
		o := partialTWIMEOrder(t, c, g)
		got, err := c.Trading().ModifyOrder(t.Context(), types.ModifyOrderRequest{ClientOrderID: "42", OrderID: o.OrderID,
			NewPrice: decimal.NewFromInt(2), NewQuantity: 4, ReplaceMode: types.TWIMEReplaceSetTotal})
		if err != nil || got.TWIMECancelID != 42 || got.TWIMECancelQty != 6 || got.ClientOrderID != "41" {
			t.Fatal("missing cancel acknowledgement", got, err)
		}
		g.Push(twime.OrderCancelResponse{ClOrdID: 43, OrderID: o.OrderID, TradingSessionID: o.TradingSessionID,
			ClOrdLinkID: 17, OrderQty: 6, Flags: twime.FlagCancel})
		synctest.Wait()
		if !c.TWIMEFillConflict() || c.openOrders[o.OrderID].TWIMECancelID != 42 {
			t.Fatal("second request claimed the same cancellation")
		}
	})
}

func TestTWIMEReplaceTotalAtWrite(t *testing.T) {
	for _, test := range []string{"queued", "guard", "no-guard", "complete"} {
		t.Run(test, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				entered, resume := make(chan struct{}), make(chan struct{})
				var grants int
				var guard TWIMESendGuard
				if test != "no-guard" {
					guard = func(_ context.Context, template uint16, _ uint64) bool {
						if template == twime.TemplateOrderReplaceRequest {
							grants++
							if test == "guard" {
								close(entered)
								<-resume
							}
						}
						return true
					}
				}
				c := pipeClient(t, nil, guard)
				c.cfg.TWIME.TradingRate = 1
				g, conn := twimetest.NewPipe(t)
				l := connectPipe(t, c, g, conn)
				o := partialTWIMEOrder(t, c, g)
				done := make(chan error, 1)
				go func() {
					_, err := c.Trading().ModifyOrder(t.Context(), types.ModifyOrderRequest{OrderID: o.OrderID, ClientOrderID: "42",
						NewPrice: decimal.NewFromInt(2), NewQuantity: 8, ReplaceMode: types.TWIMEReplaceSetTotal})
					done <- err
				}()
				synctest.Wait()
				if len(done) != 0 || c.TWIMEState().Waits == 0 {
					t.Fatal("replacement did not wait for budget")
				}
				if test == "guard" {
					<-entered
				}
				fill := bindingFill()
				fill.OrderQty = 4
				if test == "complete" {
					fill.OrderQty = 5
				}
				updates := c.Trading().WatchOpenOrders(t.Context())
				g.Push(fill)
				if got := nextUpdate(t, updates); got.CumQty != 5 || got.LeavesQty != int64(fill.OrderQty) {
					t.Fatal(got)
				}
				close(resume)
				err := <-done
				if test == "complete" {
					open := c.Trading().GetOpenOrders(twSymbol)
					if err != nil || grants != 1 || len(open) != 1 || open[0].LeavesQty != 3 || open[0].CumQty != 5 {
						t.Fatal("consistent fill blocked replacement", err, grants, open)
					}
					return
				}
				if !errors.Is(err, ErrTWIMESendRevoked) || len(g.Inbound()) != 0 || c.TWIMEFillConflict() ||
					len(c.TWIMEUncertainIDs()) != 0 || (test != "guard" && grants != 0) {
					t.Fatal("incomplete chain passed write boundary", err, grants, len(g.Inbound()))
				}
				checkNoWaiters(t, l)
				if _, err := c.Trading().CancelOrder(t.Context(), types.CancelOrderRequest{ClientOrderID: "42", OrderID: o.OrderID}); err != nil {
					t.Fatal("revocation retained ID or blocked cancel", err)
				}
			})
		})
	}
}

func TestTWIMEReplaceTotalLateAck(t *testing.T) {
	c, g, _ := managedPipe(t, confirmReply)
	tr := c.Trading()
	updates := tr.WatchOpenOrders(t.Context())
	first := bindingFill()
	first.LastQty, first.OrderQty = 4, 5
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		switch f.Template() {
		case twime.TemplateNewOrderSingle:
			g.Push(first)
			return true
		case twime.TemplateOrderReplaceRequest:
			g.Push(twime.OrderReplaceResponse{ClOrdID: 42, TradingSessionID: 6543, PrevOrderID: 410, OrderID: 411,
				Price: 200000, OrderQty: 3, Flags: twime.FlagReplace})
			return true
		}
		return false
	})
	req := pipeOrder("41")
	req.Quantity, req.ClOrdLinkID = 10, 17
	if _, err := tr.CreateOrder(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	nextUpdate(t, updates)
	ack := bindingAck()
	ack.OrderQty = 10
	modify := types.ModifyOrderRequest{ClientOrderID: "42", OrderID: 410, NewQuantity: 8,
		NewPrice: decimal.NewFromInt(2), ReplaceMode: types.TWIMEReplaceSetTotal}
	for range 2 {
		g.Push(ack)
		got := nextUpdate(t, updates)
		if got.Quantity != 10 || got.LeavesQty != 5 || got.CumQty != 4 {
			t.Fatal("late ACK hid the missing execution", got)
		}
		if _, err := tr.ModifyOrder(t.Context(), modify); !moex.IsInvalidRequest(err) || len(g.Inbound()) != 0 {
			t.Fatal("incomplete chain reached wire", err)
		}
	}
	missing := first
	missing.TrdMatchID++
	missing.LastQty = 1
	g.Push(missing)
	nextUpdate(t, updates)
	got, err := tr.ModifyOrder(t.Context(), modify)
	if err != nil || got.CumQty != 5 || got.LeavesQty != 3 || c.Account().GetSymbolPosition(twSymbol).Quantity != 5 {
		t.Fatal("missing fill did not reconcile chain", got, err)
	}
}

func TestTWIMEUnsolicitedCancelReplay(t *testing.T) {
	for _, mode := range []string{"auto", "managed"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var duplicates []bool
				var apply TWIMEApply
				if mode == "managed" {
					apply = func(a TWIMEApplication) (uint64, error) {
						if a.TemplateID == twime.TemplateOrderCancelResponse {
							duplicates = append(duplicates, a.Duplicate)
						}
						return a.SeqNo, nil
					}
				}
				c, g, _ := managedPipe(t, apply)
				o := partialTWIMEOrder(t, c, g)
				updates := c.Trading().WatchOpenOrders(t.Context())
				r := twime.OrderCancelResponse{ClOrdID: twime.NullUint64, OrderID: o.OrderID, TradingSessionID: o.TradingSessionID,
					ClOrdLinkID: 17, OrderQty: 6, Flags: twime.FlagCOD}
				g.Push(r)
				g.Push(r)
				synctest.Wait()
				if len(updates) != 1 || c.TWIMEFillConflict() || c.TWIMEState().Applied != 4 ||
					(mode == "managed" && !slices.Equal(duplicates, []bool{false, true})) {
					t.Fatal("duplicate unsolicited cancel", len(updates), duplicates, c.TWIMEState())
				}
				if got := <-updates; got.Status != types.OrdStatusCanceled || got.TWIMECancelID != 0 || got.TWIMECancelQty != 0 {
					t.Fatal(got)
				}
				if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder("42")); err != nil {
					t.Fatal(err)
				}
				nextUpdate(t, updates)
				r.Timestamp++
				g.Push(r)
				synctest.Wait()
				if len(updates) != 0 || (mode == "auto" && !c.TWIMEFillConflict()) ||
					(mode == "managed" && (!errors.Is(c.TWIMEState().Err, ErrTWIMEApply) || c.TWIMEState().Applied != 5)) {
					t.Fatal("changed cancel accepted", c.TWIMEState())
				}
			})
		})
	}
}

func BenchmarkTWIMEAuthorizeTotal(b *testing.B) {
	benchmarkTWIMEAuthorizeReplace(b, twime.ReplaceModeFixStyleReplace)
}

func BenchmarkTWIMEAuthorizeLeaves(b *testing.B) {
	benchmarkTWIMEAuthorizeReplace(b, twime.ReplaceModeChangeOrderQty)
}

func benchmarkTWIMEAuthorizeReplace(b *testing.B, mode twime.ReplaceMode) {
	c := pipeClient(b, nil, nil)
	l := twimeLeg{c: c, guard: func(context.Context, uint16, uint64) bool { return true }}
	c.initTWIMERequestsLocked()
	c.openOrders[410] = &types.OrderInfo{OrderID: 410, Quantity: 10, CumQty: 4, LeavesQty: 6}
	c.twimeOrders[410] = twimeOrderState{quantityKnown: true, cumKnown: true}
	req := twimePending{kind: twimeReqReplace, mode: mode, orderID: 410, qty: 8,
		securityID: twSecurityID, symbol: twSymbol}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		c.twimeIntents[42] = req
		if !l.authorize(ctx, twime.TemplateOrderReplaceRequest, 42) {
			b.Fatal("valid replacement refused")
		}
	}
}

func BenchmarkTWIMEValidateReplace(b *testing.B) {
	c := pipeClient(b, nil, nil)
	c.openOrders[410] = &types.OrderInfo{OrderID: 410, SecurityID: twSecurityID, TradingSessionID: 12,
		Side: types.SideBuy, Quantity: 10, CumQty: 4, LeavesQty: 6}
	c.twimeOrders[410] = twimeOrderState{quantityKnown: true}
	req := twimePending{kind: twimeReqReplace, securityID: twSecurityID, sessionID: 12, side: types.SideBuy,
		price: 200000, orderID: 410}
	ack := twime.OrderReplaceResponse{ClOrdID: 42, TradingSessionID: 12, PrevOrderID: 410, OrderID: 411,
		Price: 200000, OrderQty: 6}
	b.ReportAllocs()
	for b.Loop() {
		p := req
		if err := c.validateReplaceLocked(ack, &p); err != nil {
			b.Fatal(err)
		}
	}
}
