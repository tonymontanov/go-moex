package forts

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestAccountGatewayLostAckAndScopedCancel(t *testing.T) {
	g := twimetest.NewAccountGateway(t, twAccount, twSecurityID)
	c := newTWIMEClient(t, g.Gateway, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := types.CreateOrderRequest{ClientOrderID: "101", ClOrdLinkID: 101, Symbol: twSymbol, Price: decimal.New(14372, -4), Side: types.SideBuy, Quantity: 2, TimeInForce: types.TimeInForceDay}
	prior, err := c.Trading().CreateOrder(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	g.LoseNextCreateAck()
	req.ClientOrderID, req.ClOrdLinkID = "102", 102
	if _, err := c.Trading().CreateOrder(ctx, req); err == nil {
		t.Fatal("unexpected ACK")
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	read := func() plaza.Snapshot {
		t.Helper()
		var buf bytes.Buffer
		if err := g.WriteCapture(&buf); err != nil {
			t.Fatal(err)
		}
		s, err := plaza.Replay(&buf, twAccount)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := read()
	if !s.Complete() || len(s.Orders) != 2 || len(s.OrderLog) != 2 || s.OrderLog[1].ExtID != 102 {
		t.Fatal(s)
	}
	target := s.OrderLog[1].Order
	if target == prior.OrderID {
		t.Fatal("duplicate exchange ID")
	}
	c2 := newTWIMEClient(t, g.Gateway, nil)
	cancelReq := types.CancelOrderRequest{ClientOrderID: "103", OrderID: target, Symbol: twSymbol, Side: types.SideBuy}
	o, err := c2.Trading().CancelOrder(ctx, cancelReq)
	if err != nil || o.Status != types.OrdStatusCanceled || o.OrderID != target || o.Quantity != 2 {
		t.Fatal(o, err)
	}
	cancelReq.ClientOrderID = "104"
	if _, err := c2.Trading().CancelOrder(ctx, cancelReq); err == nil {
		t.Fatal("removed order was still cancellable")
	}
	s = read()
	if len(s.Orders) != 1 || s.Orders[0].Order != prior.OrderID || len(s.OrderLog) != 3 || s.OrderLog[2].Action != 0 || s.OrderLog[2].Order != target || len(s.Deals) != 0 || len(s.Positions) != 1 || s.Positions[0].Quantity != 0 {
		t.Fatal(s)
	}
}

func TestTWIMERejectsMarketWindowChangedAfterPermit(t *testing.T) {
	g := twimetest.NewAccountGateway(t, twAccount, twSecurityID)
	client := newTWIMEClient(t, g.Gateway, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dir := t.TempDir()
	path := filepath.Join(dir, "simba.frames")
	if err := os.WriteFile(path, []byte("first"), 0600); err != nil {
		t.Fatal(err)
	}
	first, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	current := func() bool {
		calls.Add(1)
		now, err := os.Lstat(path)
		return err == nil && os.SameFile(first, now)
	}
	if !g.RequireOrderPermitWithMarket(101, 0, time.Now().Add(time.Minute), current) {
		t.Fatal("permit registration failed")
	}
	next := filepath.Join(dir, "next.frames")
	if err := os.WriteFile(next, []byte("other"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, path); err != nil {
		t.Fatal(err)
	}
	req := types.CreateOrderRequest{ClientOrderID: "101", ClOrdLinkID: 101, Symbol: twSymbol, Price: decimal.New(14372, -4), Side: types.SideBuy, Quantity: 2, TimeInForce: types.TimeInForceDay}
	_, err = client.Trading().CreateOrder(ctx, req)
	var rejected *moex.Error
	if !errors.As(err, &rejected) || rejected.Transport != moex.TransportTWIME || rejected.Kind != moex.ErrorKindExchange ||
		rejected.Code != strconv.Itoa(int(twimetest.AdmissionReject)) || calls.Load() != 1 {
		t.Fatalf("market calls=%d, error=%v", calls.Load(), err)
	}
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	var capture bytes.Buffer
	if err := g.WriteCapture(&capture); err != nil {
		t.Fatal(err)
	}
	s, err := plaza.Replay(&capture, twAccount)
	if err != nil || !s.Complete() || len(s.Orders) != 0 || len(s.OrderLog) != 0 {
		t.Fatalf("order rows after rejection: %v, %v", s.OrderLog, err)
	}
}
