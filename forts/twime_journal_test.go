package forts

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
)

func TestTWIMEClientJournal(t *testing.T) {
	g := twimetest.New(t)
	var buf bytes.Buffer
	j := moex.NewTWIMEJournal(&buf)
	c := newTWIMEClient(t, g, func(cfg *moex.Config) { cfg.TWIME.Journal = j; cfg.TWIME.KeepaliveInterval = time.Minute })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	order, err := c.Trading().CreateOrder(ctx, types.CreateOrderRequest{Symbol: twSymbol, Side: types.SideBuy, Price: decimal.NewFromInt(1), Quantity: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Trading().CancelOrder(ctx, types.CancelOrderRequest{OrderID: order.OrderID}); err != nil {
		t.Fatal(err)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	stats, err := j.Status()
	if err != nil || stats.Sent != 4 || stats.Received != 4 || stats.ClientEnds != 1 || stats.ServerEnds != 1 {
		t.Fatalf("journal: %+v %v", stats, err)
	}
	if strings.Contains(buf.String(), twAccount) || strings.Contains(buf.String(), "TEST") {
		t.Fatal("unmasked strings")
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	for i, name := range strings.Fields("Establish EstablishmentAck NewOrderSingle NewOrderSingleResponse OrderCancelRequest OrderCancelResponse Terminate Terminate") {
		if !strings.HasPrefix(lines[i], name+" (blockLength=") {
			t.Fatalf("missing %s at %d", name, i)
		}
	}
}
