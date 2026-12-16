package main

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestEntryExitLostAcknowledgments(t *testing.T) {
	g := twimetest.NewAccountGateway(t, account, security)
	snapshot := func() plaza.Snapshot {
		var b bytes.Buffer
		if err := g.WriteCapture(&b); err != nil {
			t.Fatal(err)
		}
		s, err := plaza.Replay(&b, account)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	before := snapshot()
	for i, side := range []twime.Side{twime.SideBuy, twime.SideSell} {
		id := uint64(111 + i)
		req := request{Client: id, Link: int32(id), Price: 142000, Session: twimetest.AccountSession}
		if !g.RequireOrderPermitWithMarket(id, int64(len(before.OrderLog)), time.Now().Add(4*time.Second), func() bool { return true }) {
			t.Fatal("permit")
		}
		g.LoseNextCreateAck()
		cfg := twime.Config{Addr: g.Addr(), Credentials: "TEST"}
		s, err := twime.Dial(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		from := s.InitialNextSeqNo()
		order := twime.NewOrderSingle{ClOrdID: id, ExpireDate: twime.NullTimestamp, Price: req.Price, SecurityID: security, ClOrdLinkID: req.Link, OrderQty: 1, TimeInForce: twime.TimeInForceDay, Side: side, ComplianceID: twime.ComplianceAlgorithm, Account: account}
		if err := s.Send(ctx, order); err != nil {
			t.Fatal(err)
		}
		select {
		case <-s.Done():
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		s.Close()
		outstanding := snapshot()
		if len(outstanding.Orders) != 1 {
			t.Fatal("нет единственного остатка")
		}
		w, ok := g.Working(outstanding.Orders[0].Order)
		if !ok || !g.FillRemaining(w) || g.FillRemaining(w) {
			t.Fatal("адресное исполнение")
		}
		events := make(chan message, 4)
		cfg.NextSeqNo = from
		cfg.Handler = func(f twime.Frame) {
			if m, ok := decode(f); ok && f.Retransmitted {
				events <- m
			}
		}
		s, err = twime.Dial(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		read := func() message {
			select {
			case m := <-events:
				return m
			case <-ctx.Done():
				t.Fatal(ctx.Err())
				return message{}
			}
		}
		ack, fill := read(), read()
		s.Close()
		after := snapshot()
		verify := func(a plaza.Snapshot, r ...message) error { return verifyLeg(before, a, req, ack, r, side) }
		if err := verify(after, fill, fill); err != nil {
			t.Fatal(i, err, ack, fill)
		}
		conflict := fill
		conflict.Deal++
		if verify(after, fill, conflict) == nil || verify(outstanding, fill) == nil {
			t.Fatal("противоречие принято")
		}
		bad := after
		bad.Positions = nil
		if verify(bad, fill) == nil {
			t.Fatal("нет позиции")
		}
		bad = after
		bad.Deals = append([]plaza.Row(nil), after.Deals...)
		bad.Deals[len(bad.Deals)-1].Deal++
		if verify(bad, fill) == nil {
			t.Fatal("чужая сделка")
		}
		before = after
	}
}
