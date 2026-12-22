package forts

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func checkpointConfig() moex.TWIMEConfig {
	return moex.TWIMEConfig{Addr: "spectra-t1.moex.com:9001", UnixSocket: "/fixture/9001",
		Credentials: "TEST", Account: twAccount, Journal: moex.NewGuardedTWIMEJournal(io.Discard)}
}

func checkpointClient(t *testing.T) *Client {
	t.Helper()
	c := pipeClient(t, moex.NewGuardedTWIMEJournal(io.Discard), nil)
	c.cfg.TWIME.Addr = "spectra-t1.moex.com:9000"
	return c
}

func checkpointFixture() TWIMECheckpoint {
	first := managedExecution(10)
	first.LastQty, first.LastPx = 5, 200000
	return TWIMECheckpoint{PreviousServerNext: 2, ConfirmedNext: 2, Session: 12, SecurityID: twSecurityID, Account: twAccount, Symbol: twSymbol,
		Quantity: 5, AvgEntryPrice: decimal.NewFromInt(2), Fills: []TWIMECheckpointFill{first}}
}

func readCheckpointPipe(t *testing.T, cp *TWIMECheckpoint, verify TWIMEVerifyHistory, messages ...twime.Marshaler) (TWIMEHistory, error) {
	t.Helper()
	g, pipe := twimetest.NewPipe(t)
	g.SetKeepalive(60000)
	for _, m := range messages {
		g.Record(m)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	return readTWIMEHistory(ctx, checkpointConfig(), g.NextSeq(), cp, verify,
		func(context.Context, string) (net.Conn, error) { return pipe, nil })
}

func TestTWIMECheckpointRestore(t *testing.T) {
	cp := checkpointFixture()
	sell := managedExecution(11)
	sell.Side, sell.LastQty, sell.LastPx = twime.SideSell, 2, 300000
	messages := []twime.Marshaler{cp.Fills[0], cp.Fills[0], sell, sell}
	for i := 5; i <= 1001; i++ {
		messages = append(messages, twime.SystemEvent{EventID: int64(i), TradingSessionID: 12})
	}
	messages[1000] = twime.EmptyBook{TradingSessionID: 12, Timestamp: 43}
	if h, err := readCheckpointPipe(t, nil, nil, messages...); !errors.Is(err, twime.ErrRecovery) || h.proof != nil {
		t.Fatal("over-limit history silently shortened", h.First, err)
	}
	verified := false
	h, err := readCheckpointPipe(t, &cp, func(_ context.Context, start TWIMECheckpoint, next uint64, events []TWIMEOrderEvent) error {
		if start.ConfirmedNext != 2 || start.Quantity != 5 || start.Session != 12 || start.Account != twAccount ||
			start.SecurityID != twSecurityID || start.Symbol != twSymbol || !start.AvgEntryPrice.Equal(decimal.NewFromInt(2)) ||
			next != 1002 || len(events) != 1000 || events[0].Seq != 2 || events[0].Trade != 10 ||
			events[3].Kind != "system" || events[3].EventID != 5 || events[999].Kind != "empty-book" || events[999].Timestamp != 43 ||
			events[1].Seq != 3 || events[1].Trade != 11 || events[1].Side != "sell" || events[2].Seq != 4 {
			return errors.New("wrong checkpoint or events")
		}
		start.Fills[0].LastQty++
		events[1].Quantity++
		verified = true
		return nil
	}, messages...)
	if err != nil || !verified || h.ServerNext != 1002 || h.ConfirmedNext != 2 || h.First != 2 || h.Next != 1002 || len(h.Hashes) != 1000 {
		t.Fatal(err, verified, h.First, h.Next)
	}
	if _, ok := h.OrderEvents(); ok {
		t.Fatal("suffix published as full history")
	}
	cp.Fills[0].LastPx++
	cp.Quantity++
	c := checkpointClient(t)
	if err := c.SetTWIMEApply(confirmReply); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*TWIMEHistory){
		func(h *TWIMEHistory) { h.First-- },
		func(h *TWIMEHistory) { h.Next-- },
		func(h *TWIMEHistory) { h.ServerNext-- },
		func(h *TWIMEHistory) { h.ConfirmedNext-- },
		func(h *TWIMEHistory) { h.SystemEvents-- },
		func(h *TWIMEHistory) { h.Hashes[0][0] ^= 1 },
		func(h *TWIMEHistory) { h.Hashes = h.Hashes[1:] },
	} {
		bad := h
		bad.Hashes = slices.Clone(h.Hashes)
		mutate(&bad)
		if c.RestoreTWIMEExecutions(bad, twSymbol, 12) == nil {
			t.Fatal("tampered proof accepted")
		}
	}
	for _, field := range []string{"session", "symbol", "security", "account", "login", "endpoint", "journal"} {
		other := checkpointClient(t)
		symbol, session := twSymbol, int32(12)
		switch field {
		case "session":
			session++
		case "symbol":
			symbol = "OTHER"
			other.SetSecurityID(symbol, twSecurityID)
		case "security":
			other.SetSecurityID(symbol, twSecurityID+1)
		case "account":
			other.cfg.TWIME.Account = "TEST002"
		case "login":
			other.cfg.TWIME.Credentials = "OTHER"
		case "endpoint":
			other.cfg.TWIME.Addr = "spectra-t0.moex.com:59000"
		case "journal":
			other.cfg.TWIME.Journal = moex.NewTWIMEJournal(io.Discard)
		}
		if other.RestoreTWIMEExecutions(h, symbol, session) == nil || other.TWIMEState().Next != 0 || other.twimeRestored {
			t.Fatal("accepted foreign checkpoint", field)
		}
	}
	if c.TWIMEState().Next != 0 || len(c.twimeFills) != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != 0 {
		t.Fatal("failed restore published state")
	}
	if err := c.RestoreTWIMEExecutions(h, twSymbol, 12); err != nil {
		t.Fatal(err)
	}
	p := c.Account().GetSymbolPosition(twSymbol)
	if p.Quantity != 3 || !p.AvgEntryPrice.Equal(decimal.NewFromInt(2)) || !p.RealizedPnL.Equal(decimal.NewFromInt(2)) ||
		len(c.twimeFills) != 2 || c.TWIMEState().Next != 1002 || c.TWIMEState().ServerNext != 1002 || c.TWIMEState().Applied != 1001 || c.TWIMEState().Connected {
		t.Fatal(p, c.TWIMEState())
	}
	if c.RestoreTWIMEExecutions(h, twSymbol, 12) == nil {
		t.Fatal("repeated restore")
	}
	reset, conn := twimetest.NewPipe(t)
	if err := c.ConnectTWIMEConn(t.Context(), conn); !errors.Is(err, twime.ErrRecovery) || c.TWIMEState().Next != 1002 {
		t.Fatal("accepted reset after restore", err)
	}
	reset.Expect(twime.TemplateEstablish, time.Second)
	if len(reset.Inbound()) != 0 {
		t.Fatal("request after reset")
	}
	g, conn := twimetest.NewPipe(t)
	g.SetNextSeq(1002)
	g.Record(sell)
	g.Record(managedExecution(12))
	l := connectPipe(t, c, g, conn)
	request := g.Expect(twime.TemplateRetransmitRequest, time.Second)
	if binary.LittleEndian.Uint64(request.Body[8:]) != 1002 || binary.LittleEndian.Uint32(request.Body[16:]) != 2 {
		t.Fatal("wrong continuation")
	}
	select {
	case <-l.sess.Recovered():
	case <-time.After(time.Second):
		t.Fatal("recovery stalled")
	}
	if state := c.TWIMEState(); state.Applied != 1003 || state.Err != nil || c.Account().GetSymbolPosition(twSymbol).Quantity != 4 {
		t.Fatal(state, c.Account().GetSymbolPosition(twSymbol))
	}
}

func TestTWIMECheckpointBoundaries(t *testing.T) {
	accept := func(context.Context, TWIMECheckpoint, uint64, []TWIMEOrderEvent) error { return nil }
	cp := checkpointFixture()
	for _, name := range []string{"account", "session", "security", "symbol", "price", "zero", "future", "reset-in-gap", "no-verifier", "tail", "unguarded"} {
		cfg, bad, verify := checkpointConfig(), cp, accept
		switch name {
		case "account":
			bad.Account = "TEST002"
		case "session":
			bad.Session = twime.NullInt32
		case "security":
			bad.SecurityID = 0
		case "symbol":
			bad.Symbol = ""
		case "price":
			bad.AvgEntryPrice = decimal.Zero
		case "zero":
			bad.ConfirmedNext = 0
		case "future":
			bad.ConfirmedNext = 4
		case "reset-in-gap":
			bad.PreviousServerNext = 4
		case "no-verifier":
			verify = nil
		case "tail":
			cfg.Addr, cfg.UnixSocket = "spectra-t1.moex.com:9000", "/fixture/9000"
		case "unguarded":
			cfg.Journal = moex.NewTWIMEJournal(io.Discard)
		}
		if h, err := ReadTWIMEHistoryFrom(t.Context(), cfg, 3, bad, verify); !errors.Is(err, errInvalidHistory) || h.proof != nil {
			t.Fatal(name, err)
		}
	}
	refused := errors.New("owner cannot verify checkpoint")
	h, err := readCheckpointPipe(t, &cp, func(context.Context, TWIMECheckpoint, uint64, []TWIMEOrderEvent) error {
		return refused
	}, cp.Fills[0])
	if !errors.Is(err, refused) || h.proof != nil {
		t.Fatal("unverified checkpoint", err)
	}
	cp.PreviousServerNext, cp.ConfirmedNext, cp.Quantity, cp.Fills = 1, 1, -3, nil
	h, err = readCheckpointPipe(t, &cp, accept)
	c := checkpointClient(t)
	if err != nil || h.First != 1 || h.Next != 1 || len(h.Hashes) != 0 || c.RestoreTWIMEExecutions(h, twSymbol, 12) != nil ||
		c.Account().GetSymbolPosition(twSymbol).Quantity != -3 || c.TWIMEState().Next != 1 {
		t.Fatal("empty range lost the opening position", err)
	}
	for _, mode := range []string{"wrong-session", "wrong-instrument", "system", "empty-book", "new", "null-new", "null-cancel", "unsupported", "conflict", "overflow", "null-trade"} {
		t.Run(mode, func(t *testing.T) {
			cp := checkpointFixture()
			fill := managedExecution(11)
			var event twime.Marshaler
			switch mode {
			case "wrong-session":
				fill.TradingSessionID++
			case "wrong-instrument":
				fill.SecurityID++
			case "system":
				event = twime.SystemEvent{TradingSessionID: 13}
			case "empty-book":
				event = twime.EmptyBook{TradingSessionID: 13}
			case "new":
				event = twime.NewOrderSingleResponse{TradingSessionID: 12, SecurityID: twSecurityID + 1, Side: twime.SideBuy}
			case "null-new":
				event = twime.NewOrderSingleResponse{TradingSessionID: 12, SecurityID: twSecurityID, Side: twime.SideBuy, OrderQty: twime.NullUint32}
			case "null-cancel":
				event = twime.OrderCancelResponse{TradingSessionID: 12, Flags: twime.FlagCancel, OrderQty: twime.NullUint32}
			case "unsupported":
				event = twime.ExecutionMultilegReport{}
			case "conflict":
				fill.TrdMatchID = 10
			case "overflow":
				cp.Quantity = math.MaxInt64
			case "null-trade":
				fill.TrdMatchID = twime.NullInt64
			}
			if event == nil {
				event = fill
			}
			h, err := readCheckpointPipe(t, &cp, accept, cp.Fills[0], event)
			c := checkpointClient(t)
			if err == nil {
				err = c.RestoreTWIMEExecutions(h, twSymbol, 12)
			}
			if !errors.Is(err, errInvalidHistory) || c.TWIMEState().Next != 0 || len(c.twimeFills) != 0 || c.Account().GetSymbolPosition(twSymbol).Quantity != 0 {
				t.Fatal(err, c.TWIMEState())
			}
		})
	}
}

func TestTWIMEHistoryMissingReject(t *testing.T) {
	for _, reject := range []twime.Marshaler{twime.FloodReject{ClOrdID: 41}, twime.SessionReject{ClOrdID: 41}, twime.BusinessMessageReject{ClOrdID: 41}} {
		t.Run(twime.TemplateName(reject.Template()), func(t *testing.T) {
			first, last := twime.SystemEvent{EventID: 1, TradingSessionID: 12}, twime.SystemEvent{EventID: 2, TradingSessionID: 12}
			h, err := readCheckpointPipe(t, nil, nil, first, reject, last)
			events, ok := h.OrderEvents()
			if err != nil || !ok || h.First != 1 || h.Next != 3 || h.SystemEvents != 2 || len(events) != 0 {
				t.Fatal("session reject appeared in history", err, h.Next, events)
			}
			c, g, l := managedPipe(t, confirmReply)
			g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
				if f.Template() != twime.TemplateNewOrderSingle {
					return false
				}
				g.Drop()
				return true
			})
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			req := pipeOrder("41")
			if _, err := c.Trading().CreateOrder(ctx, req); err == nil {
				t.Fatal("lost reply treated as success")
			}
			g.Expect(twime.TemplateNewOrderSingle, time.Second)
			select {
			case <-l.retired:
			case <-ctx.Done():
				t.Fatal("not retired")
			}
			next, conn := twimetest.NewPipe(t)
			if next.Record(first) != 1 || next.Record(reject) != 0 || next.Record(last) != 2 {
				t.Fatal("session reject consumed a sequence number")
			}
			l = connectPipe(t, c, next, conn)
			next.Expect(twime.TemplateRetransmitRequest, time.Second)
			select {
			case <-l.sess.Recovered():
			case <-ctx.Done():
				t.Fatal("no recovery")
			}
			if state := c.TWIMEState(); !state.Connected || state.Applied != 2 || !slices.Equal(c.TWIMEUncertainIDs(), []uint64{41}) {
				t.Fatal("missing reply resolved an uncertain request", state, c.TWIMEUncertainIDs())
			}
			if _, err := c.Trading().CreateOrder(ctx, req); !errors.Is(err, ErrTWIMERequestReserved) || len(next.Inbound()) != 0 {
				t.Fatal("retry after missing reject", err)
			}
		})
	}
}

func TestTWIMEHistoryFullRecovery(t *testing.T) {
	fill := managedExecution(10)
	h, err := readCheckpointPipe(t, nil, nil, twime.SystemEvent{TradingSessionID: 12}, fill, twime.EmptyBook{TradingSessionID: 12})
	events, ok := h.OrderEvents()
	if err != nil || !ok || h.ConfirmedNext != 0 || h.First != 1 || h.Next != 4 || h.SystemEvents != 1 ||
		len(events) != 1 || events[0].Seq != 2 || events[0].Trade != 10 {
		t.Fatal("legacy recovery", err, h.First, h.Next, events)
	}
	c := checkpointClient(t)
	if err := c.RestoreTWIMEExecutions(h, twSymbol, 12); err != nil || c.Account().GetSymbolPosition(twSymbol).Quantity != 1 || c.TWIMEState().Next != 0 {
		t.Fatal("full recovery altered the working cursor", err, c.TWIMEState())
	}
}

func TestTWIMECheckpointServerAdvance(t *testing.T) {
	c, g, l := managedPipe(t, confirmReply)
	g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool { return f.Template() == twime.TemplateRetransmitRequest })
	g.Push(twime.Sequence{NextSeqNo: 9})
	g.Expect(twime.TemplateRetransmitRequest, time.Second)
	if state := c.TWIMEState(); !state.Recovering || state.InitialNext != 1 || state.Next != 9 || state.ServerNext != 9 {
		t.Fatal("live recovery", state)
	}
	g.Push(twime.Sequence{NextSeqNo: 12})
	select {
	case <-l.retired:
	case <-time.After(time.Second):
		t.Fatal("session did not retire")
	}
	state := c.TWIMEState()
	if !errors.Is(state.Err, twime.ErrRecovery) || state.Next != 1 || state.InitialNext != 1 || state.Applied != 0 || state.ServerNext != 12 {
		t.Fatal("retired recovery", state)
	}
	backward, pipe := twimetest.NewPipe(t)
	backward.SetNextSeq(10)
	if err := c.ConnectTWIMEConn(t.Context(), pipe); !errors.Is(err, twime.ErrRecovery) {
		t.Fatal("reconnected below observed server position", err)
	}
	backward.Expect(twime.TemplateEstablish, time.Second)
	if len(backward.Inbound()) != 0 || c.TWIMEState().ServerNext != 12 {
		t.Fatal("replay issued across reset or server position lost")
	}
	next, pipe := twimetest.NewPipe(t)
	for i := int64(1); i < 12; i++ {
		next.Record(twime.SystemEvent{EventID: i, TradingSessionID: 12})
	}
	l = connectPipe(t, c, next, pipe)
	select {
	case <-l.sess.Recovered():
	case <-time.After(time.Second):
		t.Fatal("recovery stalled at the saved server position")
	}
	if state := c.TWIMEState(); !state.Connected || state.Applied != 11 || state.Next != 12 || state.ServerNext != 12 {
		t.Fatal("incorrect resumed state", state)
	}
}

func TestTWIMECheckpointMassCancel(t *testing.T) {
	for _, count := range []int32{0, 3, -1} {
		cp := checkpointFixture()
		ack := twime.OrderMassCancelResponse{ClOrdID: 41, Timestamp: 123, TotalAffectedOrders: count}
		called := false
		h, err := readCheckpointPipe(t, &cp, func(_ context.Context, _ TWIMECheckpoint, next uint64, events []TWIMEOrderEvent) error {
			called = true
			if next != 3 || len(events) != 1 {
				t.Fatal("incomplete mass cancel", next, events)
			}
			e := events[0]
			if e.Kind != "mass-cancel" || e.Seq != 2 || e.ClientID != 41 || e.Timestamp != 123 || e.TotalAffectedOrders != count ||
				e.Session != 0 || e.Security != 0 || e.Side != "" || e.Order != 0 {
				t.Fatal("invalid mass cancel", e)
			}
			return nil
		}, cp.Fills[0], ack)
		if count < 0 {
			if called || !errors.Is(err, errInvalidHistory) || h.proof != nil {
				t.Fatal("invalid count admitted", count, err)
			}
			continue
		}
		if err != nil || !called {
			t.Fatal("missing mass cancel", count, err)
		}
		c := checkpointClient(t)
		if err := c.RestoreTWIMEExecutions(h, twSymbol, cp.Session); err != nil || c.TWIMEState().Next != 3 || c.Account().GetSymbolPosition(twSymbol).Quantity != cp.Quantity {
			t.Fatal("mass cancel restore", err, c.TWIMEState())
		}
	}
	cp := checkpointFixture()
	ack := twime.OrderMassCancelResponse{ClOrdID: 42}
	unmatched := errors.New("unmatched mass cancel request")
	h, err := readCheckpointPipe(t, &cp, func(context.Context, TWIMECheckpoint, uint64, []TWIMEOrderEvent) error {
		return unmatched
	}, cp.Fills[0], ack)
	if !errors.Is(err, unmatched) || h.proof != nil {
		t.Fatal("unverified mass cancel", err)
	}
	full, err := readCheckpointPipe(t, nil, nil, ack)
	if _, ok := full.OrderEvents(); err != nil || ok {
		t.Fatal("unscoped legacy order history", err)
	}
}

func TestTWIMECheckpointRejectedLogin(t *testing.T) {
	c, g, l := managedPipe(t, confirmReply)
	g.Drop()
	select {
	case <-l.retired:
	case <-time.After(time.Second):
		t.Fatal("session did not retire")
	}
	// The first login fails before Dial can return a session. Its valid
	// acknowledgement still rules out the second login at a lower position.
	for _, server := range []uint64{1002, 10} {
		next, pipe := twimetest.NewPipe(t)
		next.SetNextSeq(server)
		if err := c.ConnectTWIMEConn(t.Context(), pipe); !errors.Is(err, twime.ErrRecovery) {
			t.Fatal("admitted unsafe recovery", server, err)
		}
		next.Expect(twime.TemplateEstablish, time.Second)
		state := c.TWIMEState()
		if state.ServerNext != 1002 || state.Next != 1 || state.Applied != 0 || state.Connected || len(next.Inbound()) != 0 {
			t.Fatal("lost rejected login boundary", server, state)
		}
	}
}
