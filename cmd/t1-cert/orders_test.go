package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func orderFixture(t *testing.T) (*twimetest.Gateway, twime.Config, orderParams, *bytes.Buffer) {
	t.Helper()
	g, conn := twimetest.NewPipe(t)
	g.SetKeepalive(60000)
	var log bytes.Buffer
	cfg := twime.Config{
		Credentials: "HIDDEN", Journal: twime.NewGuardedJournal(&log), KeepaliveInterval: time.Minute,
		Dialer: func(ctx context.Context, addr string) (net.Conn, error) {
			if addr != "spectra-t1.moex.com:9000" {
				t.Fatal("wrong trading endpoint")
			}
			return conn, nil
		},
	}
	now := time.Now().UTC()
	p, err := parseOrders([]string{
		"--future-id", "123", "--future-price", "12.34567", "--option-id", "456",
		"--option-price", "0.5", "--replace-price", "0.49", "--expire-date", now.AddDate(0, 0, 2).Format(time.DateOnly),
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	p.account = "TEST123"
	return g, cfg, p, &log
}

func sixLotResponse(f twime.Frame) twime.OrderCancelResponse {
	return twime.OrderCancelResponse{
		ClOrdID: twimetest.ClOrdID(f), OrderID: int64(binary.LittleEndian.Uint64(f.Body[8:])), OrderQty: 6,
		Flags: twime.FlagCancel, TradingSessionID: twimetest.AccountSession,
	}
}

func cancelSix(g *twimetest.Gateway, f twime.Frame) bool {
	if f.Template() != twime.TemplateOrderCancelRequest {
		return false
	}
	g.Push(sixLotResponse(f))
	return true
}

type orderModel struct {
	accepted     []twimetest.AcceptedOrder
	fillOption   bool
	massID       string
	onReplace    func(twimetest.AcceptedOrder, uint64) bool
	changeCancel func(*twime.OrderCancelResponse)
}

func (m *orderModel) setup(g *twimetest.Gateway) {
	g.OnAccepted(func(order twimetest.AcceptedOrder) bool {
		m.accepted = append(m.accepted, order)
		if m.fillOption && order.Quantity == 1 {
			// A fill with the same ClOrdID can precede the acknowledgement.
			g.Push(twime.ExecutionSingleReport{
				ClOrdID: order.ClientID, OrderID: order.OrderID, SecurityID: order.SecurityID,
				LastQty: 1, LastPx: order.PriceMantissa, TrdMatchID: 8, Side: twime.SideBuy,
				TradingSessionID: twimetest.AccountSession,
			})
		}
		return true
	})
	var replacementID uint64
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() == twime.TemplateOrderReplaceRequest {
			replacementID = twimetest.ClOrdID(f)
			if m.onReplace != nil {
				return m.onReplace(m.accepted[3], replacementID)
			}
		}
		if f.Template() != twime.TemplateOrderMassCancelRequest {
			return cancelSix(g, f)
		}
		id := twimetest.ClOrdID(f)
		var total int32
		remove := func(orderID int64, clientID uint64, qty uint32) {
			switch m.massID {
			case "request":
				clientID = id
			case "null":
				clientID = twime.NullUint64
			}
			r := twime.OrderCancelResponse{ClOrdID: clientID, OrderID: orderID, OrderQty: qty,
				TradingSessionID: twimetest.AccountSession, Flags: twime.FlagMassCancel}
			if m.changeCancel != nil {
				m.changeCancel(&r)
			}
			g.Push(r)
			total++
		}
		if twime.SecurityType(f.Body[16]) == twime.SecurityTypeFuture {
			remove(m.accepted[0].OrderID, m.accepted[0].ClientID, 5)
		} else {
			if !m.fillOption {
				remove(m.accepted[2].OrderID, m.accepted[2].ClientID, 1)
			}
			// The gateway assigns the new ID as previous+1 for a replacement.
			remove(m.accepted[3].OrderID+1, replacementID, 10)
		}
		g.Push(twime.OrderMassCancelResponse{ClOrdID: id, TotalAffectedOrders: total})
		return true
	})
}

func TestOrdersMassCancelIDs(t *testing.T) {
	for _, by := range []string{"order", "request", "null"} {
		t.Run(by, func(t *testing.T) {
			g, cfg, p, _ := orderFixture(t)
			model := orderModel{massID: by}
			model.setup(g)
			out, err := exerciseOrders(t.Context(), cfg, p)
			if err != nil || out.Count != 11 || out.Journal.ServerEnds != 1 {
				t.Fatal("incomplete mass cancellation", out, err)
			}
		})
	}
}

func TestOrdersFlow(t *testing.T) {
	g, cfg, p, log := orderFixture(t)
	model := orderModel{fillOption: true}
	model.setup(g)
	out, err := exerciseOrders(t.Context(), cfg, p)
	accepted := model.accepted
	if err != nil || out.Mode != "orders" || out.Connections != 1 || out.First != 1 || out.Count != 11 || len(accepted) != 4 {
		t.Fatalf("orders: %+v %v", out, err)
	}
	g.Expect(twime.TemplateEstablish, time.Second)
	beat, err := g.Expect(twime.TemplateSequence, time.Second).Sequence()
	if err != nil || beat.NextSeqNo != twime.NullUint64 {
		t.Fatal("missing null Sequence")
	}
	// Compare every field of the actual request with an independently
	// constructed message and locate its exact redacted line in the file.
	seen := make(map[uint64]bool)
	check := func(m twime.Marshaler) {
		t.Helper()
		f := g.Expect(m.Template(), time.Second)
		id := twimetest.ClOrdID(f)
		if id == 0 || id == twime.NullUint64 || seen[id] {
			t.Fatal("invalid or reused ClOrdID")
		}
		seen[id] = true
		line, err := twime.CertificationLine(f, m)
		if err != nil || !strings.Contains(log.String(), line+"\n") {
			t.Errorf("wire or journal mismatch for %s: %v", twime.TemplateName(f.Template()), err)
		}
	}
	newOrder := func(i int, security int32, price int64, qty uint32, tif twime.TimeInForce, expiry uint64) {
		t.Helper()
		check(twime.NewOrderSingle{
			ClOrdID: accepted[i].ClientID, SecurityID: security, Price: price, OrderQty: qty, Side: twime.SideBuy,
			TimeInForce: tif, ExpireDate: expiry, Account: p.account, ComplianceID: twime.ComplianceNotAvailable,
		})
	}
	newOrder(0, 123, 1234567, 5, twime.TimeInForceDay, twime.NullTimestamp)
	newOrder(1, 123, 1234567, 6, twime.TimeInForceGTD, p.expireDate)
	check(twime.OrderCancelRequest{ClOrdID: accepted[1].ClientID + 1, OrderID: accepted[1].OrderID, SecurityID: 123, Account: p.account})
	newOrder(2, 456, 50000, 1, twime.TimeInForceDay, twime.NullTimestamp)
	newOrder(3, 456, 50000, 10, twime.TimeInForceDay, twime.NullTimestamp)
	check(twime.OrderReplaceRequest{
		ClOrdID: accepted[3].ClientID + 1, OrderID: accepted[3].OrderID, SecurityID: 456, Price: 49000, OrderQty: 10,
		Mode: 0, Account: p.account, ComplianceID: twime.ComplianceNotAvailable,
	})
	for i, kind := range []twime.SecurityType{twime.SecurityTypeFuture, twime.SecurityTypeOption} {
		check(twime.OrderMassCancelRequest{
			ClOrdID: accepted[3].ClientID + 2 + uint64(i), SecurityType: kind, Side: 89,
			ClOrdLinkID: 0, SecurityID: twime.NullInt32, Account: p.account,
		})
	}
	g.Expect(twime.TemplateTerminate, time.Second)
	if len(g.Inbound()) != 0 || out.Journal.Sent != 11 || out.Journal.Received != 14 || out.Journal.Transmitted != out.Journal.Sent {
		t.Fatalf("unexpected traffic: %+v", out.Journal)
	}
	text := log.String()
	if strings.Contains(text, cfg.Credentials) || strings.Count(text, "\n") != 25 {
		t.Fatal("unsafe or incomplete transcript")
	}
	for field, want := range map[string]int{
		"Establish (": 1, "EstablishmentAck (": 1, "Sequence (": 2, "Terminate (": 2,
		"NewOrderSingleResponse (": 4, "OrderCancelResponse (": 3, "OrderReplaceResponse (": 1,
		"ExecutionSingleReport (":   1,
		"OrderMassCancelResponse (": 2, "Account='" + p.account + "'": 8, "Credentials='<redacted>'": 1,
		"SecurityGroup=''": 2,
	} {
		if got := strings.Count(text, field); got != want {
			t.Errorf("%s count = %d, want %d", field, got, want)
		}
	}
}

func TestOrdersAbort(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply func(uint64) twime.Marshaler
		want  string
	}{
		{"business", func(id uint64) twime.Marshaler { return twime.BusinessMessageReject{ClOrdID: id, OrdRejReason: 42} }, "OrdRejReason=42"},
		{"session", func(id uint64) twime.Marshaler { return twime.SessionReject{ClOrdID: id, RefTagID: 11} }, "RefTagID=11"},
		{"flood", func(id uint64) twime.Marshaler { return twime.FloodReject{ClOrdID: id, PenaltyRemain: 400} }, "PenaltyRemain=400"},
		{"wrong quantity", nil, "six-lot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, cfg, p, log := orderFixture(t)
			if tc.reply != nil {
				g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() != twime.TemplateOrderCancelRequest {
						return false
					}
					g.Push(tc.reply(twimetest.ClOrdID(f)))
					return true
				})
			}
			r, err := exerciseOrders(t.Context(), cfg, p)
			if err == nil || !strings.Contains(err.Error(), "2-3") || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("wrong failure: %v", err)
			}
			if tc.reply != nil && (r.Journal.Rejections != 1 || !strings.Contains(log.String(), tc.want)) {
				t.Fatal("missing reject")
			}
			if r.Journal.Transmitted != 6 || r.Journal.ServerEnds != 1 || r.Journal.ClientEnds != 1 || strings.Count(log.String(), "NewOrderSingle (") != 2 {
				t.Fatal("continued after failure or missed Terminate", r)
			}
		})
	}
}

func TestOrdersWaitForMassCancelSummary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, cfg, p, log := orderFixture(t)
		g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() == twime.TemplateOrderMassCancelRequest {
				id := twimetest.ClOrdID(f)
				g.Push(twime.OrderCancelResponse{ClOrdID: id, OrderID: 7, OrderQty: 5, TradingSessionID: twimetest.AccountSession, Flags: twime.FlagMassCancel})
				g.Push(twime.OrderMassCancelResponse{ClOrdID: id - 1, TotalAffectedOrders: 1})
				return true
			}
			return cancelSix(g, f)
		})
		r, err := exerciseOrders(t.Context(), cfg, p)
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "2-7 SecurityType=1") ||
			strings.Count(log.String(), "OrderMassCancelRequest (") != 1 || r.Journal.ServerEnds != 1 {
			t.Fatal("advanced without matching summary or failed to terminate", r, err)
		}
	})
}

func TestOrdersBlockedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, cfg, p, _ := orderFixture(t)
		release := make(chan struct{})
		defer close(release)
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() == twime.TemplateSequence {
				<-release // Do not read the first trading request.
				return true
			}
			return false
		})
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 2*orderTimeout)
		defer cancel()
		r, err := exerciseOrders(ctx, cfg, p)
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "2-1") ||
			time.Since(start) != orderTimeout || r.Journal.Transmitted != 2 || r.Journal.TransportErrors != 1 {
			t.Fatal("stalled write did not stop at step deadline", r, err)
		}
	})
}

func TestOrdersJournalFailure(t *testing.T) {
	g, cfg, p, _ := orderFixture(t)
	new(orderModel).setup(g)
	cfg.Journal = twime.NewGuardedJournal(&pausedJournal{fail: true})
	r, err := exerciseOrders(t.Context(), cfg, p)
	if err == nil || r.Journal.Dropped == 0 || !strings.Contains(err.Error(), "journal") {
		t.Fatal("missing journal error at termination", r, err)
	}
}

type failingOrderJournal struct {
	remaining int
}

func (w *failingOrderJournal) Write(b []byte) (int, error) {
	if bytes.HasPrefix(b, []byte("NewOrderSingle (")) || bytes.HasPrefix(b, []byte("OrderReplaceRequest (")) {
		w.remaining--
		if w.remaining == 0 {
			return 0, errors.New("test journal failure")
		}
	}
	return len(b), nil
}

func TestOrdersCancelAfterJournalFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		failAt int
	}{
		{"before addressed cancel", 2},
		{"before replace", 4},
		{"before mass cancels", 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, cfg, p, _ := orderFixture(t)
			cfg.Journal = twime.NewGuardedJournal(&failingOrderJournal{remaining: tc.failAt})
			g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
				// Make the writer failure visible before the gateway acknowledges the request.
				if f.Template() == twime.TemplateNewOrderSingle || f.Template() == twime.TemplateOrderReplaceRequest {
					_, _ = cfg.Journal.Status()
				}
				return cancelSix(g, f)
			})
			_, err := exerciseOrders(t.Context(), cfg, p)
			_, journalErr := cfg.Journal.Status()
			if journalErr == nil || !errors.Is(err, journalErr) {
				t.Fatal("missing journal failure", err)
			}
			g.Expect(twime.TemplateEstablish, time.Second)
			g.Expect(twime.TemplateNewOrderSingle, time.Second)
			g.Expect(twime.TemplateNewOrderSingle, time.Second)
			g.Expect(twime.TemplateOrderCancelRequest, time.Second)
			if tc.failAt >= 4 {
				g.Expect(twime.TemplateNewOrderSingle, time.Second)
				g.Expect(twime.TemplateNewOrderSingle, time.Second)
			}
			if tc.failAt == 5 {
				g.Expect(twime.TemplateOrderReplaceRequest, time.Second)
				g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
				g.Expect(twime.TemplateOrderMassCancelRequest, time.Second)
			}
			g.Expect(twime.TemplateTerminate, time.Second)
		})
	}
}

func TestOrdersUnconfirmedMassCancel(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*twime.OrderCancelResponse)
	}{
		{"zero summaries", nil},
		{"missing mass flag", func(r *twime.OrderCancelResponse) { r.Flags = 0 }},
		{"conflicting cause", func(r *twime.OrderCancelResponse) { r.Flags |= twime.FlagCOD }},
		{"wrong session", func(r *twime.OrderCancelResponse) { r.TradingSessionID++ }},
		{"old option ID", func(r *twime.OrderCancelResponse) {
			if r.OrderQty == 10 {
				r.OrderID--
			}
		}},
		{"wrong remainder", func(r *twime.OrderCancelResponse) { r.OrderQty++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, cfg, p, log := orderFixture(t)
			if tc.change == nil {
				g.SetScript(cancelSix) // Gateway returns two zero summaries, no individual cancels.
			} else {
				model := orderModel{changeCancel: tc.change}
				model.setup(g)
			}
			r, err := exerciseOrders(t.Context(), cfg, p)
			if err == nil || !strings.Contains(err.Error(), "2-7") || r.Journal.ServerEnds != 1 ||
				strings.Count(log.String(), "OrderMassCancelRequest (") != 2 {
				t.Fatal("expected both mass cancels and failed reconciliation", r, err)
			}
		})
	}
}

func TestOrdersInvalidAddressedCancel(t *testing.T) {
	for _, tc := range []struct {
		name    string
		flags   twime.Flags
		session int32
	}{
		{"missing flag", 0, twimetest.AccountSession},
		{"mass cancel", twime.FlagCancel | twime.FlagMassCancel, twimetest.AccountSession},
		{"disconnect", twime.FlagCancel | twime.FlagCOD, twimetest.AccountSession},
		{"wrong session", twime.FlagCancel, twimetest.AccountSession + 1},
		{"already partially filled", twime.FlagCancel, twimetest.AccountSession},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, cfg, p, _ := orderFixture(t)
			g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
				if f.Template() != twime.TemplateOrderCancelRequest {
					return false
				}
				r := sixLotResponse(f)
				r.Flags, r.TradingSessionID = tc.flags, tc.session
				if tc.name == "already partially filled" {
					g.Push(twime.ExecutionSingleReport{
						TradingSessionID: r.TradingSessionID, OrderID: r.OrderID, SecurityID: p.futureID,
						Side: twime.SideBuy, LastPx: p.futurePrice, LastQty: 1, OrderQty: 5, TrdMatchID: 8,
					})
				}
				g.Push(r)
				return true
			})
			r, err := exerciseOrders(t.Context(), cfg, p)
			if err == nil || !strings.Contains(err.Error(), "2-3") || r.Journal.Transmitted != 6 {
				t.Fatal("invalid addressed cancellation accepted", r, err)
			}
		})
	}
}

func TestOrdersRequireGuardedJournal(t *testing.T) {
	_, cfg, p, log := orderFixture(t)
	cfg.Journal = twime.NewJournal(log)
	r, err := exerciseOrders(t.Context(), cfg, p)
	if err == nil || r.Connections != 0 || log.Len() != 0 {
		t.Fatal("unguarded session started", r, err)
	}
}

func TestOrdersRejectDuringBlockedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, cfg, p, _ := orderFixture(t)
		release := make(chan struct{})
		defer close(release)
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() == twime.TemplateSequence {
				<-release
				return true
			}
			return false
		})
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 2*orderTimeout)
		defer cancel()
		done := make(chan struct{})
		var r result
		var err error
		go func() {
			defer close(done)
			r, err = exerciseOrders(ctx, cfg, p)
		}()
		synctest.Wait() // The gateway is not reading the first order.
		g.Push(twime.BusinessMessageReject{ClOrdID: 1, OrdRejReason: 42})
		<-done
		if err == nil || !strings.Contains(err.Error(), "OrdRejReason=42") ||
			time.Since(start) != orderTimeout || r.Journal.Rejections != 1 || r.Journal.TransportErrors != 1 {
			t.Fatal("reject disarmed the write deadline", time.Since(start), r, err)
		}
	})
}

type stalledOrderWriter struct {
	release chan struct{}
}

func (w stalledOrderWriter) Write(b []byte) (int, error) {
	if bytes.HasPrefix(b, []byte("NewOrderSingle (")) {
		<-w.release
	}
	return len(b), nil
}

func TestOrdersStalledJournal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, cfg, p, _ := orderFixture(t)
		new(orderModel).setup(g)
		release := make(chan struct{})
		cfg.Journal = twime.NewGuardedJournal(stalledOrderWriter{release})
		done := make(chan struct{})
		var r result
		var err error
		go func() {
			defer close(done)
			r, err = exerciseOrders(t.Context(), cfg, p)
		}()
		synctest.Wait()
		stats, _ := cfg.Journal.Snapshot()
		if stats.Transmitted != 11 || stats.Sent >= stats.Transmitted {
			t.Error("journal blocked the order flow", stats)
		}
		select {
		case <-done:
			t.Error("returned before final journal flush")
		default:
		}
		close(release)
		<-done
		if err != nil || r.Journal.Sent != 11 || r.Journal.ServerEnds != 1 {
			t.Fatal("failed to drain journal", r, err)
		}
	})
}

func TestOrdersMassCancelEvidence(t *testing.T) {
	req := twime.OrderMassCancelRequest{ClOrdID: 11}
	p := placedOrder{orderKey: orderKey{5, 6}, client: 7, security: 8, qty: 5}
	part := twime.ExecutionSingleReport{
		TradingSessionID: p.session, OrderID: p.order, ClOrdID: p.client, SecurityID: p.security,
		Side: twime.SideBuy, TrdMatchID: 1, LastQty: 2, LastPx: 100000, OrderQty: 3,
	}
	last := part
	last.TrdMatchID, last.LastQty, last.OrderQty = 2, 3, 0
	cancel := twime.OrderCancelResponse{
		ClOrdID: req.ClOrdID, TradingSessionID: p.session, OrderID: p.order,
		Flags: twime.FlagMassCancel, OrderQty: 3,
	}
	byOrder := cancel
	byOrder.ClOrdID = p.client
	foreign := cancel
	foreign.ClOrdID = 8
	conflict := last
	conflict.TrdMatchID = part.TrdMatchID
	for _, tc := range []struct {
		name    string
		fills   []twime.ExecutionSingleReport
		cancels []twime.OrderCancelResponse
		total   int32
		valid   bool
	}{
		{"filled with zero summary", []twime.ExecutionSingleReport{part, last}, nil, 0, true},
		{"partial with remainder", []twime.ExecutionSingleReport{part, part}, []twime.OrderCancelResponse{cancel}, 1, true},
		{"cancel carries order ClOrdID", []twime.ExecutionSingleReport{part, part}, []twime.OrderCancelResponse{byOrder}, 1, true},
		{"foreign cancel ClOrdID", []twime.ExecutionSingleReport{part, part}, []twime.OrderCancelResponse{foreign}, 1, false},
		{"unconfirmed remainder", []twime.ExecutionSingleReport{part}, nil, 0, false},
		{"summary only", []twime.ExecutionSingleReport{part}, nil, 1, false},
		{"wrong count", []twime.ExecutionSingleReport{part}, []twime.OrderCancelResponse{cancel}, 0, false},
		{"duplicate cancel", []twime.ExecutionSingleReport{part}, []twime.OrderCancelResponse{cancel, cancel}, 2, false},
		{"missing first fill", []twime.ExecutionSingleReport{last}, nil, 0, false},
		{"conflicting fill", []twime.ExecutionSingleReport{part, conflict}, nil, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := orderReply{fills: tc.fills, cancels: tc.cancels}
			a.MassCancel = twime.OrderMassCancelResponse{ClOrdID: req.ClOrdID, TotalAffectedOrders: tc.total}
			if err := a.verifyMassCancel(req, []placedOrder{p}); (err == nil) != tc.valid {
				t.Fatalf("valid=%t, err=%v", tc.valid, err)
			}
		})
	}
}

func TestOrdersReplaceModeZeroAfterFill(t *testing.T) {
	for _, tc := range []struct {
		name       string
		filled     uint32
		left       uint32
		forgeReply bool
		cancelQty  uint32
		wantErr    string
	}{
		{"keep remainder", 4, 6, false, 6, ""},
		{"echo original quantity", 4, 6, true, 10, "2-5"},
		{"inconsistent fill", 4, 7, false, 7, "2-5"},
		{"fully filled", 10, 0, true, 0, "2-5"},
		{"cancel original quantity", 4, 6, false, 10, "2-7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, cfg, p, log := orderFixture(t)
			var model orderModel
			model.onReplace = func(old twimetest.AcceptedOrder, id uint64) bool {
				// The predecessor trades after the request but before the reply.
				g.Push(twime.ExecutionSingleReport{
					ClOrdID: old.ClientID, OrderID: old.OrderID, SecurityID: old.SecurityID,
					Side: twime.SideBuy, TradingSessionID: twimetest.AccountSession, TrdMatchID: 9,
					LastPx: old.PriceMantissa, LastQty: tc.filled, OrderQty: tc.left,
				})
				if !tc.forgeReply {
					return false
				}
				g.Push(twime.OrderReplaceResponse{
					ClOrdID: id, PrevOrderID: old.OrderID, OrderID: old.OrderID + 1,
					TradingSessionID: twimetest.AccountSession, Flags: twime.FlagReplace,
					Price: p.replacePrice, OrderQty: tc.cancelQty,
				})
				return true
			}
			model.changeCancel = func(c *twime.OrderCancelResponse) {
				if c.OrderQty == 10 {
					c.OrderQty = tc.cancelQty
				}
			}
			model.setup(g)
			out, err := exerciseOrders(t.Context(), cfg, p)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("want failure at %s, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil || out.Count != 12 || strings.Count(log.String(), "OrderMassCancelRequest (") != 2 {
				t.Fatalf("incomplete replacement and cancellation: %+v %v", out, err)
			}
		})
	}
}

func TestOrdersReplaceModeZeroLateFill(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cancelQty uint32
		newFirst  bool
		conflict  bool
		wantErr   string
	}{
		{"late fill and replays", 5, false, false, ""},
		{"stale cancellation", 6, false, false, "unexpected cancel"},
		{"successor trades first", 3, true, false, ""},
		{"conflicting replay", 5, false, true, "conflicting execution"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, cfg, p, _ := orderFixture(t)
			var first twime.ExecutionSingleReport
			var model orderModel
			model.onReplace = func(old twimetest.AcceptedOrder, _ uint64) bool {
				first = twime.ExecutionSingleReport{
					ClOrdID: old.ClientID, OrderID: old.OrderID, SecurityID: old.SecurityID,
					Side: twime.SideBuy, TradingSessionID: twimetest.AccountSession, TrdMatchID: 9,
					LastPx: old.PriceMantissa, LastQty: 4, OrderQty: 6,
				}
				g.Push(first)
				return false
			}
			model.changeCancel = func(c *twime.OrderCancelResponse) {
				if c.OrderQty != 10 {
					return
				}
				// Replay the pre-replacement fill, then deliver a late match twice.
				g.Push(first)
				late := first
				late.TrdMatchID, late.LastQty, late.OrderQty = 10, 1, 5
				if tc.newFirst {
					// The same match number on a different OrderID is distinct.
					next := late
					next.OrderID, next.ClOrdID = c.OrderID, c.ClOrdID
					next.LastPx, next.LastQty, next.OrderQty = p.replacePrice, 2, 4
					g.Push(next)
				}
				g.Push(late)
				if tc.conflict {
					late.LastPx++
				}
				g.Push(late)
				c.OrderQty = tc.cancelQty
			}
			model.setup(g)
			_, err := exerciseOrders(t.Context(), cfg, p)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "2-7") || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("want 2-7 %s, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestOrdersReplaceIDCollision(t *testing.T) {
	g, cfg, p, log := orderFixture(t)
	var single int64
	g.OnAccepted(func(order twimetest.AcceptedOrder) bool {
		if order.Quantity == 1 {
			single = order.OrderID
		}
		return true
	})
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() != twime.TemplateOrderReplaceRequest {
			return cancelSix(g, f)
		}
		g.Push(twime.OrderReplaceResponse{
			ClOrdID: twimetest.ClOrdID(f), OrderID: single, PrevOrderID: int64(binary.LittleEndian.Uint64(f.Body[8:])),
			TradingSessionID: twimetest.AccountSession, Price: p.replacePrice, OrderQty: 10, Flags: twime.FlagReplace,
		})
		return true
	})
	_, err := exerciseOrders(t.Context(), cfg, p)
	if err == nil || !strings.Contains(err.Error(), "2-5") || strings.Contains(log.String(), "OrderMassCancelRequest (") {
		t.Fatal("replacement reused the other option order ID", err)
	}
}

func TestSameExpireDate(t *testing.T) {
	msk := time.FixedZone("MSK", 3*3600)
	requested := twime.TimestampOf(time.Date(2026, 12, 28, 23, 59, 59, 0, msk))
	normalized := twime.TimestampOf(time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC))
	previous := twime.TimestampOf(time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC))
	cases := []struct {
		name                string
		requested, response uint64
		want                bool
	}{
		{"echo", requested, requested, true},
		{"normalized UTC midnight", requested, normalized, true},
		{"other day", requested, previous, false},
		{"day order", twime.NullTimestamp, twime.NullTimestamp, true},
		{"missing expiry", requested, twime.NullTimestamp, false},
		{"unexpected expiry", twime.NullTimestamp, normalized, false},
	}
	for _, c := range cases {
		if got := sameExpireDate(c.requested, c.response); got != c.want {
			t.Errorf("%s: sameExpireDate(%d, %d) = %v, want %v", c.name, c.requested, c.response, got, c.want)
		}
	}
}
