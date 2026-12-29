package forts

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/sbe"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func pipeClient(t testing.TB, j *moex.TWIMEJournal, guard TWIMESendGuard) *Client {
	t.Helper()
	cfg := moex.DefaultConfig()
	cfg.TWIME.Addr = "pipe"
	cfg.TWIME.Credentials = "TEST"
	cfg.TWIME.Account = twAccount
	cfg.TWIME.KeepaliveInterval = time.Minute
	cfg.TWIME.Journal = j
	root, err := moex.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c := NewClient(root)
	c.SetSecurityID(twSymbol, twSecurityID)
	if err := c.SetTWIMESendGuard(guard); err != nil {
		t.Fatal(err)
	}
	return c
}

func connectPipe(t *testing.T, c *Client, g *twimetest.Gateway, conn net.Conn) *twimeLeg {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := c.ConnectTWIMEConn(ctx, conn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	g.Expect(twime.TemplateEstablish, time.Second)
	return c.twime()
}

func pipeOrder(id string) types.CreateOrderRequest {
	return types.CreateOrderRequest{ClientOrderID: id, Symbol: twSymbol, Price: decimal.NewFromInt(1), Quantity: 1, Side: types.SideBuy}
}

type faultConn struct {
	net.Conn
	mode string
}

func (c faultConn) Write(b []byte) (int, error) {
	h, err := sbe.DecodeHeader(b)
	if err != nil || h.TemplateID != twime.TemplateNewOrderSingle {
		return c.Conn.Write(b)
	}
	switch c.mode {
	case "zero":
		return 0, io.ErrClosedPipe
	case "prefix":
		return c.Conn.Write(b[:len(b)-1])
	case "prefix-timeout":
		n, err := c.Conn.Write(b[:len(b)-1])
		if err != nil {
			return n, err
		}
		return n, os.ErrDeadlineExceeded
	case "full-error":
		n, _ := c.Conn.Write(b)
		return n, io.ErrClosedPipe
	default:
		return c.Conn.Write(b)
	}
}

func TestTWIMECancelAfterEmptyBook(t *testing.T) {
	for _, when := range []string{"before cancel", "during guard", "other session"} {
		t.Run(when, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, conn := twimetest.NewPipe(t)
				var clearBook twime.EmptyBook
				var grants int
				c := pipeClient(t, nil, func(_ context.Context, template uint16, _ uint64) bool {
					if template == twime.TemplateOrderCancelRequest {
						grants++
						if when == "during guard" {
							g.Push(clearBook)
							synctest.Wait()
						}
					}
					return true
				})
				leg := connectPipe(t, c, g, conn)
				tr := c.Trading()
				o, err := tr.CreateOrder(t.Context(), pipeOrder("41"))
				if err != nil {
					t.Fatal(err)
				}
				g.Expect(twime.TemplateNewOrderSingle, time.Second)
				clearBook.TradingSessionID = o.TradingSessionID
				if when == "other session" {
					clearBook.TradingSessionID++
				}
				if when != "during guard" {
					g.Push(clearBook)
					synctest.Wait()
				}
				_, err = tr.CancelOrder(t.Context(), types.CancelOrderRequest{ClientOrderID: "42", OrderID: o.OrderID})
				if when == "other session" {
					if err != nil {
						t.Fatal(err)
					}
					g.Expect(twime.TemplateOrderCancelRequest, time.Second)
					return
				}
				select {
				case f := <-g.Inbound():
					t.Fatalf("sent template %d after EmptyBook", f.Template())
				default:
				}
				if !moex.IsInvalidRequest(err) || len(tr.GetOpenOrders("")) != 0 || len(c.TWIMEUncertainIDs()) != 0 {
					t.Fatal("expected local refusal for cleared order", err)
				}
				if when == "before cancel" && grants != 0 {
					t.Fatal("requested permit for cleared order")
				}
				if when == "during guard" && (grants != 1 || !errors.Is(err, ErrTWIMESendRevoked)) {
					t.Fatal("unexpected cancel authorization", grants, err)
				}
				checkNoWaiters(t, leg)
			})
		})
	}
}

func BenchmarkTWIMEAuthorizeCancel(b *testing.B) {
	c := pipeClient(b, nil, nil)
	l := twimeLeg{c: c, guard: func(context.Context, uint16, uint64) bool { return true }}
	c.initTWIMERequestsLocked()
	c.openOrders[410] = &types.OrderInfo{OrderID: 410, LeavesQty: 1}
	req := twimePending{kind: twimeReqCancel, orderID: 410}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		c.twimeIntents[42] = req
		if !l.authorize(ctx, twime.TemplateOrderCancelRequest, 42) {
			b.Fatal("valid cancellation refused")
		}
	}
}

func checkNoWaiters(t *testing.T, l *twimeLeg) {
	t.Helper()
	l.c.twimeRequestsMu.Lock()
	defer l.c.twimeRequestsMu.Unlock()
	for id := range l.c.twimeIntents {
		if !slices.Contains(l.c.twimeUncertain, id) {
			t.Fatalf("orphaned terms for %d", id)
		}
	}
	l.orderCorrelator.mu.Lock()
	defer l.orderCorrelator.mu.Unlock()
	l.cancelCorrelator.mu.Lock()
	defer l.cancelCorrelator.mu.Unlock()
	l.massCancelCorrelator.mu.Lock()
	defer l.massCancelCorrelator.mu.Unlock()
	if len(l.orderCorrelator.pending)+len(l.cancelCorrelator.pending)+len(l.massCancelCorrelator.pending) != 0 {
		t.Fatal("request still registered")
	}
}

func TestPipeSocketOutcome(t *testing.T) {
	for _, mode := range []string{"zero", "prefix", "prefix-timeout", "full-error", "drop-after-full"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			j := moex.NewGuardedTWIMEJournal(io.Discard)
			c := pipeClient(t, j, nil)
			g, conn := twimetest.NewPipe(t)
			g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
				if f.Template() != twime.TemplateNewOrderSingle {
					return false
				}
				if mode == "drop-after-full" {
					g.Drop()
				}
				return true
			})
			l := connectPipe(t, c, g, faultConn{conn, mode})
			req := pipeOrder("41")
			// Pause watch between failing the order waiter and failing
			// the other waiters. Retirement must not be visible in that interval.
			if mode == "drop-after-full" {
				l.cancelCorrelator.mu.Lock()
			}
			_, sendErr := c.Trading().CreateOrder(ctx, req)
			if mode == "drop-after-full" {
				select {
				case <-l.retired:
					t.Error("retired before waiter cleanup")
				default:
				}
				l.cancelCorrelator.mu.Unlock()
			}
			if mode == "prefix-timeout" && (ctx.Err() != nil || !errors.Is(sendErr, os.ErrDeadlineExceeded) || errors.Is(sendErr, context.DeadlineExceeded)) {
				t.Error("lost transport cause or misreported caller deadline", sendErr, ctx.Err())
			}
			if !moex.IsNetwork(sendErr) {
				t.Fatal(sendErr)
			}
			select {
			case <-l.retired:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			checkNoWaiters(t, l)
			if c.TWIMEState().Connected {
				t.Fatal("automatic reconnect")
			}
			full := mode == "full-error" || mode == "drop-after-full"
			select {
			case <-g.Closed():
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			transmitted := uint64(1) // Establish
			if full {
				transmitted++
				if twimetest.ClOrdID(g.Expect(twime.TemplateNewOrderSingle, time.Second)) != 41 {
					t.Fatal("wrong request")
				}
			}
			if len(g.Inbound()) != 0 {
				t.Fatal("extra frame before filtering")
			}
			stats, err := j.Status()
			if stats.Sent != 2 || stats.Enqueued != 2 || stats.Transmitted != transmitted ||
				(err != nil) != (mode != "drop-after-full") || (stats.TransportErrors == 1) != (err != nil) {
				t.Fatal(stats, err)
			}
			var want []uint64
			if mode != "zero" {
				want = []uint64{41}
			}
			if ids := c.TWIMEUncertainIDs(); !slices.Equal(ids, want) {
				t.Fatal(ids)
			}
			next, pipe := twimetest.NewPipe(t)
			nextLeg := connectPipe(t, c, next, pipe)
			if mode != "zero" {
				if _, err := c.Trading().CreateOrder(ctx, req); !errors.Is(err, ErrTWIMERequestReserved) {
					t.Fatal("retry not fenced", err)
				}
				req = pipeOrder("42")
			}
			info, err := c.Trading().CreateOrder(ctx, req)
			if err != nil || info.ClientOrderID != req.ClientOrderID {
				t.Fatal(info, err)
			}
			if f := next.Expect(twime.TemplateNewOrderSingle, time.Second); clOrdKey(twimetest.ClOrdID(f)) != req.ClientOrderID {
				t.Fatal("unexpected retry on wire")
			}
			checkNoWaiters(t, nextLeg)
			if !slices.Equal(c.TWIMEUncertainIDs(), want) || len(next.Inbound()) != 0 {
				t.Fatal("reservation lost or repeated order")
			}
		})
	}
}

func TestPipeDuplicateDuringWait(t *testing.T) {
	g, conn := twimetest.NewPipe(t)
	g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
		return f.Template() == twime.TemplateNewOrderSingle
	})
	c := pipeClient(t, nil, nil)
	l := connectPipe(t, c, g, conn)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := pipeOrder("41")
	result := make(chan error, 1)
	go func() {
		_, err := c.Trading().CreateOrder(ctx, req)
		result <- err
	}()
	g.Expect(twime.TemplateNewOrderSingle, time.Second)
	if _, err := c.Trading().CancelOrder(ctx, types.CancelOrderRequest{OrderID: 2, Symbol: twSymbol, ClientOrderID: "41"}); !errors.Is(err, ErrTWIMERequestReserved) {
		t.Fatal(err)
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := c.Trading().CreateOrder(t.Context(), req); !errors.Is(err, ErrTWIMERequestReserved) {
		t.Fatal(err)
	}
	l.orderCorrelator.mu.Lock()
	defer l.orderCorrelator.mu.Unlock()
	if len(l.orderCorrelator.pending) != 0 || !slices.Equal(c.TWIMEUncertainIDs(), []uint64{41}) || len(g.Inbound()) != 0 {
		t.Fatal("waiter or duplicate after timeout")
	}
}

// A local gateway owns the epoch, deadline and remaining CHASE checks.
// Revocation and one-shot grants use the same lock.
type pipeGuard struct {
	mu    sync.Mutex
	epoch uint64
	until time.Time
	left  int
	calls []uint64
}

func (p *pipeGuard) grant(_ context.Context, _ uint16, id uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, id)
	if p.epoch != 1 || !time.Now().Before(p.until) || p.left == 0 {
		return false
	}
	p.left--
	return true
}

func TestPipeRevocationAndRetry(t *testing.T) {
	g, conn := twimetest.NewPipe(t)
	p := &pipeGuard{epoch: 1, until: time.Now().Add(time.Minute), left: 2}
	c := pipeClient(t, nil, p.grant)
	l := connectPipe(t, c, g, conn)
	if err := c.SetTWIMESendGuard(nil); err == nil {
		t.Fatal("guard removed from active connection")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	// Emulated replacement: cancel succeeds, then the epoch changes.
	_, err := c.Trading().CancelOrder(ctx, types.CancelOrderRequest{OrderID: 1, Symbol: twSymbol, ClientOrderID: "11"})
	if err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateOrderCancelRequest, time.Second)
	p.mu.Lock()
	p.epoch++
	p.mu.Unlock()
	for i := 0; i < 2; i++ {
		if _, err := c.Trading().CreateOrder(ctx, pipeOrder("12")); !errors.Is(err, ErrTWIMESendRevoked) || !moex.IsInvalidRequest(err) {
			t.Fatal(err)
		}
		checkNoWaiters(t, l)
	}
	p.mu.Lock()
	p.epoch, p.until = 1, time.Now().Add(-time.Second)
	p.mu.Unlock()
	if _, err := c.Trading().ModifyOrder(ctx, types.ModifyOrderRequest{ClientOrderID: "13", OrderID: 2, Symbol: twSymbol, NewPrice: decimal.NewFromInt(1)}); !errors.Is(err, ErrTWIMESendRevoked) {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// The next raw frame must be Terminate, including before deduplication.
	g.Expect(twime.TemplateTerminate, time.Second)
	if !slices.Equal(p.calls, []uint64{11, 12, 12, 13}) || p.left != 1 || len(c.TWIMEUncertainIDs()) != 0 {
		t.Fatal(p.calls, p.left)
	}
	checkNoWaiters(t, l)
}

// Pause the sender as it enters the budget wait, before it can observe Done.
type pacedSendContext struct {
	context.Context
	pacer *twime.Pacer
	pause func()
}

func (ctx pacedSendContext) Done() <-chan struct{} {
	if ctx.pacer.Waits() != 0 {
		ctx.pause()
	}
	return ctx.Context.Done()
}

func TestPipeLateTerminatePreservesNetworkError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, conn := twimetest.NewPipe(t)
		c := pipeClient(t, nil, nil)
		c.cfg.TWIME.TradingRate = 1
		l := connectPipe(t, c, g, conn)
		if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder("41")); err != nil {
			t.Fatal(err)
		}
		g.Expect(twime.TemplateNewOrderSingle, time.Second)
		ctx := pacedSendContext{Context: t.Context(), pacer: l.sess.Pacer(), pause: sync.OnceFunc(func() {
			g.Drop()
			<-l.sess.Done()
			if err := l.sess.Terminate(t.Context()); err != l.sess.Err() {
				t.Fatal("late Terminate", err)
			}
		})}
		_, err := c.Trading().CreateOrder(ctx, pipeOrder("42"))
		cause := l.sess.Err()
		if cause == nil || !moex.IsNetwork(err) || !errors.Is(err, cause) || errors.Is(err, ErrTWIMEClosing) {
			t.Fatalf("paced order: %v, session: %v", err, cause)
		}
		checkNoWaiters(t, l)
	})
}

func TestPipeCloseRejectsPacedOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, conn := twimetest.NewPipe(t)
		c := pipeClient(t, nil, nil)
		c.cfg.TWIME.TradingRate = 1
		l := connectPipe(t, c, g, conn)
		if _, err := c.Trading().CreateOrder(t.Context(), pipeOrder("41")); err != nil {
			t.Fatal(err)
		}
		g.Expect(twime.TemplateNewOrderSingle, time.Second)
		sent := make(chan error, 1)
		go func() {
			_, err := c.Trading().CreateOrder(t.Context(), pipeOrder("42"))
			sent <- err
		}()
		synctest.Wait()
		if state := c.TWIMEState(); state.Waits != 1 || state.PendingBudget != 1 {
			t.Fatal("second order did not wait for budget", state)
		}

		// Withhold only the acknowledgement. Keep reading any late writes.
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
			return f.Template() == twime.TemplateTerminate
		})
		closed := make(chan error, 1)
		go func() { closed <- c.Close() }()
		g.Expect(twime.TemplateTerminate, time.Second)
		synctest.Wait()
		select {
		case err := <-sent:
			if !errors.Is(err, ErrTWIMEClosing) || !moex.IsInvalidRequest(err) {
				t.Errorf("paced order during Terminate: %v", err)
			}
		default:
			t.Error("paced order still waiting during Terminate")
		}
		if _, err := c.Trading().CancelFutures(t.Context(), twAccount); !errors.Is(err, ErrTWIMEClosing) {
			t.Errorf("new cancellation during Terminate: %v", err)
		}
		// Let the original budget window expire before acknowledging.
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case f := <-g.Inbound():
			t.Errorf("received %s after Terminate", twime.TemplateName(f.Template()))
		default:
		}
		if !c.TWIMEState().Closing || len(c.TWIMEUncertainIDs()) != 0 {
			t.Error("unexpected retirement or uncertain send")
		}
		checkNoWaiters(t, l)
		g.Push(twime.Terminate{Code: twime.TerminationFinished})
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		if err := l.sess.Send(t.Context(), twime.NewOrderSingle{ClOrdID: 43}); !errors.Is(err, twime.ErrClosed) {
			t.Fatalf("send after handshake: %v", err)
		}
	})
}

func TestPipeRevocationReleasesBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, conn := twimetest.NewPipe(t)
		c := pipeClient(t, nil, func(_ context.Context, template uint16, _ uint64) bool {
			return template == twime.TemplateOrderCancelRequest
		})
		c.cfg.TWIME.TradingRate = 1
		l := connectPipe(t, c, g, conn)
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if _, err := c.Trading().CreateOrder(ctx, pipeOrder("41")); !errors.Is(err, ErrTWIMESendRevoked) {
			t.Fatal(err)
		}
		if _, err := c.Trading().CancelOrder(ctx, types.CancelOrderRequest{ClientOrderID: "42", OrderID: 1, Symbol: twSymbol}); err != nil {
			t.Fatal(err)
		}
		g.Expect(twime.TemplateOrderCancelRequest, time.Second)
		if state := c.TWIMEState(); state.PendingBudget != 1 || state.Waits != 0 {
			t.Fatal(state)
		}
		checkNoWaiters(t, l)
	})
}

// The stalled gateway must not trigger server silence before the 10s write limit.
const blockedWriteKeepaliveMS = 10000

func TestPipeCloseBlockedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, conn := twimetest.NewPipe(t)
		g.SetKeepalive(blockedWriteKeepaliveMS)
		c := pipeClient(t, nil, nil)
		l := connectPipe(t, c, g, conn)
		release := make(chan struct{})
		defer close(release)
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() == twime.TemplateSequence {
				<-release
				return true
			}
			return false
		})
		if err := l.sess.Send(t.Context(), twime.Sequence{NextSeqNo: twime.NullUint64}); err != nil {
			t.Fatal(err)
		}
		g.Expect(twime.TemplateSequence, time.Second)
		sent := make(chan error, 1)
		go func() {
			_, err := c.Trading().CreateOrder(t.Context(), pipeOrder("41"))
			sent <- err
		}()
		synctest.Wait()
		if len(sent) != 0 {
			t.Fatal("order did not block")
		}
		queued := make(chan error, 1)
		go func() {
			_, err := c.Trading().CreateOrder(t.Context(), pipeOrder("42"))
			queued <- err
		}()
		synctest.Wait()
		// A status sample may be waiting for recMu behind the second order.
		// It must not pin the client lock needed by a cancel or Close.
		sampled := make(chan TWIMEState, 1)
		go func() { sampled <- c.TWIMEState() }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		_, err := c.Trading().CancelOrder(ctx, types.CancelOrderRequest{ClientOrderID: "43", OrderID: 1, Symbol: twSymbol})
		if !errors.Is(err, context.DeadlineExceeded) || moex.IsNetwork(err) || time.Since(start) != time.Second {
			t.Errorf("CancelOrder: %v after %v", err, time.Since(start))
		}
		start = time.Now()
		err = c.Close()
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 3*time.Second {
			t.Fatalf("Close: %v after %v", err, time.Since(start))
		}
		if err := <-sent; err == nil || len(c.TWIMEUncertainIDs()) != 0 {
			t.Fatal("zero-byte write", err, c.TWIMEUncertainIDs())
		}
		if err := <-queued; !errors.Is(err, ErrTWIMEClosing) {
			t.Error("queued order", err)
		}
		<-sampled
		if !errors.Is(c.TWIMEState().Err, context.DeadlineExceeded) || len(g.Inbound()) != 0 {
			t.Fatal(c.TWIMEState(), len(g.Inbound()))
		}
		checkNoWaiters(t, l)
	})
}

func TestPipeGapDuringTerminateKeepsSentOrderUncertain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, conn := twimetest.NewPipe(t)
		c := pipeClient(t, nil, nil)
		l := connectPipe(t, c, g, conn)
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
			return f.Template() == twime.TemplateNewOrderSingle || f.Template() == twime.TemplateTerminate
		})
		sent := make(chan error, 1)
		go func() {
			_, err := c.Trading().CreateOrder(t.Context(), pipeOrder("41"))
			sent <- err
		}()
		g.Expect(twime.TemplateNewOrderSingle, time.Second)
		closed := make(chan error, 1)
		go func() { closed <- c.Close() }()
		g.Expect(twime.TemplateTerminate, time.Second)
		g.Push(twime.Sequence{NextSeqNo: 2})
		if err := <-sent; !moex.IsNetwork(err) || !errors.Is(err, twime.ErrRecovery) || errors.Is(err, ErrTWIMEClosing) {
			t.Error("sent order reported as unsent", err)
		}
		if err := <-closed; !errors.Is(err, twime.ErrRecovery) || errors.Is(err, ErrTWIMEClosing) {
			t.Error("incorrect termination error", err)
		}
		state := c.TWIMEState()
		if !errors.Is(state.Err, twime.ErrRecovery) || state.Next != 1 || state.ServerNext != 2 ||
			!slices.Equal(c.TWIMEUncertainIDs(), []uint64{41}) || len(g.Inbound()) != 0 {
			t.Fatal("lost gap or sent order", state, c.TWIMEUncertainIDs(), len(g.Inbound()))
		}
		checkNoWaiters(t, l)
	})
}

func TestPipeWriteTimeoutCategory(t *testing.T) {
	for _, limit := range []time.Duration{time.Second, 15 * time.Second} {
		t.Run(limit.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, conn := twimetest.NewPipe(t)
				g.SetKeepalive(blockedWriteKeepaliveMS)
				c := pipeClient(t, nil, nil)
				l := connectPipe(t, c, g, conn)
				release := make(chan struct{})
				defer close(release)
				g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
					if f.Template() == twime.TemplateSequence {
						<-release // Do not read the order.
						return true
					}
					return false
				})
				if err := l.sess.Send(t.Context(), twime.Sequence{NextSeqNo: twime.NullUint64}); err != nil {
					t.Fatal(err)
				}
				g.Expect(twime.TemplateSequence, time.Second)
				ctx, cancel := context.WithTimeout(t.Context(), limit)
				defer cancel()
				start := time.Now()
				_, err := c.Trading().CreateOrder(ctx, pipeOrder("41"))
				if !moex.IsNetwork(err) || !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Error("missing socket timeout or network category", err)
				}
				if time.Since(start) != min(limit, 10*time.Second) || errors.Is(err, context.DeadlineExceeded) != (limit == time.Second) {
					t.Error("wrong deadline cause", err, time.Since(start))
				}
				<-l.retired
				if state := c.TWIMEState(); state.Connected || !errors.Is(state.Err, os.ErrDeadlineExceeded) || len(c.TWIMEUncertainIDs()) != 0 {
					t.Fatal("unexpected session state after zero-byte timeout", state, c.TWIMEUncertainIDs())
				}
				checkNoWaiters(t, l)
			})
		})
	}
}
