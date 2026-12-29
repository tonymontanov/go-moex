package twime

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type stalledSink struct {
	entered chan struct{}
	release chan struct{}
	buf     bytes.Buffer
	once    sync.Once
}

func (w *stalledSink) Write(b []byte) (int, error) {
	w.once.Do(func() {
		close(w.entered)
		<-w.release
	})
	return w.buf.Write(b)
}

type recordConn struct {
	net.Conn
	wire bytes.Buffer
}

func (c *recordConn) SetWriteDeadline(time.Time) error { return nil }

func (c *recordConn) Close() error { return nil }

func (c *recordConn) Write(b []byte) (int, error) { return c.wire.Write(b) }

func TestJournalStalledWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &stalledSink{entered: make(chan struct{}), release: make(chan struct{})}
		j := newJournal(w, true, 3)
		c := new(recordConn)
		s := sendSession(c, j)
		create := NewOrderSingle{ClOrdID: 1, Account: "FZ0001v"}
		cancel := OrderCancelRequest{ClOrdID: 2}
		if err := s.TrySend(create); err != nil {
			t.Fatal(err)
		}
		<-w.entered
		raw := NewOrderSingleResponse{ClOrdID: 1, OrderID: 101}.Append(nil)
		f, err := NewReader(bytes.NewReader(raw)).ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		j.received(s.done, f)
		clear(f.Body)
		if err := s.Send(t.Context(), cancel); err != nil {
			t.Fatal(err)
		}
		if stats, err := j.Snapshot(); err != nil || stats.Sent != 0 || stats.Received != 0 ||
			stats.Enqueued != 2 || stats.EnqueuedReceived != 1 || stats.Transmitted != 2 {
			t.Fatal(stats, err)
		}
		if !bytes.Equal(c.wire.Bytes(), cancel.Append(create.Append(nil))) {
			t.Fatal("wire blocked or reordered")
		}
		flushed := make(chan struct{})
		go func() { _, _ = j.Status(); close(flushed) }()
		synctest.Wait()
		select {
		case <-flushed:
			t.Fatal("barrier completed before Write")
		default:
		}
		close(w.release)
		<-flushed
		if stats, err := j.Status(); err != nil || stats.Sent != 2 || stats.Received != 1 || stats.Dropped != 0 {
			t.Fatal(stats, err)
		}
		lines := strings.Split(strings.TrimSpace(w.buf.String()), "\n")
		if len(lines) != 3 || !strings.HasPrefix(lines[0], "NewOrderSingle (") ||
			!strings.Contains(lines[0], "ClOrdID=1,") || !strings.Contains(lines[1], "OrderID=101,") ||
			!strings.HasPrefix(lines[2], "OrderCancelRequest (") {
			t.Fatal("lost order, redaction or buffer ownership")
		}
		// Exercise slot reuse after a clean drain.
		for i := 0; i < 4; i++ {
			if err := s.TrySend(cancel); err != nil {
				t.Fatal(err)
			}
			if stats, err := j.Status(); err != nil || stats.Sent != uint64(3+i) {
				t.Fatal(stats, err)
			}
		}
	})
}

func TestJournalAdmissionFailure(t *testing.T) {
	for _, missing := range []bool{false, true} {
		w := &stalledSink{entered: make(chan struct{}), release: make(chan struct{})}
		j := newJournal(w, true, 2)
		if missing {
			j = NewGuardedJournal(nil)
		}
		c := new(recordConn)
		s := sendSession(c, j)
		b, _ := testBudget(t, 3, 1)
		s.pacer = b.pacer
		cancel := OrderCancelRequest{ClOrdID: 1}
		if err := s.TrySend(cancel); err != nil {
			t.Fatal(err)
		}
		if !missing {
			<-w.entered
		}
		// One slot left. Publishing just the cancel would be incorrect.
		if err := s.TrySend(cancel, NewOrderSingle{ClOrdID: 2}); err != ErrJournalBlocked {
			t.Fatal(err)
		}
		if err := s.TrySend(OrderReplaceRequest{}); err != ErrJournalBlocked {
			t.Fatal(err)
		}
		if w, err := b.Check(1, 1); err != nil || w != 0 || s.pacer.InFlight() != 1 {
			t.Fatal("journal refusal retained capacity", w, err)
		}
		if err := s.TrySend(cancel); err != nil {
			t.Fatal(err)
		}
		close(w.release)
		stats, err := j.Status()
		if err == nil || !bytes.Equal(c.wire.Bytes(), cancel.Append(cancel.Append(nil))) ||
			stats.Transmitted != 2 || stats.Dropped+stats.Sent != 5 || stats.Enqueued != stats.Sent {
			t.Fatal(stats, err)
		}
		if !missing && (!errors.Is(err, errJournalFull) || stats.Sent != 1) {
			t.Fatal(stats, err)
		}
	}
}

func TestJournalDeadlineAfterAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		j := NewGuardedJournal(&buf)
		c := new(recordConn)
		s := sendSession(c, j)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		s.cfg.SendGuard = func(ctx context.Context, template uint16, id uint64) bool {
			if stats, _ := j.Snapshot(); stats.Enqueued != 1 {
				t.Fatal(stats)
			}
			<-ctx.Done()
			return true
		}
		if err := s.Send(ctx, NewOrderSingle{ClOrdID: 41}); err != context.DeadlineExceeded {
			t.Fatal(err)
		}
		stats, err := j.Status()
		if err != errJournalAborted || stats.Sent != 1 || stats.Transmitted != 0 || stats.Aborted != 1 ||
			!strings.Contains(buf.String(), "ClOrdID=41,") || c.wire.Len() != 0 {
			t.Fatal(stats, err, c.wire.Len())
		}
	})
}

func TestTerminateAfterFailurePreservesSendError(t *testing.T) {
	c := new(recordConn)
	s := sendSession(c, nil)
	s.fail(io.ErrUnexpectedEOF)
	if err := s.Terminate(t.Context()); err != io.ErrUnexpectedEOF {
		t.Fatal("late Terminate", err)
	}
	// A sender awakened by Done may only resume after Terminate returns.
	if err := s.interruptedSendErr(); err != io.ErrUnexpectedEOF {
		t.Error("interrupted send", err)
	}
	select {
	case <-s.closing:
		t.Error("published graceful shutdown after failure")
	default:
	}
	if s.terminating.Load() || c.wire.Len() != 0 {
		t.Error("started Terminate on a failed session")
	}
}

func TestTerminateDuringSendGuard(t *testing.T) {
	for _, penalty := range []time.Duration{0, 300 * time.Millisecond} {
		t.Run(penalty.String(), func(t *testing.T) {
			testTerminateDuringSendGuard(t, penalty)
		})
	}
}

func testTerminateDuringSendGuard(t *testing.T, penalty time.Duration) {
	synctest.Test(t, func(t *testing.T) {
		c := new(recordConn)
		j := NewGuardedJournal(io.Discard)
		s := sendSession(c, j)
		s.pacer = NewPacer(2, nil)
		entered := make(chan struct{})
		s.cfg.SendGuard = func(_ context.Context, template uint16, _ uint64) bool {
			if template == TemplateOrderCancelRequest {
				close(entered)
				<-s.closing
			}
			return true
		}
		closed := make(chan error, 1)
		go func() {
			<-entered
			s.pacer.Penalize(penalty)
			closed <- s.Terminate(t.Context())
		}()
		cancel := OrderCancelRequest{ClOrdID: 2}
		n, err := s.SendTracked(t.Context(), NewOrderSingle{ClOrdID: 1}, cancel)
		synctest.Wait()
		if got := s.pacer.Penalty(); got != penalty {
			t.Error("remaining penalty", got, "want", penalty)
		}
		if n != 0 || err != ErrClosing || s.pacer.InFlight() != 0 {
			t.Error("prepared batch", n, err, s.pacer.InFlight())
		}
		if err := s.TrySend(cancel); err != ErrClosing {
			t.Error("late cancellation", err)
		}
		s.fail(nil)
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		want := Terminate{Code: TerminationFinished}.Append(nil)
		stats, err := j.Status()
		if !bytes.Equal(c.wire.Bytes(), want) || err != errJournalAborted || stats.Aborted != 2 || stats.Transmitted != 1 {
			t.Fatal("wire or journal after Terminate", c.wire.Len(), stats, err)
		}
	})
}

func TestSendGuardAfterWriteLock(t *testing.T) {
	c := new(recordConn)
	s := sendSession(c, nil)
	s.pacer = NewPacer(100, nil)
	var epoch atomic.Uint64
	epoch.Store(1)
	var calls atomic.Int32
	s.cfg.SendGuard = func(context.Context, uint16, uint64) bool {
		calls.Add(1)
		return epoch.CompareAndSwap(1, 0)
	}
	s.writeMu.Lock()
	done := make(chan error, 1)
	go func() { done <- s.Send(t.Context(), NewOrderSingle{ClOrdID: 7}) }()
	waitForQueuedSender(t, s)
	if calls.Load() != 0 {
		t.Error("granted before write lock")
	}
	epoch.Store(2)
	s.writeMu.Unlock()
	if err := <-done; err != ErrSendRevoked || calls.Load() != 1 || c.wire.Len() != 0 {
		t.Fatal(err, calls.Load(), c.wire.Len())
	}
}

func waitForQueuedSender(t *testing.T, s *Session) {
	t.Helper()
	// writeApplication holds recMu while waiting for writeMu. The pacer
	// must already have been charged to exclude the first recovery check.
	deadline := time.Now().Add(time.Second)
	for {
		if s.pacer.InFlight() != 0 {
			if !s.recMu.TryLock() {
				break
			}
			s.recMu.Unlock()
		}
		if time.Now().After(deadline) {
			s.writeMu.Unlock()
			t.Fatal("sender never queued")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestTrySendPacerAfterWriteLock(t *testing.T) {
	for _, tc := range []struct {
		name          string
		reuse         bool
		penalty, want time.Duration
	}{
		{"penalty", false, 300 * time.Millisecond, 300 * time.Millisecond},
		{"reused slot", true, 0, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakeClock()
			c := new(recordConn)
			s := sendSession(c, nil)
			s.pacer = NewPacer(1, clk.now)
			s.writeMu.Lock()
			done := make(chan error, 1)
			go func() { done <- s.TrySend(OrderCancelRequest{ClOrdID: 1}) }()
			waitForQueuedSender(t, s)
			if tc.reuse {
				clk.advance(time.Second)
				if wait, err := s.pacer.Reserve(1); err != nil || wait != 0 {
					s.writeMu.Unlock()
					t.Fatal(wait, err)
				}
			}
			s.pacer.Penalize(tc.penalty)
			s.writeMu.Unlock()
			var be *BudgetError
			if err := <-done; !errors.As(err, &be) || be.Wait != tc.want || c.wire.Len() != 0 {
				t.Fatalf("want wait %v and no write, got %v and %d bytes", tc.want, err, c.wire.Len())
			}
			if used := s.pacer.InFlight(); (tc.reuse && used != 1) || (!tc.reuse && used != 0) {
				t.Fatal("wrong ticket refunded", used)
			}
		})
	}
}

func TestSendPacerAfterWriteLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := new(recordConn)
		j := NewGuardedJournal(io.Discard)
		s := sendSession(c, j)
		reserved := make(chan struct{})
		signal := sync.OnceFunc(func() { close(reserved) })
		s.pacer = NewPacer(1, func() time.Time {
			signal()
			return time.Now()
		})
		grants := 0
		s.cfg.SendGuard = func(context.Context, uint16, uint64) bool {
			grants++
			return grants == 1
		}
		msg := NewOrderSingle{ClOrdID: 1}
		s.writeMu.Lock()
		done := make(chan error, 1)
		go func() { done <- s.Send(t.Context(), msg) }()
		<-reserved
		// Penalize takes the pacer lock after reserve, before writeMu is released.
		const penalty = 300 * time.Millisecond
		start := time.Now()
		s.pacer.Penalize(penalty)
		s.writeMu.Unlock()
		synctest.Wait()
		if c.wire.Len() != 0 || grants != 0 || s.pacer.InFlight() != 0 {
			t.Error("premature send", c.wire.Len(), grants, s.pacer.InFlight())
		}
		if !s.writeMu.TryLock() {
			t.Fatal("held write lock during penalty")
		}
		s.writeMu.Unlock()
		if err := <-done; err != nil || time.Since(start) != penalty || grants != 1 || !bytes.Equal(c.wire.Bytes(), msg.Append(nil)) {
			t.Fatal(err, time.Since(start), grants, c.wire.Len())
		}
		if stats, err := j.Status(); err != nil || stats.Enqueued != 1 || stats.Transmitted != 1 {
			t.Fatal(stats, err)
		}
	})
}

func TestSendPacerDuringGuard(t *testing.T) {
	c := new(recordConn)
	s := sendSession(c, nil)
	s.pacer = NewPacer(1, newFakeClock().now)
	const penalty = 300 * time.Millisecond
	grants := 0
	s.cfg.SendGuard = func(context.Context, uint16, uint64) bool {
		grants++
		s.pacer.Penalize(penalty)
		return true
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	n, err := s.SendTracked(ctx, OrderCancelRequest{ClOrdID: 1})
	var be *BudgetError
	if !errors.As(err, &be) || be.Wait != penalty || n != 0 || c.wire.Len() != 0 || grants != 1 || s.pacer.InFlight() != 0 {
		t.Fatal(err, n, c.wire.Len(), grants, s.pacer.InFlight())
	}
}

func TestSendGuardBatch(t *testing.T) {
	c := new(recordConn)
	s := sendSession(c, nil)
	b, _ := testBudget(t, 2, 1)
	s.pacer = b.pacer
	var permits atomic.Int32
	permits.Store(1)
	var ids []uint64
	s.cfg.SendGuard = func(_ context.Context, _ uint16, id uint64) bool {
		ids = append(ids, id)
		return permits.Add(-1) >= 0
	}
	cancel, create := OrderCancelRequest{ClOrdID: 10}, NewOrderSingle{ClOrdID: 11}
	if err := s.TrySend(cancel, create); err != ErrSendRevoked || c.wire.Len() != 0 {
		t.Fatal(err)
	}
	if s.pacer.InFlight() != 0 || permits.Load() != -1 {
		t.Fatal("batch refund must preserve the guard's decision")
	}
	permits.Store(2)
	if err := s.Send(t.Context(), cancel, create); err != nil || !bytes.Equal(c.wire.Bytes(), create.Append(cancel.Append(nil))) {
		t.Fatal(err)
	}
	if len(ids) != 4 || ids[0] != 10 || ids[1] != 11 || ids[2] != 10 || ids[3] != 11 {
		t.Fatal(ids)
	}
	if s.pacer.InFlight() != 2 {
		t.Fatal("mixed batch was not charged in full")
	}
}

func TestJournalGuardZeroAlloc(t *testing.T) {
	w := &stalledSink{entered: make(chan struct{}), release: make(chan struct{})}
	j := NewGuardedJournal(w)
	s := sendSession(discardConn{}, j)
	s.cfg.SendGuard = func(context.Context, uint16, uint64) bool { return true }
	var order Marshaler = NewOrderSingle{ClOrdID: 1}
	if err := s.TrySend(order); err != nil {
		t.Fatal(err)
	}
	<-w.entered
	allocs := testing.AllocsPerRun(200, func() {
		if err := s.TrySend(order); err != nil {
			t.Fatal(err)
		}
	})
	close(w.release)
	if stats, err := j.Status(); err != nil || stats.Sent != 202 || allocs != 0 {
		t.Fatal(stats, err, allocs)
	}
}

func TestJournalPartialBatchTransmission(t *testing.T) {
	j := NewGuardedJournal(io.Discard)
	first := NewOrderSingle{ClOrdID: 1}.Append(nil)
	both := OrderCancelRequest{ClOrdID: 2}.Append(first)
	j.transmitted(both, 2, len(first)+3, io.ErrShortWrite)
	if stats, err := j.Status(); err == nil || stats.Transmitted != 1 || stats.TransportErrors != 1 {
		t.Fatal(stats, err)
	}
}

func TestJournalClosedSessionFence(t *testing.T) {
	var out bytes.Buffer
	j := NewGuardedJournal(&out)
	c := new(recordConn)
	s := sendSession(c, j)
	_ = s.Close()
	if stats, err := j.Status(); err != nil || stats.Sent != 0 {
		t.Fatal(stats, err)
	}
	// A timer tick may win the select even after Done is closed.
	if err := s.send(Sequence{NextSeqNo: NullUint64}); err != ErrClosed {
		t.Errorf("late heartbeat: %v", err)
	}
	raw := Sequence{NextSeqNo: 1}.Append(nil)
	f, err := NewReader(bytes.NewReader(raw)).ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	j.received(s.done, f)
	if stats, err := j.Status(); err != nil || out.Len() != 0 || stats.Enqueued+stats.EnqueuedReceived != 0 || c.wire.Len() != 0 {
		t.Fatal("late write after the shutdown barrier", stats)
	}
}

func TestSendGuardRefund(t *testing.T) {
	for _, path := range []string{"SendTracked", "TrySend"} {
		t.Run(path, func(t *testing.T) {
			c := new(recordConn)
			s := sendSession(c, nil)
			s.pacer = NewPacer(1, newFakeClock().now)
			s.cfg.SendGuard = func(_ context.Context, template uint16, _ uint64) bool {
				return template == TemplateOrderCancelRequest
			}
			order := NewOrderSingle{ClOrdID: 1}
			var err error
			if path == "SendTracked" {
				_, err = s.SendTracked(t.Context(), order)
			} else {
				err = s.TrySend(order)
			}
			if err != ErrSendRevoked || c.wire.Len() != 0 {
				t.Fatal(err, c.wire.Len())
			}
			cancel := OrderCancelRequest{ClOrdID: 2}
			if err := s.TrySend(cancel); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(c.wire.Bytes(), cancel.Append(nil)) || s.pacer.InFlight() != 1 || s.pacer.Waits() != 0 {
				t.Fatal("cancel not charged exactly once")
			}
		})
	}
}

func TestSendGuardRefundWakesCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := new(recordConn)
		s := sendSession(c, nil)
		s.pacer = NewPacer(1, nil)
		blocked, revoke := make(chan struct{}), make(chan struct{})
		s.cfg.SendGuard = func(_ context.Context, template uint16, _ uint64) bool {
			if template == TemplateOrderCancelRequest {
				return true
			}
			close(blocked)
			<-revoke
			return false
		}
		orderResult := make(chan error, 1)
		go func() { orderResult <- s.TrySend(NewOrderSingle{ClOrdID: 1}) }()
		<-blocked
		ctx, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer stop()
		cancel := OrderCancelRequest{ClOrdID: 2}
		cancelResult := make(chan error, 1)
		go func() { cancelResult <- s.Send(ctx, cancel) }()
		synctest.Wait()
		if s.pacer.Waits() != 1 {
			t.Error("cancel did not wait for the pending grant")
		}
		close(revoke)
		if err := <-orderResult; err != ErrSendRevoked {
			t.Fatal(err)
		}
		if err := <-cancelResult; err != nil || !bytes.Equal(c.wire.Bytes(), cancel.Append(nil)) {
			t.Fatal("cancel failed to use the refunded slot", err)
		}
	})
}

func TestCancelReserveMixedBatch(t *testing.T) {
	b, _ := testBudget(t, 4, 2)
	c := new(recordConn)
	s := sendSession(c, nil)
	s.pacer = b.pacer
	cancel := OrderCancelRequest{ClOrdID: 1}
	order := NewOrderSingle{ClOrdID: 2}
	replace := OrderReplaceRequest{ClOrdID: 3}
	if err := s.TrySend(order, replace, order); err != ErrBatchTooLarge {
		t.Fatal("regular batch can never fit", err)
	}
	if err := s.TrySend(order); err != nil {
		t.Fatal(err)
	}
	// All three frames fit the total, but only one regular slot is free.
	var be *BudgetError
	if n, err := s.SendTracked(t.Context(), cancel, replace, order); n != 0 || !errors.As(err, &be) || be.Wait != time.Second {
		t.Fatal("mixed batch", n, err)
	}
	if s.pacer.InFlight() != 1 || !bytes.Equal(c.wire.Bytes(), order.Append(nil)) {
		t.Fatal("partial charge or write")
	}
	if err := s.TrySend(replace); err != nil {
		t.Fatal(err)
	}
	if err := s.TrySend(order); !errors.As(err, &be) || be.Wait != time.Second {
		t.Fatal("placement consumed reserve", err)
	}
	s.cfg.SendGuard = func(context.Context, uint16, uint64) bool { return false }
	if err := s.TrySend(cancel); err != ErrSendRevoked || s.pacer.InFlight() != 2 {
		t.Fatal("revoked cancellation", err)
	}
	s.cfg.SendGuard = func(context.Context, uint16, uint64) bool { return true }
	mass := OrderMassCancelRequest{ClOrdID: 4}
	if err := s.TrySend(cancel, mass); err != nil || s.pacer.InFlight() != 4 {
		t.Fatal(err)
	}
	if err := s.TrySend(cancel); !errors.As(err, &be) || be.Wait != time.Second {
		t.Fatal("exceeded total", err)
	}
	if !bytes.Equal(c.wire.Bytes(), mass.Append(cancel.Append(replace.Append(order.Append(nil))))) {
		t.Fatal("unexpected frames")
	}
}

type mislabeledCancel struct{ NewOrderSingle }

func (mislabeledCancel) Template() uint16 { return TemplateOrderCancelRequest }

func TestCancelReserveTemplates(t *testing.T) {
	b, _ := testBudget(t, 4, 4)
	c := new(recordConn)
	s := sendSession(c, nil)
	s.pacer = b.pacer
	for _, msg := range []Marshaler{NewOrderSingle{}, NewOrderIceberg{}, NewOrderIcebergX{}, OrderReplaceRequest{}, OrderIcebergReplaceRequest{}} {
		if err := s.TrySend(msg); err != ErrBatchTooLarge {
			t.Fatal(msg.Template(), err)
		}
	}
	if err := s.TrySend(mislabeledCancel{}); err != ErrSendRevoked || c.wire.Len() != 0 {
		t.Fatal("encoded order used reserve", err)
	}
	if err := s.TrySend(Sequence{}, OrderCancelRequest{}, OrderMassCancelRequest{},
		OrderIcebergCancelRequest{}, OrderMassCancelByBFLimitRequest{}); err != nil || s.pacer.InFlight() != 4 {
		t.Fatal("cancel-only window", err, s.pacer.InFlight())
	}
}

type failedBudgetConn struct {
	recordConn
	written int
}

func (c *failedBudgetConn) Write(b []byte) (int, error) {
	n, _ := c.wire.Write(b[:c.written])
	return n, io.ErrClosedPipe
}

func TestCancelReserveWriteError(t *testing.T) {
	cancel := OrderCancelRequest{ClOrdID: 1}
	order := NewOrderSingle{ClOrdID: 2}
	wire := order.Append(cancel.Append(nil))
	for _, written := range []int{0, 1, len(wire)} {
		b, _ := testBudget(t, 2, 1)
		c := &failedBudgetConn{written: written}
		s := sendSession(c, nil)
		s.pacer = b.pacer
		n, err := s.SendTracked(t.Context(), cancel, order)
		if n != written || err != io.ErrClosedPipe || !bytes.Equal(c.wire.Bytes(), wire[:written]) {
			t.Fatal(written, n, err)
		}
		if w, err := b.Check(0, 1); err != nil || w != time.Second || s.pacer.InFlight() != 2 {
			t.Fatal("attempted write refunded", written, w, err)
		}
	}
	// The preceding sender failed under writeMu, but has not closed Done yet.
	b, _ := testBudget(t, 2, 1)
	s := sendSession(new(recordConn), nil)
	s.pacer, s.writeErr = b.pacer, io.ErrClosedPipe
	if n, err := s.SendTracked(t.Context(), cancel); n != 0 || err != io.ErrClosedPipe || s.pacer.InFlight() != 0 {
		t.Fatal("previous error retained an unattempted charge", n, err, s.pacer.InFlight())
	}
}

func TestCancelReserveWriteFence(t *testing.T) {
	for _, tc := range []struct {
		reused  bool
		penalty time.Duration
		want    time.Duration
	}{
		{false, 300 * time.Millisecond, 300 * time.Millisecond},
		{true, 0, time.Second},
		{true, 300 * time.Millisecond, time.Second},
		{true, 2 * time.Second, 2 * time.Second},
	} {
		b, clk := testBudget(t, 1, 1)
		c := new(recordConn)
		s := sendSession(c, nil)
		s.pacer = b.pacer
		s.cfg.SendGuard = func(context.Context, uint16, uint64) bool {
			if tc.reused {
				// A different sender reused our expired slot before the grant.
				clk.advance(time.Second)
				if r, err := s.pacer.reserve(tradingBatch{cancels: 1}, false); err != nil || r.wait != 0 {
					t.Fatal(r, err)
				}
			}
			s.pacer.Penalize(tc.penalty)
			return true
		}
		var be *BudgetError
		if err := s.TrySend(OrderCancelRequest{}); !errors.As(err, &be) || be.Wait != tc.want || c.wire.Len() != 0 {
			t.Fatalf("reused=%v penalty=%v, want wait %v, got %v", tc.reused, tc.penalty, tc.want, err)
		}
		if w, err := b.Check(0, 1); err != nil || w != be.Wait {
			t.Fatal("Check disagrees with refusal", w, err, be)
		}
		if got := s.pacer.InFlight(); (!tc.reused && got != 0) || (tc.reused && got != 1) {
			t.Fatal("wrong ticket refunded", tc, got)
		}
	}
}

func TestCancelReserveContextAtWrite(t *testing.T) {
	b, clk := testBudget(t, 2, 1)
	c := new(recordConn)
	s := sendSession(c, nil)
	s.pacer = b.pacer
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	// Simulate context cancellation during the final budget check.
	s.cfg.SendGuard = func(context.Context, uint16, uint64) bool {
		s.pacer.now = func() time.Time {
			stop()
			return clk.now()
		}
		return true
	}
	n, err := s.SendTracked(ctx, OrderCancelRequest{})
	if n != 0 || err != context.Canceled || c.wire.Len() != 0 || s.pacer.InFlight() != 0 {
		t.Fatal(n, err, c.wire.Len(), s.pacer.InFlight())
	}
}

func TestCancelReserveSendZeroAlloc(t *testing.T) {
	b, clk := testBudget(t, 2, 1)
	s := sendSession(discardConn{}, nil)
	s.pacer = b.pacer
	s.cfg.SendGuard = func(context.Context, uint16, uint64) bool { return true }
	msgs := []Marshaler{NewOrderSingle{ClOrdID: 1}, OrderCancelRequest{ClOrdID: 2}}
	allocs := testing.AllocsPerRun(200, func() {
		clk.advance(time.Second)
		if err := s.TrySend(msgs...); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatal(allocs)
	}
}
