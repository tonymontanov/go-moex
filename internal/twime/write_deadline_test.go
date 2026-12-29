package twime

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

func TestBlockedWrite(t *testing.T) {
	for _, path := range []string{"cancel", "terminate", "close", "partial", "heartbeat", "terminateFrame"} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn, peer := net.Pipe()
				defer peer.Close()
				j := NewGuardedJournal(io.Discard)
				s := sendSession(conn, j)
				s.pacer = NewPacer(10, nil)
				defer s.Close()
				// Rescue an unbounded Write so a regression reports the elapsed time.
				rescue := time.AfterFunc(15*time.Second, func() { _ = peer.Close() })
				defer rescue.Stop()
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				sent := make(chan error, 1)
				var n int
				go func() {
					var err error
					switch path {
					case "partial":
						n, err = s.SendTracked(ctx, OrderCancelRequest{ClOrdID: 1})
					case "heartbeat":
						err = s.send(Sequence{NextSeqNo: NullUint64})
					case "terminateFrame":
						err = s.Terminate(ctx)
					default:
						n, err = s.SendTracked(t.Context(), NewOrderSingle{ClOrdID: 1})
					}
					sent <- err
				}()
				synctest.Wait()
				if len(sent) != 0 {
					t.Fatal("Write did not block")
				}
				switch path {
				case "cancel":
					// Queue a second sender to exercise contention on recMu too.
					queued := make(chan error, 1)
					go func() { queued <- s.Send(t.Context(), NewOrderSingle{ClOrdID: 2}) }()
					synctest.Wait()
					count, err := s.SendTracked(ctx, OrderCancelRequest{ClOrdID: 3})
					if count != 0 || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
						t.Errorf("queued cancel: n=%d err=%v elapsed=%s", count, err, time.Since(start))
					}
					_ = s.Close()
					if err := <-queued; err == nil {
						t.Error("queued order succeeded after Close")
					}
				case "terminate":
					if err := s.Terminate(ctx); !errors.Is(err, context.DeadlineExceeded) || !errors.Is(s.Err(), context.DeadlineExceeded) {
						t.Errorf("Terminate: %v, session: %v", err, s.Err())
					}
				case "close":
					if err := s.Close(); err != nil || s.Err() != ErrClosed {
						t.Fatal(err, s.Err())
					}
				case "partial":
					if _, err := io.ReadFull(peer, make([]byte, 3)); err != nil {
						t.Fatal(err)
					}
				}
				err := <-sent
				if err == nil || n != 0 && path != "partial" || path == "partial" && n != 3 {
					t.Fatalf("blocked Write: n=%d err=%v", n, err)
				}
				want := time.Second
				switch path {
				case "close":
					want = 0
				case "heartbeat":
					want = 10 * time.Second
				case "partial", "terminateFrame":
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("deadline: %v", err)
					}
				}
				if time.Since(start) != want || s.Err() == nil {
					t.Errorf("elapsed=%s want=%s session=%v", time.Since(start), want, s.Err())
				}
				select {
				case <-s.Done():
				default:
					t.Fatal("session still live")
				}
				if err := s.TrySend(OrderCancelRequest{ClOrdID: 4}); err == nil {
					t.Error("send on failed session")
				}
				if stats, _ := j.Status(); stats.Enqueued != 1 || stats.TransportErrors != 1 || stats.Transmitted != 0 {
					t.Error(stats)
				}
			})
		})
	}
}

type deadlineFailureConn struct{ recordConn }

func (*deadlineFailureConn) SetWriteDeadline(time.Time) error { return io.ErrUnexpectedEOF }

func TestWriteDeadlineSetupFailure(t *testing.T) {
	c := new(deadlineFailureConn)
	j := NewGuardedJournal(io.Discard)
	s := sendSession(c, j)
	s.pacer = NewPacer(2, nil)
	n, err := s.SendTracked(t.Context(), OrderCancelRequest{ClOrdID: 1})
	if n != 0 || err != io.ErrUnexpectedEOF || s.Err() != err || s.pacer.InFlight() != 0 {
		t.Fatal(n, err, s.Err(), s.pacer.InFlight())
	}
	if err := s.TrySend(NewOrderSingle{ClOrdID: 2}); err != io.ErrUnexpectedEOF {
		t.Fatal("late send", err)
	}
	if stats, err := j.Status(); err != nil || stats.Enqueued != 0 || c.wire.Len() != 0 {
		t.Fatal("unprotected write", stats, err, c.wire.Len())
	}
}

func TestTerminateDeadlineDuringGuard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := new(recordConn)
		j := NewGuardedJournal(io.Discard)
		s := sendSession(c, j)
		entered, release := make(chan struct{}), make(chan struct{})
		s.cfg.SendGuard = func(context.Context, uint16, uint64) bool {
			close(entered)
			<-release
			return true
		}
		sent := make(chan error, 1)
		go func() { sent <- s.Send(t.Context(), NewOrderSingle{ClOrdID: 1}) }()
		<-entered
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := s.Terminate(ctx)
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(s.Err(), context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Error(err, s.Err(), time.Since(start))
		}
		before, err := j.Status()
		if err != errJournalAborted || before.Aborted != 1 || before.Transmitted != 0 {
			t.Error(before, err)
		}
		close(release)
		if err := <-sent; err != ErrClosing {
			t.Fatal("late order", err)
		}
		if after, _ := j.Status(); after != before || c.wire.Len() != 0 {
			t.Fatal("late journal or socket write", after, c.wire.Len())
		}
	})
}

func TestTerminateSilenceWithoutLateHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := new(recordConn)
		s := sendSession(c, nil)
		s.cfg = s.cfg.withDefaults()
		s.log = s.cfg.Logger
		s.cfg.KeepaliveInterval = time.Second
		s.serverKeepalive = time.Second
		s.lastRecv.Store(time.Now().UnixNano())
		go s.keepaliveLoop()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if err := s.Terminate(ctx); err != ErrServerSilent {
			t.Fatal("lost server silence check", err)
		}
		want := Terminate{Code: TerminationFinished}.Append(nil)
		if !bytes.Equal(c.wire.Bytes(), want) {
			t.Fatal("unexpected frames during Terminate", c.wire.Len())
		}
	})
}

func TestTerminatePeerEOFBeforeWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := net.Pipe()
		s := sendSession(conn, nil)
		s.rd = NewReader(conn)
		s.log = s.cfg.withDefaults().Logger
		go s.readLoop()
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		closed := make(chan error, 1)
		go func() { closed <- s.Terminate(t.Context()) }()
		<-s.closing
		_ = peer.Close()
		if err := <-closed; !errors.Is(err, ErrClosed) || !errors.Is(s.Err(), ErrClosed) {
			t.Fatal("EOF before Terminate treated as success", err, s.Err())
		}
	})
}

func TestQueuedWriteRechecksOrdinaryBudget(t *testing.T) {
	for _, first := range []string{"SendTracked", "TrySend"} {
		t.Run(first, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := new(recordConn)
				s := sendSession(c, nil)
				s.pacer = NewPacer(1, nil)
				order := NewOrderSingle{ClOrdID: 1}
				cancel := OrderCancelRequest{ClOrdID: 2}
				s.writeMu.Lock()
				placed, canceled := make(chan error, 1), make(chan error, 1)
				var n int
				go func() {
					if first == "TrySend" {
						placed <- s.TrySend(order)
						return
					}
					var err error
					n, err = s.SendTracked(t.Context(), order)
					placed <- err
				}()
				synctest.Wait()
				if s.pacer.InFlight() != 1 {
					t.Error("order did not reserve the slot")
				}
				// Reuse the expired slot while both sends are still queued.
				time.Sleep(time.Second)
				go func() {
					if first == "TrySend" {
						canceled <- s.Send(t.Context(), cancel)
					} else {
						canceled <- s.TrySend(cancel)
					}
				}()
				synctest.Wait()
				s.writeMu.Unlock()
				var budget *BudgetError
				if err := <-placed; !errors.As(err, &budget) || budget.Wait != time.Second || n != 0 {
					t.Error("expired order reservation", n, err)
				}
				if err := <-canceled; err != nil || !bytes.Equal(c.wire.Bytes(), cancel.Append(nil)) || s.pacer.InFlight() != 1 {
					t.Fatal("expected only the cancellation", err, c.wire.Len(), s.pacer.InFlight())
				}
			})
		})
	}
}

func TestConfirmPenaltyWakesWaitingCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := new(recordConn)
		s := sendSession(c, nil)
		s.cfg = s.cfg.withDefaults()
		s.log = s.cfg.Logger
		s.pacer = NewPacer(1, nil)
		entered, release := make(chan struct{}), make(chan struct{})
		s.cfg.SendGuard = func(_ context.Context, template uint16, _ uint64) bool {
			if template == TemplateNewOrderSingle {
				close(entered)
				<-release
			}
			return true
		}
		placed := make(chan error, 1)
		go func() { placed <- s.TrySend(NewOrderSingle{ClOrdID: 1}) }()
		<-entered
		ctx, stop := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer stop()
		cancel := OrderCancelRequest{ClOrdID: 2}
		canceled := make(chan error, 1)
		go func() { canceled <- s.Send(ctx, cancel) }()
		synctest.Wait()
		if s.pacer.Waits() != 1 {
			t.Error("cancellation did not wait for the last slot")
		}

		// The penalty arrives after reservation but before confirmation.
		start := time.Now()
		reject := FloodReject{PenaltyRemain: 100_000}
		f, err := NewReader(bytes.NewReader(reject.Append(nil))).ReadFrame()
		if err != nil || !s.dispatch(f) {
			t.Error("failed to apply FloodReject", err)
		}
		close(release)
		var budget *BudgetError
		if err := <-placed; !errors.As(err, &budget) || budget.Wait != 100*time.Millisecond {
			t.Error("order should be refused before Write", err)
		}
		if err := <-canceled; err != nil || time.Since(start) != 100*time.Millisecond ||
			!bytes.Equal(c.wire.Bytes(), cancel.Append(nil)) || s.pacer.InFlight() != 1 {
			t.Fatal("cancellation did not use the released slot after the penalty", err, time.Since(start), c.wire.Len())
		}
	})
}
