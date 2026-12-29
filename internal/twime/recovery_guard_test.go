package twime_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/moexlog"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func recoveryPipe(t *testing.T, next uint64) (*twimetest.Gateway, twime.Config) {
	t.Helper()
	g, conn := twimetest.NewPipe(t)
	return g, twime.Config{Addr: g.Addr(), Credentials: "TEST", NextSeqNo: next,
		Dialer: func(context.Context, string) (net.Conn, error) { return conn, nil }}
}

func TestRecoveryProgressTimeout(t *testing.T) {
	for _, mode := range []string{"silent", "heartbeat", "partial"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, cfg := recoveryPipe(t, 5)
				cfg.KeepaliveInterval = time.Minute
				g.SetKeepalive(60000)
				g.SetNextSeq(7)
				g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
					return f.Template() == twime.TemplateRetransmitRequest
				})
				s, _ := dialTest(t, g, cfg)
				g.Expect(twime.TemplateEstablish, time.Second)
				req := g.Expect(twime.TemplateRetransmitRequest, time.Second)
				sent := make(chan error, 1)
				go func() { sent <- s.Send(t.Context(), nos(1)) }()
				want := uint64(5)
				time.Sleep(4 * time.Second)
				switch mode {
				case "heartbeat":
					g.Write(twime.Sequence{NextSeqNo: 7}.Append(nil))
				case "partial":
					g.Write(twime.Retransmission{NextSeqNo: 5, Count: 2, RequestTimestamp: binary.LittleEndian.Uint64(req.Body)}.Append(nil))
					time.Sleep(4 * time.Second)
					g.Write(historyEvent(5).Append(nil))
					time.Sleep(4 * time.Second)
					want = 6
				}
				synctest.Wait()
				if !s.Recovering() || len(sent) != 0 {
					t.Fatal("recovery ended early", s.Err())
				}
				time.Sleep(time.Second)
				synctest.Wait()
				select {
				case <-s.Done():
				default:
					t.Fatal("recovery still pending after five seconds without progress")
				}
				select {
				case <-s.Recovered():
				default:
					t.Fatal("recovery waiters still blocked")
				}
				p, server, active := s.SequenceState()
				if !errors.Is(s.Err(), twime.ErrRecovery) || active || server != 7 || p.Applied+1 != want || s.NextSeqNo() != want {
					t.Fatal("wrong recovery boundary", p, server, active, s.Err())
				}
				if len(sent) != 1 || !errors.Is(<-sent, twime.ErrRecovery) || len(g.Inbound()) != 0 {
					t.Fatal("waiting order was not rejected on timeout")
				}
			})
		})
	}
}

func TestRecoveryBlockedRequestWrite(t *testing.T) {
	const timeout = 100 * time.Millisecond
	t.Run("write lock", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g, cfg := recoveryPipe(t, 1)
			cfg.RecoveryTimeout = timeout
			entered, release := make(chan struct{}), make(chan struct{})
			cfg.SendGuard = func(context.Context, uint16, uint64) bool {
				close(entered)
				<-release
				return true
			}
			s, _ := dialTest(t, g, cfg)
			g.Expect(twime.TemplateEstablish, time.Second)
			sent := make(chan error, 1)
			go func() { sent <- s.Send(t.Context(), nos(1)) }()
			<-entered
			g.Push(twime.Sequence{NextSeqNo: 2})
			time.Sleep(timeout)
			synctest.Wait()
			if !errors.Is(s.Err(), twime.ErrRecovery) {
				t.Error("recovery timeout still waiting for the write lock", s.Err())
			}
			close(release)
			if err := <-sent; err == nil || len(g.Inbound()) != 0 {
				t.Fatal("late write after recovery timeout", err)
			}
		})
	})
	t.Run("next chunk", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const next = twime.MaxRetransmitCount + 2
			g, cfg := recoveryPipe(t, 1)
			cfg.RecoveryTimeout = timeout
			g.SetNextSeq(next)
			resume := make(chan struct{})
			defer close(resume)
			g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
				if f.Template() != twime.TemplateRetransmitRequest {
					return false
				}
				// Stop reading the pipe while the first block arrives.
				<-resume
				return true
			})
			s, _ := dialTest(t, g, cfg)
			g.Expect(twime.TemplateEstablish, time.Second)
			req := g.Expect(twime.TemplateRetransmitRequest, time.Second)
			block := twime.Retransmission{RequestTimestamp: binary.LittleEndian.Uint64(req.Body),
				NextSeqNo: 1, Count: twime.MaxRetransmitCount}.Append(nil)
			for seq := uint64(1); seq <= twime.MaxRetransmitCount; seq++ {
				block = historyEvent(seq).Append(block)
			}
			g.Write(block)
			time.Sleep(timeout)
			synctest.Wait()
			select {
			case <-s.Done():
			default:
				t.Fatal("second RetransmitRequest still blocked after RecoveryTimeout")
			}
			p, server, active := s.SequenceState()
			if !errors.Is(s.Err(), twime.ErrRecovery) || active || server != next || p.Applied != twime.MaxRetransmitCount || s.NextSeqNo() != next-1 {
				t.Fatal("wrong recovery boundary after blocked write", p, server, active, s.Err())
			}
		})
	})
	t.Run("login", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g, cfg := recoveryPipe(t, 1)
			cfg.RecoveryTimeout = timeout
			resume := make(chan struct{})
			defer close(resume)
			g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
				if f.Template() != twime.TemplateEstablish {
					return false
				}
				g.Write(twime.EstablishmentAck{RequestTimestamp: binary.LittleEndian.Uint64(f.Body),
					KeepaliveInterval: 1000, NextSeqNo: 2}.Append(nil))
				<-resume
				return true
			})
			start := time.Now()
			s, err := twime.Dial(t.Context(), cfg)
			var recovery *twime.RecoveryStartError
			if s != nil || !errors.As(err, &recovery) || recovery.ServerNext != 2 || !errors.Is(err, twime.ErrRecovery) || time.Since(start) != timeout {
				t.Fatal("expected recovery timeout during login", err, time.Since(start))
			}
		})
	})
}

func TestRecoveryInvalidReply(t *testing.T) {
	for _, name := range []string{"start", "timestamp", "empty", "short", "long", "nested", "disconnect", "heartbeat"} {
		t.Run(name, func(t *testing.T) {
			g, cfg := recoveryPipe(t, 5)
			cfg.KeepaliveInterval = time.Minute
			g.SetNextSeq(7)
			g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool { return f.Template() == twime.TemplateRetransmitRequest })
			s, frames := dialTest(t, g, cfg)
			g.Expect(twime.TemplateEstablish, time.Second)
			req := g.Expect(twime.TemplateRetransmitRequest, time.Second)
			reply := twime.Retransmission{NextSeqNo: 5, Count: 2, RequestTimestamp: binary.LittleEndian.Uint64(req.Body)}
			if !errors.Is(s.TrySend(nos(1)), twime.ErrRecovering) {
				t.Fatal("order admitted during replay")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			sent := make(chan error, 1)
			go func() { sent <- s.Send(ctx, nos(2)) }()
			want := uint64(5)
			switch name {
			case "start":
				reply.NextSeqNo++
			case "timestamp":
				reply.RequestTimestamp++
			case "empty":
				reply.Count = 0
			case "short":
				reply.Count--
			case "long":
				reply.Count++
			case "nested":
				g.Write(reply.Append(nil))
			case "heartbeat":
				g.Write(twime.Sequence{NextSeqNo: 4}.Append(nil))
			case "disconnect":
				g.Write(twime.ExecutionSingleReport{ClOrdID: 5}.Append(reply.Append(nil)))
				if f := frames.next(t, time.Second); !f.Retransmitted || f.SeqNo != 5 {
					t.Fatal("wrong replay")
				}
				want = 6
				g.Drop()
			}
			if name != "disconnect" && name != "heartbeat" {
				g.Write(reply.Append(nil))
			}
			select {
			case <-s.Done():
			case <-ctx.Done():
				t.Fatal("failure did not terminate session")
			}
			if s.Err() == nil || (name != "disconnect" && !errors.Is(s.Err(), twime.ErrRecovery)) || s.NextSeqNo() != want {
				t.Fatalf("err=%v next=%d", s.Err(), s.NextSeqNo())
			}
			if p, server, active := s.SequenceState(); server != 7 || p.Applied+1 != want || active {
				t.Fatalf("lost server or confirmed cursor: server=%d progress=%+v active=%v", server, p, active)
			}
			select {
			case err := <-sent:
				if err == nil {
					t.Fatal("send after failed recovery")
				}
			case <-ctx.Done():
				t.Fatal("blocked send")
			}
			select {
			case <-g.Inbound():
				t.Fatal("unexpected command")
			default:
			}
		})
	}
}

type failReplayWrite struct{ net.Conn }

func (c failReplayWrite) Write(b []byte) (int, error) {
	if len(b) >= 4 && binary.LittleEndian.Uint16(b[2:]) == twime.TemplateRetransmitRequest {
		return 0, io.ErrClosedPipe
	}
	return c.Conn.Write(b)
}

func TestRecoveryWriteFailure(t *testing.T) {
	g, conn := twimetest.NewPipe(t)
	cfg := twime.Config{Dialer: func(context.Context, string) (net.Conn, error) {
		return failReplayWrite{conn}, nil
	}}
	s, _ := dialTest(t, g, cfg)
	g.Expect(twime.TemplateEstablish, time.Second)
	g.Write(twime.Sequence{NextSeqNo: 3}.Append(nil))
	select {
	case <-s.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("write failure deadlocked")
	}
	if !errors.Is(s.Err(), io.ErrClosedPipe) || s.NextSeqNo() != 1 {
		t.Fatalf("err=%v next=%d", s.Err(), s.NextSeqNo())
	}
}

func TestRecoveryWaitsForFinalHandler(t *testing.T) {
	g, cfg := recoveryPipe(t, 1)
	g.Record(twime.ExecutionSingleReport{ClOrdID: 1})
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	cfg.Handler = func(f twime.Frame) {
		if f.Retransmitted {
			close(entered)
			<-release
		}
	}
	s, err := twime.Dial(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("missing replay")
	}
	if !errors.Is(s.TrySend(nos(1)), twime.ErrRecovering) {
		t.Fatal("early trading")
	}
	close(release)
	select {
	case <-s.Recovered():
	case <-time.After(time.Second):
		t.Fatal("still recovering")
	}
	if s.Err() != nil || s.NextSeqNo() != 2 {
		t.Fatal("bad recovery state")
	}
}

func TestRecoveryResumeAfterDisconnect(t *testing.T) {
	g := twimetest.New(t)
	for i := 1; i <= 4; i++ {
		g.Record(twime.ExecutionSingleReport{ClOrdID: uint64(i)})
	}
	g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool { return f.Template() == twime.TemplateRetransmitRequest })
	s, frames := dialTest(t, g, twime.Config{NextSeqNo: 1})
	g.Expect(twime.TemplateEstablish, time.Second)
	req := g.Expect(twime.TemplateRetransmitRequest, time.Second)
	buf := twime.Retransmission{NextSeqNo: 1, Count: 4, RequestTimestamp: binary.LittleEndian.Uint64(req.Body)}.Append(nil)
	for i := 1; i <= 2; i++ {
		buf = twime.ExecutionSingleReport{ClOrdID: uint64(i)}.Append(buf)
	}
	g.Write(buf)
	check := func(l *frameLog, i uint64) {
		t.Helper()
		f := l.next(t, time.Second)
		m, err := f.ExecutionSingleReport()
		if err != nil || !f.Retransmitted || f.SeqNo != i || m.ClOrdID != i {
			t.Fatalf("bad execution %d", i)
		}
	}
	check(frames, 1)
	check(frames, 2)
	g.Drop()
	select {
	case <-s.Done():
	case <-time.After(time.Second):
		t.Fatal("no disconnect")
	}
	if s.NextSeqNo() != 3 || s.Err() == nil {
		t.Fatal("lost resume point")
	}
	g.SetScript(nil)
	next, more := dialTest(t, g, twime.Config{NextSeqNo: s.NextSeqNo()})
	g.Expect(twime.TemplateEstablish, time.Second)
	req = g.Expect(twime.TemplateRetransmitRequest, time.Second)
	if binary.LittleEndian.Uint64(req.Body[8:]) != 3 || binary.LittleEndian.Uint32(req.Body[16:]) != 2 {
		t.Fatal("wrong resume interval")
	}
	check(more, 3)
	check(more, 4)
	select {
	case <-next.Recovered():
	case <-time.After(time.Second):
		t.Fatal("incomplete replay")
	}
	if next.Err() != nil || next.NextSeqNo() != 5 {
		t.Fatal("wrong final cursor")
	}
}

func TestRecoveryCannotTerminateAsSuccess(t *testing.T) {
	g, cfg := recoveryPipe(t, 1)
	g.SetNextSeq(2)
	g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool { return f.Template() == twime.TemplateRetransmitRequest })
	s, _ := dialTest(t, g, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Terminate(ctx); !errors.Is(err, twime.ErrRecovery) || s.NextSeqNo() != 1 {
		t.Fatalf("incomplete termination: %v", err)
	}
}

func TestTerminateWakesRecoveryWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, cfg := recoveryPipe(t, 1)
		g.SetNextSeq(2)
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
			return f.Template() == twime.TemplateRetransmitRequest || f.Template() == twime.TemplateTerminate
		})
		s, _ := dialTest(t, g, cfg)
		g.Expect(twime.TemplateEstablish, time.Second)
		g.Expect(twime.TemplateRetransmitRequest, time.Second)
		sent := make(chan error, 1)
		go func() { sent <- s.Send(t.Context(), twime.OrderCancelRequest{ClOrdID: 1}) }()
		synctest.Wait()
		if !s.Recovering() || len(sent) != 0 {
			t.Fatal("cancellation did not wait for recovery")
		}
		closed := make(chan error, 1)
		go func() { closed <- s.Terminate(t.Context()) }()
		g.Expect(twime.TemplateTerminate, time.Second)
		synctest.Wait()
		select {
		case err := <-sent:
			if err != twime.ErrClosing {
				t.Error("pending cancellation", err)
			}
		default:
			t.Error("cancellation still waiting for recovery")
		}
		g.Push(twime.Terminate{Code: twime.TerminationFinished})
		if err := <-closed; !errors.Is(err, twime.ErrRecovery) || len(g.Inbound()) != 0 {
			t.Fatal("incomplete recovery", err, len(g.Inbound()))
		}
	})
}

func TestRecoveryShort7019(t *testing.T) {
	g, cfg := recoveryPipe(t, 1)
	g.SetNextSeq(2)
	g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool { return f.Template() == twime.TemplateRetransmitRequest })
	s, err := twime.Dial(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	g.Expect(twime.TemplateEstablish, time.Second)
	req := g.Expect(twime.TemplateRetransmitRequest, time.Second)
	reply := twime.Retransmission{NextSeqNo: 1, Count: 1, RequestTimestamp: binary.LittleEndian.Uint64(req.Body)}
	raw := twime.ExecutionSingleReport{}.Append(nil)
	binary.LittleEndian.PutUint16(raw, twime.BlockLengthExecutionSingleReport-1)
	g.Write(append(reply.Append(nil), raw[:len(raw)-1]...))
	select {
	case <-s.Recovered():
	case <-time.After(time.Second):
		t.Fatal("no recovery outcome")
	}
	if got := s.Progress(); got != (twime.Progress{Received: 1}) {
		t.Fatalf("short 7019 progress %+v", got)
	}
	var short *twime.ErrShortBlock
	if !errors.As(s.Err(), &short) || s.NextSeqNo() != 1 {
		t.Fatalf("short 7019: err=%v next=%d", s.Err(), s.NextSeqNo())
	}
}

func TestRecoveryFinalApply(t *testing.T) {
	for _, outcome := range []string{"success", "failure", "close", "timeout"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, conn := twimetest.NewPipe(t)
				g.SetNextSeq(5)
				g.Record(twime.SystemEvent{EventID: 1})
				g.Record(twime.SystemEvent{EventID: 2})
				refused := errors.New("owner refused reply")
				release := make(chan struct{})
				s, err := twime.Dial(t.Context(), twime.Config{
					NextSeqNo: 5, Dialer: func(context.Context, string) (net.Conn, error) { return conn, nil },
					RecoveryTimeout: time.Second,
					Apply: func(a twime.Application) error {
						if a.SeqNo == 6 {
							if !a.Retransmitted || a.SystemEvent.EventID != 2 {
								t.Error("wrong final response")
							}
							<-release
							if outcome == "failure" {
								return refused
							}
						}
						return nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				g.Expect(twime.TemplateEstablish, time.Second)
				g.Expect(twime.TemplateRetransmitRequest, time.Second)
				sent := make(chan error, 1)
				go func() { sent <- s.Send(t.Context(), nos(42)) }()
				synctest.Wait()
				want := twime.Progress{Received: 6, Decoded: 6, Applied: 5}
				if got := s.Progress(); got != want || !s.Recovering() || len(g.Inbound()) != 0 || len(sent) != 0 {
					t.Errorf("premature recovery: %+v", got)
				}
				if outcome == "close" {
					_ = s.Close()
				}
				if outcome == "timeout" {
					time.Sleep(time.Second)
					synctest.Wait()
					if !errors.Is(s.Err(), twime.ErrRecovery) {
						t.Errorf("stalled apply: %v", s.Err())
					}
				}
				close(release)
				synctest.Wait()
				err = <-sent
				if outcome == "success" {
					g.Expect(twime.TemplateNewOrderSingle, time.Second)
					if err != nil || s.Progress().Applied != 7 || s.Recovering() {
						t.Fatal(err, s.Progress())
					}
					return
				}
				if err == nil || s.NextSeqNo() != 6 || s.Progress() != want || len(g.Inbound()) != 0 {
					t.Fatal(err, s.Progress(), s.NextSeqNo())
				}
				if outcome == "failure" && (!errors.Is(s.Err(), refused) || !errors.Is(s.Err(), twime.ErrRecovery)) {
					t.Fatal(s.Err())
				}
			})
		})
	}
}

func TestApplicationFrameBoundaries(t *testing.T) {
	for _, mode := range []string{"short", "truncated", "extended", "overflow", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, conn := twimetest.NewPipe(t)
				start := uint64(1)
				if mode == "overflow" {
					start = twime.NullUint64 - 1
				}
				g.SetNextSeq(start)
				calls := 0
				s, err := twime.Dial(t.Context(), twime.Config{
					Dialer: func(context.Context, string) (net.Conn, error) { return conn, nil },
					Apply:  func(a twime.Application) error { calls++; return nil },
				})
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				g.Expect(twime.TemplateEstablish, time.Second)
				raw := twime.ExecutionSingleReport{}.Append(nil)
				want := twime.Progress{Received: start, Decoded: start - 1, Applied: start - 1}
				switch mode {
				case "short":
					raw = raw[:len(raw)-1]
					binary.LittleEndian.PutUint16(raw, twime.BlockLengthExecutionSingleReport-1)
				case "truncated":
					raw = raw[:len(raw)-1]
					want.Received--
				case "extended":
					raw = append(raw, 1)
					binary.LittleEndian.PutUint16(raw, twime.BlockLengthExecutionSingleReport+1)
					want.Decoded, want.Applied = start, start
				case "overflow":
					want.Decoded = start
				case "unknown":
					binary.LittleEndian.PutUint16(raw[2:], 7999)
				}
				g.Write(raw)
				if mode == "truncated" {
					g.Drop()
				}
				synctest.Wait()
				if s.Progress() != want {
					t.Fatal(s.Progress(), want)
				}
				if mode == "extended" {
					if calls != 1 || s.Err() != nil {
						t.Fatal(calls, s.Err())
					}
				} else if calls != 0 || s.Err() == nil || s.NextSeqNo() != start || s.TrySend(nos(1)) == nil || len(g.Inbound()) != 0 {
					t.Fatal(calls, s.Err(), s.NextSeqNo())
				}
			})
		})
	}
}

type recoveryNotice struct {
	moexlog.Logger
	started chan struct{}
}

func (n recoveryNotice) Warn(_ string, _ ...moexlog.Field) {
	select {
	case n.started <- struct{}{}:
	default:
	}
}

func TestRecoveryOvertakesPreparedOrder(t *testing.T) {
	g, conn := twimetest.NewPipe(t)
	notice := recoveryNotice{moexlog.Noop(), make(chan struct{}, 1)}
	failed := errors.New("owner refused execution")
	s, err := twime.Dial(t.Context(), twime.Config{
		Dialer: func(context.Context, string) (net.Conn, error) { return conn, nil },
		Logger: notice,
		Apply:  func(twime.Application) error { return failed },
		SendGuard: func(context.Context, uint16, uint64) bool {
			// Pause after encoding while the reader discovers a live gap.
			// The recovery request has to wait for this write lock.
			g.Push(twime.Sequence{NextSeqNo: 2})
			select {
			case <-notice.started:
			case <-time.After(time.Second):
				t.Error("recovery did not start")
			}
			return true
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	g.Expect(twime.TemplateEstablish, time.Second)
	g.Record(twime.ExecutionSingleReport{})
	n, err := s.SendTracked(t.Context(), nos(42))
	if n != 0 || !errors.Is(err, twime.ErrRecovering) {
		t.Fatal(n, err)
	}
	g.Expect(twime.TemplateRetransmitRequest, time.Second)
	select {
	case <-s.Done():
	case <-time.After(time.Second):
		t.Fatal("no application failure")
	}
	if !errors.Is(s.Err(), failed) || s.Progress().Applied != 0 || len(g.Inbound()) != 0 || s.Pacer().InFlight() != 0 {
		t.Fatal(s.Err(), s.Progress())
	}
}

func TestRecoveryLateEstablishmentAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, cfg := recoveryPipe(t, 1)
		cfg.EstablishTimeout = 15 * time.Second
		g.Record(twime.ExecutionSingleReport{ClOrdID: 1})
		g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() == twime.TemplateEstablish {
				// The first write deadline expires before the valid Ack.
				time.Sleep(11 * time.Second)
			}
			return false
		})
		s, err := twime.Dial(t.Context(), cfg)
		if err != nil {
			t.Fatal("first recovery write inherited an expired deadline", err)
		}
		defer s.Close()
		g.Expect(twime.TemplateEstablish, time.Second)
		g.Expect(twime.TemplateRetransmitRequest, time.Second)
		<-s.Recovered()
		if s.Err() != nil || s.Progress().Applied != 1 || s.NextSeqNo() != 2 {
			t.Fatal("incomplete replay", s.Err(), s.Progress())
		}
	})
}

func TestRecoveryWriteRespectsEstablishLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, cfg := recoveryPipe(t, 1)
		cfg.EstablishTimeout = 15 * time.Second
		release := make(chan struct{})
		defer close(release)
		g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
			if f.Template() != twime.TemplateEstablish {
				return false
			}
			time.Sleep(11 * time.Second)
			g.Push(twime.EstablishmentAck{RequestTimestamp: binary.LittleEndian.Uint64(f.Body), NextSeqNo: 2, KeepaliveInterval: 1000})
			<-release // Leave the first retransmit request blocked in Write.
			return true
		})
		start := time.Now()
		s, err := twime.Dial(t.Context(), cfg)
		if s != nil {
			_ = s.Close()
			t.Fatal("login succeeded with a blocked recovery write")
		}
		var recovery *twime.RecoveryStartError
		if !errors.As(err, &recovery) || recovery.ServerNext != 2 || !errors.Is(err, context.DeadlineExceeded) ||
			time.Since(start) != cfg.EstablishTimeout {
			t.Fatal("recovery exceeded or shortened login deadline", err, time.Since(start))
		}
	})
}
