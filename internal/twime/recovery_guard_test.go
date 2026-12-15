package twime_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestRecoveryInvalidReply(t *testing.T) {
	for _, name := range []string{"start", "timestamp", "empty", "short", "long", "nested", "disconnect", "heartbeat"} {
		t.Run(name, func(t *testing.T) {
			g := twimetest.New(t)
			g.SetNextSeq(7)
			g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool { return f.Template() == twime.TemplateRetransmitRequest })
			s, frames := dialTest(t, g, twime.Config{NextSeqNo: 5, KeepaliveInterval: time.Minute})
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
	g := twimetest.New(t)
	cfg := twime.Config{Dialer: func(ctx context.Context, addr string) (net.Conn, error) {
		c, err := new(net.Dialer).DialContext(ctx, "tcp", addr)
		return failReplayWrite{c}, err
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
	g := twimetest.New(t)
	g.Record(twime.ExecutionSingleReport{ClOrdID: 1})
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	s, err := twime.Dial(context.Background(), twime.Config{Addr: g.Addr(), Credentials: "TEST", NextSeqNo: 1, Handler: func(f twime.Frame) {
		if f.Retransmitted {
			close(entered)
			<-release
		}
	}})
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
	g := twimetest.New(t)
	g.SetNextSeq(2)
	g.SetScript(func(_ *twimetest.Gateway, f twime.Frame) bool { return f.Template() == twime.TemplateRetransmitRequest })
	s, _ := dialTest(t, g, twime.Config{NextSeqNo: 1})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Terminate(ctx); !errors.Is(err, twime.ErrRecovery) || s.NextSeqNo() != 1 {
		t.Fatalf("incomplete termination: %v", err)
	}
}
