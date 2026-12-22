package twime_test

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func pipeGateway(t *testing.T) (*twimetest.Gateway, func(context.Context, string) (net.Conn, error)) {
	g, c := twimetest.NewPipe(t)
	return g, func(context.Context, string) (net.Conn, error) { return c, nil }
}

type shortWriter struct{}

func (shortWriter) Write(b []byte) (int, error) { return len(b) - 1, nil }

func TestJournalBatch(t *testing.T) {
	for _, broken := range []bool{false, true} {
		g, dial := pipeGateway(t)
		var b bytes.Buffer
		j := twime.NewJournal(&b)
		if broken {
			j = twime.NewJournal(shortWriter{})
		}
		s, l := dialTest(t, g, twime.Config{Dialer: dial, Journal: j, KeepaliveInterval: time.Minute})
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := s.Send(ctx, nos(1), nos(2)); err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= 2; i++ {
			a, err := l.next(t, time.Second).NewOrderSingleResponse()
			if err != nil || a.ClOrdID != uint64(i) {
				t.Fatal("lost order reply")
			}
		}
		if err := s.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
		stats, err := j.Status()
		if (err != nil) != broken {
			t.Fatal("wrong journal status")
		}
		if !broken && (stats.Sent != 4 || stats.Received != 4 || strings.Count(b.String(), "NewOrderSingle (") != 2) {
			t.Fatalf("bad batch %+v", stats)
		}
	}
}

func TestJournalUnmatchedAck(t *testing.T) {
	g, dial := pipeGateway(t)
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() != twime.TemplateEstablish {
			return false
		}
		g.Push(twime.EstablishmentAck{NextSeqNo: 1, RequestTimestamp: 1, KeepaliveInterval: 1000})
		return true
	})
	j := twime.NewJournal(&bytes.Buffer{})
	s, err := twime.Dial(context.Background(), twime.Config{Dialer: dial, Addr: g.Addr(), Credentials: "TEST", Journal: j})
	if s != nil {
		s.Close()
		t.Fatal("unmatched ack accepted")
	}
	if _, e := j.Status(); err == nil || e == nil {
		t.Fatal("missing error")
	}
}

type failJournalLine struct {
	match string
	skip  int
}

func (w *failJournalLine) Write(b []byte) (int, error) {
	if strings.Contains(string(b), w.match) {
		if w.skip == 0 {
			return len(b) - 1, nil
		}
		w.skip--
	}
	return len(b), nil
}

func TestGuardedJournalRefusesWholeBatch(t *testing.T) {
	for _, skip := range []int{0, 1} {
		g, dial := pipeGateway(t)
		j := twime.NewGuardedJournal(&failJournalLine{"NewOrderSingle (", skip})
		s, _ := dialTest(t, g, twime.Config{Dialer: dial, Journal: j, KeepaliveInterval: time.Minute})
		g.Expect(twime.TemplateEstablish, time.Second)
		// This batch was admitted before the sink reported its error.
		if err := s.Send(t.Context(), nos(1), nos(2)); err != nil {
			t.Fatal(err)
		}
		g.Expect(twime.TemplateNewOrderSingle, time.Second)
		g.Expect(twime.TemplateNewOrderSingle, time.Second)
		if stats, err := j.Status(); err == nil || stats.Sent != uint64(1+skip) || stats.Transmitted != 3 {
			t.Fatal(stats, err)
		}
		if err := s.Send(t.Context(), nos(5), nos(6)); err != twime.ErrJournalBlocked {
			t.Fatal(err)
		}
		if err := s.TrySend(twime.OrderReplaceRequest{ClOrdID: 3}); err != twime.ErrJournalBlocked {
			t.Fatal(err)
		}
		if err := s.Send(t.Context(), twime.OrderCancelRequest{ClOrdID: 4, OrderID: 77, SecurityID: 305203, Account: "5000061"}); err != nil {
			t.Fatal(err)
		}
		g.Expect(twime.TemplateOrderCancelRequest, time.Second)
		if err := s.Terminate(t.Context()); err != nil {
			t.Fatal(err)
		}
		g.Expect(twime.TemplateTerminate, time.Second)
	}
}

func TestGuardedJournalRetainsReply(t *testing.T) {
	g, dial := pipeGateway(t)
	j := twime.NewGuardedJournal(&failJournalLine{"NewOrderSingleResponse (", 0})
	s, l := dialTest(t, g, twime.Config{Dialer: dial, Journal: j, KeepaliveInterval: time.Minute})
	if err := s.Send(t.Context(), nos(1)); err != nil {
		t.Fatal(err)
	}
	if reply, err := l.next(t, time.Second).NewOrderSingleResponse(); err != nil || reply.ClOrdID != 1 {
		t.Fatal(err)
	}
	if _, err := j.Status(); err == nil {
		t.Fatal("expected reply writer failure")
	}
	if err := s.TrySend(nos(2)); err != twime.ErrJournalBlocked {
		t.Fatal(err)
	}
	if err := s.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestAbortBeforeTransportWrite(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	g, dial := pipeGateway(t)
	var b bytes.Buffer
	j := twime.NewGuardedJournal(&b)
	s, _ := dialTest(t, g, twime.Config{Dialer: dial, Journal: j, KeepaliveInterval: time.Minute,
		SendGuard: func(context.Context, uint16, uint64) bool {
			if stats, _ := j.Snapshot(); stats.Enqueued != 2 {
				t.Fatal("guard preceded admission", stats)
			}
			cancel()
			return true
		},
	})
	g.Expect(twime.TemplateEstablish, time.Second)
	for _, id := range []uint64{1, 2} {
		if err := s.Send(ctx, nos(id)); err != context.Canceled {
			t.Fatal(err)
		}
	}
	if err := s.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateTerminate, time.Second)
	stats, err := j.Status()
	if err == nil || stats.Enqueued != 3 || stats.Sent != 3 || stats.Aborted != 1 || stats.Transmitted != 2 ||
		strings.Count(b.String(), "NewOrderSingle (") != 1 || !strings.Contains(b.String(), "ClOrdID=1,") {
		t.Fatal(stats, err)
	}
}

func TestGuardedJournalMode(t *testing.T) {
	var j *twime.Journal
	if j.Guarded() || twime.NewJournal(nil).Guarded() || !twime.NewGuardedJournal(nil).Guarded() {
		t.Fatal("неверный режим журнала")
	}
}

func TestJournalRequestRoundTrip(t *testing.T) {
	g, dial := pipeGateway(t)
	var b bytes.Buffer
	j := twime.NewGuardedJournal(&b)
	s, _ := dialTest(t, g, twime.Config{Dialer: dial, Journal: j, KeepaliveInterval: time.Minute, TradingRate: 3000})
	g.Expect(twime.TemplateEstablish, time.Second)
	var want []string
	for _, scenario := range certScenarios {
		for _, step := range scenario.steps {
			if err := s.TrySend(step); err != nil {
				t.Fatal(err)
			}
			f := g.Expect(step.Template(), time.Second)
			line, err := twime.CertificationLine(f, step)
			if err != nil {
				t.Fatal(err)
			}
			want = append(want, line)
		}
	}
	if err := s.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if stats, err := j.Status(); err != nil || stats.Sent != uint64(len(want)+2) {
		t.Fatal(stats, err)
	}
	for _, line := range strings.Split(b.String(), "\n") {
		if len(want) > 0 && line == want[0] {
			want = want[1:]
		}
	}
	if len(want) != 0 {
		t.Fatal("missing or reordered request lines", len(want))
	}
}
