package twime_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

type shortWriter struct{}

func (shortWriter) Write(b []byte) (int, error) { return len(b) - 1, nil }

func TestJournalBatch(t *testing.T) {
	for _, broken := range []bool{false, true} {
		g := twimetest.New(t)
		var b bytes.Buffer
		j := twime.NewJournal(&b)
		if broken {
			j = twime.NewJournal(shortWriter{})
		}
		s, l := dialTest(t, g, twime.Config{Journal: j, KeepaliveInterval: time.Minute})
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
	g := twimetest.New(t)
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		if f.Template() != twime.TemplateEstablish {
			return false
		}
		g.Push(twime.EstablishmentAck{NextSeqNo: 1, RequestTimestamp: 1, KeepaliveInterval: 1000})
		return true
	})
	j := twime.NewJournal(&bytes.Buffer{})
	s, err := twime.Dial(context.Background(), twime.Config{Addr: g.Addr(), Credentials: "TEST", Journal: j})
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
		g := twimetest.New(t)
		j := twime.NewGuardedJournal(&failJournalLine{"NewOrderSingle (", skip})
		s, _ := dialTest(t, g, twime.Config{Journal: j, KeepaliveInterval: time.Minute})
		g.Expect(twime.TemplateEstablish, time.Second)
		if err := s.Send(t.Context(), nos(1), nos(2)); err != twime.ErrJournalBlocked {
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
	g := twimetest.New(t)
	j := twime.NewGuardedJournal(&failJournalLine{"NewOrderSingleResponse (", 0})
	s, l := dialTest(t, g, twime.Config{Journal: j, KeepaliveInterval: time.Minute})
	if err := s.Send(t.Context(), nos(1)); err != nil {
		t.Fatal(err)
	}
	if reply, err := l.next(t, time.Second).NewOrderSingleResponse(); err != nil || reply.ClOrdID != 1 {
		t.Fatal(err)
	}
	if err := s.TrySend(nos(2)); err != twime.ErrJournalBlocked {
		t.Fatal(err)
	}
	if err := s.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
}

type cancelOnWrite struct{ cancel context.CancelFunc }

func (w cancelOnWrite) Write(b []byte) (int, error) {
	if bytes.Contains(b, []byte("NewOrderSingle (")) {
		w.cancel()
	}
	return len(b), nil
}

func TestAbortBeforeTransportWrite(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	g := twimetest.New(t)
	j := twime.NewGuardedJournal(cancelOnWrite{cancel})
	s, _ := dialTest(t, g, twime.Config{Journal: j, KeepaliveInterval: time.Minute})
	g.Expect(twime.TemplateEstablish, time.Second)
	if err := s.Send(ctx, nos(1)); err != context.Canceled {
		t.Errorf("после отмены: %v", err)
	}
	if err := s.Send(ctx, nos(2)); err != context.Canceled {
		t.Errorf("повтор с истёкшим контекстом: %v", err)
	}
	if err := s.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateTerminate, time.Second)
	if _, err := j.Status(); err == nil {
		t.Fatal("неотправленная попытка попала в действительный журнал")
	}
}

func TestGuardedJournalMode(t *testing.T) {
	var j *twime.Journal
	if j.Guarded() || twime.NewJournal(nil).Guarded() || !twime.NewGuardedJournal(nil).Guarded() {
		t.Fatal("неверный режим журнала")
	}
}
