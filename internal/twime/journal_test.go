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
