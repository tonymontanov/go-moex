package main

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

func simulate(t *testing.T, mode string, history int, hold time.Duration) (result, string, error) {
	t.Helper()
	g := twimetest.New(t)
	g.SetKeepalive(15000)
	for i := 1; i <= history; i++ {
		g.Record(twime.ExecutionSingleReport{ClOrdID: uint64(i), TrdMatchID: int64(i), LastQty: 1})
	}
	var b bytes.Buffer
	cfg := twime.Config{Credentials: "HIDDEN", Journal: twime.NewJournal(&b), KeepaliveInterval: 10 * time.Second}
	if hold < time.Minute && mode == "session" {
		cfg.KeepaliveInterval = time.Second
	}
	cfg.Dialer = func(ctx context.Context, addr string) (net.Conn, error) {
		want := trade
		if mode == "recovery" {
			want = recovery
		}
		if addr != want {
			t.Fatal("wrong endpoint")
		}
		return new(net.Dialer).DialContext(ctx, "tcp", g.Addr())
	}
	ctx, cancel := context.WithTimeout(context.Background(), hold+6*time.Second)
	defer cancel()
	r, err := exercise(ctx, mode, cfg, hold)
	for len(g.Inbound()) > 0 {
		f := <-g.Inbound()
		switch f.Template() {
		case twime.TemplateEstablish, twime.TemplateSequence, twime.TemplateTerminate, twime.TemplateRetransmitRequest:
		default:
			t.Fatal("unexpected application message")
		}
	}
	if strings.Contains(b.String(), "HIDDEN") {
		t.Fatal("unmasked credential")
	}
	return r, b.String(), err
}

func TestSession(t *testing.T) {
	r, _, err := simulate(t, "session", 5, 1300*time.Millisecond)
	if err != nil || r.Connections != 2 || r.Journal.ClientBeats == 0 {
		t.Fatalf("session: %+v %v", r, err)
	}
}

func TestRanges(t *testing.T) {
	for _, tc := range []struct {
		mode         string
		history      int
		first, count uint64
	}{
		{"recovery", 1, 1, 1}, {"recovery", 1000, 1, 1000},
		{"recovery", 15, 1, 15}, {"last-five", 15, 11, 5}, {"last-five", 5, 1, 5},
	} {
		r, log, err := simulate(t, tc.mode, tc.history, 0)
		if err != nil || r.First != tc.first || r.Count != tc.count || strings.Count(log, "ExecutionSingleReport (") != int(tc.count) || strings.Count(log, "Retransmission (") != int((tc.count+9)/10) {
			t.Fatalf("range: %+v %v", r, err)
		}
	}
}

func TestIncomplete(t *testing.T) {
	for _, tc := range []struct {
		mode    string
		history int
	}{{"recovery", 0}, {"last-five", 4}, {"recovery", 1001}} {
		_, log, err := simulate(t, tc.mode, tc.history, 0)
		if err == nil || strings.Contains(log, "RetransmitRequest (") || strings.Count(log, "Terminate (") != 2 {
			t.Fatal("invalid replay issued or missing close")
		}
	}
}
