package main

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func simulate(t *testing.T, mode string, history int, hold time.Duration) (result, string, error) {
	return simulateOn(t, mode, history, hold, false)
}
func simulateOn(t *testing.T, mode string, history int, hold time.Duration, t0 bool) (result, string, error) {
	t.Helper()
	var gateways []*twimetest.Gateway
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
		if t0 {
			want = trade0
			if mode == "recovery" {
				want = recovery0
			}
		}
		if addr != want {
			t.Fatal("wrong endpoint")
		}
		g, pipe := twimetest.NewPipe(t)
		g.SetKeepalive(15000)
		for i := 1; i <= history; i++ {
			g.Record(twime.ExecutionSingleReport{ClOrdID: uint64(i), TrdMatchID: int64(i), LastQty: 1})
		}
		gateways = append(gateways, g)
		return pipe, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), hold+6*time.Second)
	defer cancel()
	r, err := exerciseOn(ctx, mode, cfg, hold, t0)
	for _, g := range gateways {
		for len(g.Inbound()) > 0 {
			f := <-g.Inbound()
			switch f.Template() {
			case twime.TemplateEstablish, twime.TemplateSequence, twime.TemplateTerminate, twime.TemplateRetransmitRequest:
			default:
				t.Fatal("unexpected application message")
			}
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
		r, log, err := simulate(t, tc.mode, tc.history, 0)
		if !errors.Is(err, twime.ErrRecovery) || r.Journal.ClientEnds != 1 || r.Journal.ServerEnds != 1 || strings.Contains(log, "RetransmitRequest (") || strings.Count(log, "Terminate (") != 2 {
			t.Fatal("invalid replay issued or missing close")
		}
	}
}

func TestT0(t *testing.T) {
	for _, mode := range []string{"last-five", "recovery"} {
		r, _, err := simulateOn(t, mode, 13, 0, true)
		if err != nil || r.First+r.Count != 14 || (mode == "last-five" && r.First != 9) || (mode == "recovery" && r.First != 1) {
			t.Fatalf("%+v %v", r, err)
		}
	}
	for _, addr := range []string{trade, recovery, "spectra-t0.moex.com:9000", "spectra-t1.moex.com:59001"} {
		if _, err := tunnel0(context.Background(), addr); err == nil || err.Error() != "unexpected T0 address" {
			t.Fatal(addr, err)
		}
	}
	home := t.TempDir()
	dir := filepath.Join(home, ".config/bdpb/moex-spectra-t0")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, a := range []string{"FZ0002X", "FZ0002Y", "FZ0001v", "FZ0001x"} {
		if err := os.WriteFile(filepath.Join(dir, a+".env"), []byte("MOEX_TWIME_LOGIN='"+a+"'\n"), 0600); err != nil {
			t.Fatal(err)
		}
		got, err := profileLogin(home, "t0", a)
		if strings.HasPrefix(a, "FZ0002") {
			if err != nil || got != a {
				t.Fatal(a, err)
			}
		} else if err == nil {
			t.Fatal(a)
		}
	}
}

type pausedJournal struct {
	buf     bytes.Buffer
	release chan struct{}
	fail    bool
}

func (w *pausedJournal) Write(b []byte) (int, error) {
	if bytes.HasPrefix(b, []byte("Terminate (")) {
		if w.fail {
			return 0, errors.New("test journal failure")
		}
		<-w.release
	}
	return w.buf.Write(b)
}

func TestIncompleteWaitsForJournal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, pipe := twimetest.NewPipe(t)
		w := &pausedJournal{release: make(chan struct{})}
		cfg := twime.Config{Credentials: "TEST", Journal: twime.NewJournal(w),
			Dialer: func(context.Context, string) (net.Conn, error) { return pipe, nil }}
		done := make(chan struct{})
		var r result
		var err error
		go func() {
			defer close(done)
			r, err = exercise(t.Context(), "recovery", cfg, 0)
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Error("exercise returned before journal drain")
		default:
		}
		close(w.release)
		<-done
		if !errors.Is(err, twime.ErrRecovery) || r.Journal.ClientEnds != 1 || r.Journal.ServerEnds != 1 {
			t.Fatal(r, err)
		}
		if strings.Count(w.buf.String(), "Terminate (") != 2 {
			t.Fatal("incomplete transcript")
		}
	})
}

func TestIncompletePreservesJournalError(t *testing.T) {
	_, pipe := twimetest.NewPipe(t)
	j := twime.NewJournal(&pausedJournal{fail: true})
	cfg := twime.Config{Credentials: "TEST", Journal: j,
		Dialer: func(context.Context, string) (net.Conn, error) { return pipe, nil }}
	r, err := exercise(t.Context(), "recovery", cfg, 0)
	stats, journalErr := j.Snapshot()
	if !errors.Is(err, twime.ErrRecovery) || journalErr == nil || !errors.Is(err, journalErr) || r.Journal != stats || stats.Dropped == 0 {
		t.Fatal(r, err, journalErr)
	}
}

func TestFinishJournal(t *testing.T) {
	syncErr := &os.PathError{Op: "sync", Path: "test.log", Err: errors.New("sync failed")}
	closeErr := &os.PathError{Op: "close", Path: "test.log", Err: errors.New("close failed")}
	for _, tc := range []struct {
		name                      string
		runErr, syncErr, closeErr error
	}{
		{"success", nil, nil, nil},
		{"exercise", twime.ErrRecovery, nil, nil},
		{"sync", nil, syncErr, nil},
		{"close", nil, nil, closeErr},
		{"sync and close", nil, syncErr, closeErr},
		{"exercise and sync", twime.ErrRecovery, syncErr, nil},
		{"exercise and close", twime.ErrRecovery, nil, closeErr},
		{"all failures", twime.ErrRecovery, syncErr, closeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := finishJournal(tc.runErr, tc.syncErr, tc.closeErr)
			if tc.syncErr == nil && tc.closeErr == nil {
				if err != tc.runErr {
					t.Fatalf("got %v, want %v", err, tc.runErr)
				}
				return
			}
			for _, cause := range []error{tc.runErr, tc.syncErr, tc.closeErr} {
				if cause != nil && !errors.Is(err, cause) {
					t.Errorf("lost %v in %v", cause, err)
				}
			}
			if err == nil || !strings.Contains(err.Error(), "journal not saved") || strings.Contains(err.Error(), "test.log") {
				t.Errorf("unexpected diagnostic: %v", err)
			}
		})
	}
}
