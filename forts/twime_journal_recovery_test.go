package forts

import (
	"bytes"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// Stop at the first order attempt, independently of socket delivery.
// The file is the only evidence a fresh process would see at that point.
type journalCut struct {
	file             *os.File
	mode             string
	entered, release chan struct{}
}

func (w *journalCut) Write(b []byte) (int, error) {
	if !bytes.HasPrefix(b, []byte("NewOrderSingle (")) {
		return w.file.Write(b)
	}
	size := len(b)
	switch w.mode {
	case "before", "pause":
		size = 0
	case "torn":
		size--
	}
	n, err := w.file.Write(b[:size])
	if err != nil {
		return n, err
	}
	close(w.entered)
	<-w.release
	if w.mode == "pause" {
		return w.file.Write(b)
	}
	// The stopped process cannot drain any later events.
	return n, io.ErrClosedPipe
}

func TestPipeJournalRecovery(t *testing.T) {
	for _, mode := range []string{"before", "torn", "after", "pause"} {
		t.Run(mode, func(t *testing.T) {
			file, err := os.CreateTemp(t.TempDir(), "journal")
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			w := &journalCut{file: file, mode: mode, entered: make(chan struct{}), release: make(chan struct{})}
			resume := sync.OnceFunc(func() { close(w.release) })
			defer resume()
			j := moex.NewGuardedTWIMEJournal(w)
			guard := &pipeGuard{epoch: 1, until: time.Now().Add(time.Minute), left: 3}
			c := pipeClient(t, j, guard.grant)
			g, conn := twimetest.NewPipe(t)
			connectPipe(t, c, g, conn)
			order, err := c.Trading().CreateOrder(t.Context(), pipeOrder("31"))
			if err != nil {
				t.Fatal(err)
			}
			g.Expect(twime.TemplateNewOrderSingle, time.Second)
			select {
			case <-w.entered:
			case <-time.After(time.Second):
				t.Fatal("writer never reached attempt")
			}
			if _, err := c.Trading().CancelOrder(t.Context(), types.CancelOrderRequest{ClientOrderID: "32", OrderID: order.OrderID}); err != nil {
				t.Fatal(err)
			}
			g.Expect(twime.TemplateOrderCancelRequest, time.Second)
			if stats, err := j.Snapshot(); err != nil || stats.Enqueued != 3 || stats.Transmitted != 3 || stats.Sent != 1 {
				t.Fatal(stats, err)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			g.Expect(twime.TemplateTerminate, time.Second)
			resume()
			stats, err := j.Status()
			if mode == "pause" {
				if err != nil || stats.Sent != 4 || stats.Received != 4 || stats.Dropped != 0 {
					t.Fatal(stats, err)
				}
			} else if err == nil || stats.Dropped == 0 {
				t.Fatal("lost tail went unnoticed", stats, err)
			}
			if mode == "after" && stats.Sent != 2 {
				t.Fatal("complete attempt missing from Sent", stats)
			}
			if err := file.Sync(); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(file.Name())
			if err != nil {
				t.Fatal(err)
			}
			var records []string
			end, err := ReadTWIMEJournalPrefix(bytes.NewReader(raw), func(line string) error {
				records = append(records, line)
				return nil
			})
			if mode == "torn" {
				if !errors.Is(err, io.ErrUnexpectedEOF) || end >= int64(len(raw)) || !bytes.HasPrefix(raw[end:], []byte("NewOrderSingle (")) {
					t.Fatal(end, err)
				}
			} else if err != nil || end != int64(len(raw)) {
				t.Fatal(end, err)
			}
			want := map[string]int{"before": 2, "torn": 2, "after": 3, "pause": 8}[mode]
			if len(records) != want || !strings.HasPrefix(records[0], "Establish (") ||
				!strings.HasPrefix(records[1], "EstablishmentAck (") ||
				want > 2 && !strings.Contains(records[2], "ClOrdID=31,") {
				t.Fatal("unexpected recovered prefix", len(records))
			}

			// Only the owner can checkpoint a CHASE budget on a clean
			// pause. A lost tail must start with entry disabled, even
			// when the file ends exactly on a record boundary.
			restarted := &pipeGuard{}
			if mode == "pause" {
				if guard.left != 1 || !strings.HasPrefix(records[4], "OrderCancelRequest (") {
					t.Fatal("wrong pause state")
				}
				restarted.epoch, restarted.until, restarted.left = guard.epoch, guard.until, guard.left
			}
			next := pipeClient(t, nil, restarted.grant)
			if next.TWIMEState().Connected {
				t.Fatal("automatic login")
			}
			peer, pipe := twimetest.NewPipe(t)
			connectPipe(t, next, peer, pipe)
			if mode == "pause" {
				if _, err := next.Trading().CreateOrder(t.Context(), pipeOrder("33")); err != nil {
					t.Fatal(err)
				}
				if id := twimetest.ClOrdID(peer.Expect(twime.TemplateNewOrderSingle, time.Second)); id != 33 {
					t.Fatal(id)
				}
			}
			for _, id := range []string{"31", "34"} {
				if _, err := next.Trading().CreateOrder(t.Context(), pipeOrder(id)); !errors.Is(err, ErrTWIMESendRevoked) {
					t.Fatal(err)
				}
			}
			if err := next.Close(); err != nil {
				t.Fatal(err)
			}
			peer.Expect(twime.TemplateTerminate, time.Second)
		})
	}
}

func TestJournalAccountFraming(t *testing.T) {
	for _, tc := range []struct {
		message twime.Marshaler
		suffix  string
	}{
		{
			twime.NewOrderSingle{Account: "A\nB\r'\\C"},
			`, Account='A\x0aB\x0d\x27\x5cC')`,
		},
		{
			twime.OrderMassCancelRequest{Account: "TEST%%%", SecurityGroup: "X\x00Y\n "},
			`, Account='TEST%%%', SecurityGroup='X\x00Y\x0a')`,
		},
	} {
		f, err := twime.NewReader(bytes.NewReader(tc.message.Append(nil))).ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		line, err := twime.CertificationLine(f, tc.message)
		if err != nil {
			t.Fatal(err)
		}
		end, err := ReadTWIMEJournalPrefix(strings.NewReader(line+"\n"), nil)
		if err != nil || end != int64(len(line)+1) || !strings.HasSuffix(line, tc.suffix) {
			t.Errorf("%T: offset=%d err=%v line=%q", tc.message, end, err, line)
		}
	}
}

func TestPipeJournalPrefixBoundary(t *testing.T) {
	m := twime.Sequence{NextSeqNo: 1}
	f, err := twime.NewReader(bytes.NewReader(m.Append(nil))).ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	line, err := twime.CertificationLine(f, m)
	if err != nil {
		t.Fatal(err)
	}
	line += "\n"
	if end, err := ReadTWIMEJournalPrefix(strings.NewReader(""), nil); end != 0 || err != nil {
		t.Fatal(end, err)
	}
	if end, err := ReadTWIMEJournalPrefix(strings.NewReader(line+"broken\n"+line), nil); end != int64(len(line)) || err == nil {
		t.Fatal(end, err)
	}
	if end, err := ReadTWIMEJournalPrefix(strings.NewReader(line), func(string) error {
		return io.ErrClosedPipe
	}); end != 0 || err != io.ErrClosedPipe {
		t.Fatal(end, err)
	}
}
