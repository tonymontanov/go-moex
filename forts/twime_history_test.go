package forts

import (
	"bytes"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestHistoryUnixIsolation(t *testing.T) {
	base, err := os.MkdirTemp("", "history-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(base)
	read := func(port string, expected uint64) (TWIMEHistory, error) {
		t.Helper()
		g := twimetest.New(t)
		for i := 1; i <= 12; i++ {
			g.Record(twime.SystemEvent{EventID: int64(i), TradingSessionID: 11706, TradSesEvent: twime.TradSesEventSessionDataReady})
		}
		sock := filepath.Join(base, port)
		l, err := net.Listen("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		go func() {
			u, e := l.Accept()
			if e != nil {
				return
			}
			defer u.Close()
			conn, e := net.DialTimeout("tcp", g.Addr(), time.Second)
			if e != nil {
				return
			}
			defer conn.Close()
			go func() { _, _ = io.Copy(u, conn); _ = u.Close() }()
			_, _ = io.Copy(conn, u)
		}()
		var buf bytes.Buffer
		cfg := moex.TWIMEConfig{Addr: "spectra-t0.moex.com:" + port, UnixSocket: sock, Credentials: "FIXTURE", Journal: moex.NewTWIMEJournal(&buf)}
		result, e := ReadTWIMEHistory(t.Context(), cfg, expected)
		for len(g.Inbound()) > 0 {
			f := <-g.Inbound()
			switch f.Template() {
			case twime.TemplateEstablish, twime.TemplateSequence, twime.TemplateTerminate:
			case twime.TemplateRetransmitRequest:
				if expected != 13 {
					t.Fatal("запрос на чужом курсоре")
				}
			default:
				t.Fatal("торговое сообщение")
			}
		}
		return result, e
	}
	if _, e := read("59001", 12); e == nil {
		t.Fatal("смена курсора")
	}
	tail, e := read("59000", 13)
	if e != nil || tail.First != 8 || tail.Next != 13 || len(tail.Hashes) != 5 {
		t.Fatal(tail, e)
	}
	full, e := read("59001", 13)
	if e != nil || full.First != 1 || full.Next != 13 || full.SystemEvents != 12 || len(full.Hashes) != 12 || !slices.Equal(full.Hashes[7:], tail.Hashes) {
		t.Fatal(full, e)
	}
}
