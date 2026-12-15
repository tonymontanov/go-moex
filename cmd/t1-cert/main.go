// t1-cert выполняет сессионные упражнения SPECTRA через Unix-туннели Т1.
// Торговые сообщения не отправляются. Логин должен быть свободен.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"time"

	"github.com/tonymontanov/go-moex/internal/twime"
)

const trade = "spectra-t1.moex.com:9000"
const recovery = "spectra-t1.moex.com:9001"

type result struct {
	Mode         string
	Connections  int
	First, Count uint64
	Journal      twime.JournalStats
}

func tunnel(ctx context.Context, addr string) (net.Conn, error) {
	if addr != trade && addr != recovery {
		return nil, errors.New("unexpected T1 address")
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	return new(net.Dialer).DialContext(ctx, "unix", "/work/t1-phase/"+port)
}

func wait(ctx context.Context, d time.Duration, done <-chan struct{}) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return errors.New("connection ended early")
	case <-t.C:
		return nil
	}
}

func exercise(ctx context.Context, mode string, cfg twime.Config, hold time.Duration) (result, error) {
	out := result{Mode: mode}
	if cfg.Journal == nil || cfg.Credentials == "" || cfg.Dialer == nil || cfg.NextSeqNo != 0 {
		return out, errors.New("missing isolated T1 configuration")
	}
	cfg.Addr = trade
	cycles := 1
	switch mode {
	case "session":
		cycles = 2
	case "last-five":
	case "recovery":
		cfg.Addr = recovery
	default:
		return out, errors.New("unknown exercise")
	}
	for i := 0; i < cycles; i++ {
		if i > 0 {
			if err := wait(ctx, twime.MinReconnectInterval+100*time.Millisecond, nil); err != nil {
				return out, err
			}
		}
		if err := one(ctx, cfg, hold, i, &out); err != nil {
			return out, err
		}
		out.Connections++
	}
	stats, err := cfg.Journal.Status()
	out.Journal = stats
	if err != nil {
		return out, err
	}
	n := uint64(cycles)
	if stats.Established != n || stats.ServerEnds != n || stats.ClientEnds != n || stats.Rejections != 0 || (mode != "last-five" && stats.ClientBeats == 0) {
		return out, errors.New("missing session evidence")
	}
	return out, nil
}

func one(ctx context.Context, cfg twime.Config, hold time.Duration, cycle int, out *result) error {
	var seen, first atomic.Uint64
	var bad atomic.Bool
	cfg.Handler = func(f twime.Frame) {
		if f.Retransmitted {
			if f.SeqNo != first.Load()+seen.Add(1)-1 {
				bad.Store(true)
			}
		}
	}
	before, err := cfg.Journal.Status()
	if err != nil {
		return err
	}
	s, err := twime.Dial(ctx, cfg)
	if err != nil {
		return err
	}
	defer s.Close()
	stop := context.AfterFunc(ctx, func() { _ = s.Close() })
	defer stop()
	if _, err := cfg.Journal.Status(); err != nil {
		return err
	}
	next := s.InitialNextSeqNo()
	if next == 0 || next == twime.NullUint64 {
		return errors.New("missing server cursor")
	}
	if out.Mode == "session" {
		if cycle == 0 {
			if err := wait(ctx, hold, s.Done()); err != nil {
				return err
			}
		}
	} else {
		if out.Mode == "recovery" {
			if err := s.Send(ctx, twime.Sequence{NextSeqNo: twime.NullUint64}); err != nil {
				return err
			}
			out.First, out.Count = 1, next-1
		} else if next >= 6 {
			out.First, out.Count = next-5, 5
		}
		if out.Count == 0 || out.Count > twime.DefaultMaxRecoverMessages {
			if err := s.Terminate(ctx); err != nil {
				return err
			}
			return errors.New("insufficient history or range beyond configured limit")
		}
		first.Store(out.First)
		if err := s.Replay(out.First, uint32(out.Count)); err != nil {
			return err
		}
		select {
		case <-s.Recovered():
		case <-ctx.Done():
			return ctx.Err()
		}
		if s.Err() != nil || bad.Load() || seen.Load() != out.Count {
			return errors.New("incomplete replay")
		}
	}
	if err := s.Terminate(ctx); err != nil {
		return err
	}
	after, err := cfg.Journal.Status()
	if err != nil {
		return err
	}
	if after.Established != before.Established+1 || after.ServerEnds != before.ServerEnds+1 || after.ClientEnds != before.ClientEnds+1 || after.Rejections != before.Rejections || ((out.Mode == "session" && cycle == 0 || out.Mode == "recovery") && after.ClientBeats == before.ClientBeats) {
		return errors.New("incomplete session exchange")
	}
	return nil
}

func run() error {
	if len(os.Args) != 3 || (os.Args[1] != "session" && os.Args[1] != "last-five" && os.Args[1] != "recovery") {
		return errors.New("usage: t1-cert session|last-five|recovery NEW_LOG_FILE")
	}
	login := os.Getenv("MOEX_TWIME_LOGIN")
	if login == "" || len(login) > twime.CredentialsLen {
		return errors.New("missing or invalid T1 login")
	}
	file, err := os.OpenFile(os.Args[2], os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if err != nil {
		return errors.New("cannot create new journal")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cfg := twime.Config{Dialer: tunnel, Credentials: login, KeepaliveInterval: 10 * time.Second, Journal: twime.NewJournal(file)}
	report, err := exercise(ctx, os.Args[1], cfg, time.Minute)
	flush, closeErr := file.Sync(), file.Close()
	if err != nil {
		return err
	}
	if flush != nil || closeErr != nil {
		return errors.New("journal not saved")
	}
	return json.NewEncoder(os.Stdout).Encode(report)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
