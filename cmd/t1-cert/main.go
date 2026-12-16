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
	"path/filepath"
	"regexp"
	"sync/atomic"
	"time"

	"github.com/tonymontanov/go-moex/internal/twime"
)

const trade = "spectra-t1.moex.com:9000"
const recovery = "spectra-t1.moex.com:9001"

const trade0 = "spectra-t0.moex.com:59000"
const recovery0 = "spectra-t0.moex.com:59001"

// Т0 запускается из отдельного каталога со свежей парой Unix-сокетов.
func tunnel0(ctx context.Context, addr string) (net.Conn, error) {
	if addr != trade0 && addr != recovery0 {
		return nil, errors.New("unexpected T0 address")
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	return new(net.Dialer).DialContext(ctx, "unix", "t0-phase/"+port)
}

func profileLogin(home, stand, account string) (string, error) {
	invalid := errors.New("invalid test profile")
	if !(stand == "t0" && (account == "FZ0002X" || account == "FZ0002Y") || stand == "t1" && (account == "FZ0001v" || account == "FZ0001x")) {
		return "", invalid
	}
	path := filepath.Join(home, ".config", "bdpb", "moex-spectra-"+stand, account+".env")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return "", invalid
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", invalid
	}
	matches := regexp.MustCompile(`(?m)^MOEX_TWIME_LOGIN=(?:'([a-zA-Z0-9_-]+)'|"([a-zA-Z0-9_-]+)"|([a-zA-Z0-9_-]+))$`).FindAllSubmatch(data, -1)
	if len(matches) != 1 {
		return "", invalid
	}
	login := string(matches[0][1]) + string(matches[0][2]) + string(matches[0][3])
	if len(login) > twime.CredentialsLen {
		return "", invalid
	}
	return login, nil
}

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
	return exerciseOn(ctx, mode, cfg, hold, false)
}

func exerciseOn(ctx context.Context, mode string, cfg twime.Config, hold time.Duration, t0 bool) (result, error) {
	out := result{Mode: mode}
	if cfg.Journal == nil || cfg.Credentials == "" || cfg.Dialer == nil || cfg.NextSeqNo != 0 {
		return out, errors.New("missing isolated TWIME configuration")
	}
	cfg.Addr = trade
	if t0 {
		cfg.Addr = trade0
	}
	cycles := 1
	switch mode {
	case "session":
		cycles = 2
	case "last-five":
	case "recovery":
		cfg.Addr = recovery
		if t0 {
			cfg.Addr = recovery0
		}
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
	args := os.Args[1:]
	t0 := len(args) == 4 && args[0] == "--t0"
	login := os.Getenv("MOEX_TWIME_LOGIN")
	dial := tunnel
	if t0 || len(args) == 4 && args[0] == "--t1" {
		if login != "" {
			return errors.New("ambient login forbidden for selected profile")
		}
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		login, err = profileLogin(home, args[0][2:], args[1])
		if err != nil {
			return err
		}
		args = args[2:]
		if t0 {
			dial = tunnel0
		} else {
			dial = func(ctx context.Context, addr string) (net.Conn, error) {
				if addr != trade && addr != recovery {
					return nil, errors.New("unexpected T1 address")
				}
				_, port, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, err
				}
				return new(net.Dialer).DialContext(ctx, "unix", "t1-phase/"+port)
			}
		}
	}
	if len(args) != 2 || (args[0] != "session" && args[0] != "last-five" && args[0] != "recovery") {
		return errors.New("usage: t1-cert [--t0 ACCOUNT | --t1 ACCOUNT] session|last-five|recovery NEW_LOG_FILE")
	}
	if login == "" || len(login) > twime.CredentialsLen {
		return errors.New("missing or invalid login")
	}
	file, err := os.OpenFile(args[1], os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if err != nil {
		return errors.New("cannot create new journal")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cfg := twime.Config{Dialer: dial, Credentials: login, KeepaliveInterval: 10 * time.Second, Journal: twime.NewJournal(file)}
	report, err := exerciseOn(ctx, args[0], cfg, time.Minute, t0)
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
