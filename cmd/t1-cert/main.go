// t1-cert runs SPECTRA certification exercises through Unix tunnels.
// Use an idle login. The T1-only orders exercise places orders and cancels
// all futures and options orders on the selected account, including existing ones.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/tonymontanov/go-moex/internal/twime"
)

const trade = "spectra-t1.moex.com:9000"
const recovery = "spectra-t1.moex.com:9001"
const t1ProfileA, t1ProfileB = "FZ0001v", "FZ0001x"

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

func tunnel1(ctx context.Context, addr string) (net.Conn, error) {
	if addr != trade && addr != recovery {
		return nil, errors.New("unexpected T1 address")
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	return new(net.Dialer).DialContext(ctx, "unix", "t1-phase/"+port)
}

type profile struct {
	login, account string
}

func profileLogin(home, stand, account string) (string, error) {
	p, err := readProfile(home, stand, account, false)
	return p.login, err
}

func readProfile(home, stand, account string, orders bool) (profile, error) {
	invalid := errors.New("invalid test profile")
	if !(stand == "t0" && (account == "FZ0002X" || account == "FZ0002Y") || stand == "t1" && (account == t1ProfileA || account == t1ProfileB)) {
		return profile{}, invalid
	}
	path := filepath.Join(home, ".config", "bdpb", "moex-spectra-"+stand, account+".env")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return profile{}, invalid
	}
	if orders && (stand != "t1" || info.Mode().Perm() != 0600) {
		return profile{}, invalid
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return profile{}, invalid
	}
	matches := regexp.MustCompile(`(?m)^MOEX_TWIME_LOGIN=(?:'([a-zA-Z0-9_-]+)'|"([a-zA-Z0-9_-]+)"|([a-zA-Z0-9_-]+))$`).FindAllSubmatch(data, -1)
	if len(matches) != 1 {
		return profile{}, invalid
	}
	login := string(matches[0][1]) + string(matches[0][2]) + string(matches[0][3])
	if len(login) > twime.CredentialsLen {
		return profile{}, invalid
	}
	p := profile{login: login}
	if orders {
		if len(regexp.MustCompile(`(?m)^MOEX_TWIME_LOGIN=`).FindAll(data, -1)) != 1 {
			return profile{}, invalid
		}
		values := regexp.MustCompile(`(?m)^MOEX_TWIME_ACCOUNT=(.*)$`).FindAllSubmatch(data, -1)
		if len(values) != 1 {
			return profile{}, invalid
		}
		value := string(values[0][1])
		if value == "'"+account+"'" || value == `"`+account+`"` {
			value = value[1 : len(value)-1]
		}
		if len(value) != twime.AccountLen || value != account {
			return profile{}, invalid
		}
		p.account = value
	}
	return p, nil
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
	out, err := exerciseCycles(ctx, mode, cfg, hold, t0)
	return finishExercise(out, err, cfg.Journal)
}

func finishExercise(out result, err error, journal *twime.Journal) (result, error) {
	if journal == nil {
		return out, err
	}
	// The caller may inspect, sync or close the writer as soon as we
	// return, even after an unsuccessful handshake or recovery.
	stats, journalErr := journal.Status()
	out.Journal = stats
	if err != nil {
		if journalErr != nil && !errors.Is(err, journalErr) {
			err = errors.Join(err, journalErr)
		}
		return out, err
	}
	if journalErr != nil {
		return out, journalErr
	}
	n := uint64(out.Connections)
	if stats.Established != n || stats.ServerEnds != n || stats.ClientEnds != n || stats.Rejections != 0 || (out.Mode != "last-five" && stats.ClientBeats == 0) {
		return out, errors.New("missing session evidence")
	}
	return out, nil
}

func exerciseCycles(ctx context.Context, mode string, cfg twime.Config, hold time.Duration, t0 bool) (result, error) {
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
	return out, nil
}

func one(ctx context.Context, cfg twime.Config, hold time.Duration, cycle int, out *result) error {
	if out.Mode != "session" {
		history, err := twime.ReadHistory(ctx, cfg, 0, out.Mode == "last-five")
		if err == nil {
			out.First, out.Count = history.First, history.Next-history.First
		}
		return err
	}
	cfg.Handler = func(twime.Frame) {}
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
	if cycle == 0 {
		if err := wait(ctx, hold, s.Done()); err != nil {
			return err
		}
	}
	if err := s.Terminate(ctx); err != nil {
		return err
	}
	after, err := cfg.Journal.Status()
	if err != nil {
		return err
	}
	if after.Established != before.Established+1 || after.ServerEnds != before.ServerEnds+1 || after.ClientEnds != before.ClientEnds+1 || after.Rejections != before.Rejections || (cycle == 0 && after.ClientBeats == before.ClientBeats) {
		return errors.New("incomplete session exchange")
	}
	return nil
}

func run() error {
	return runCert(os.Args[1:], os.Stdout, tunnel1)
}

func runCert(args []string, stdout io.Writer, dialT1 func(context.Context, string) (net.Conn, error)) error {
	var orders *orderParams
	if len(args) >= 3 && args[2] == "orders" {
		if args[0] != "--t1" || len(args) < 4 {
			return errors.New(ordersUsage)
		}
		params, err := parseOrders(args[4:], time.Now())
		if err != nil {
			return err
		}
		orders = &params
		args = args[:4]
	}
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
		if orders != nil {
			if os.Getenv("MOEX_TWIME_ACCOUNT") != "" {
				return errors.New("ambient account forbidden for selected profile")
			}
			p, err := readProfile(home, "t1", args[1], true)
			if err != nil {
				return err
			}
			login, orders.account = p.login, p.account
		} else {
			login, err = profileLogin(home, args[0][2:], args[1])
			if err != nil {
				return err
			}
		}
		args = args[2:]
		if t0 {
			dial = tunnel0
		} else {
			dial = dialT1
		}
	}
	if len(args) != 2 || (orders == nil && args[0] != "session" && args[0] != "last-five" && args[0] != "recovery") {
		return errors.New("usage: t1-cert [--t0 ACCOUNT | --t1 ACCOUNT] session|last-five|recovery NEW_LOG_FILE\n" + ordersUsage)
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
	cfg := twime.Config{Dialer: dial, Credentials: login, KeepaliveInterval: 10 * time.Second}
	var report result
	if orders != nil {
		cfg.Journal = twime.NewGuardedJournal(file)
		report, err = exerciseOrders(ctx, cfg, *orders)
	} else {
		cfg.Journal = twime.NewJournal(file)
		report, err = exerciseOn(ctx, args[0], cfg, time.Minute, t0)
	}
	if err := finishJournal(err, file.Sync(), file.Close()); err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(report)
}

// Keep file paths out of stderr while preserving the underlying I/O errors.
type journalSaveError struct{ cause error }

func (e journalSaveError) Error() string { return "journal not saved" }
func (e journalSaveError) Unwrap() error { return e.cause }

func finishJournal(runErr, syncErr, closeErr error) error {
	if saveErr := errors.Join(syncErr, closeErr); saveErr != nil {
		return errors.Join(runErr, journalSaveError{cause: saveErr})
	}
	return runErr
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
