package forts

import (
	"context"
	"errors"
	"net"
	"path/filepath"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/internal/twime"
)

type TWIMEHistory = twime.History

// ReadTWIMEHistory читает историю тестовой сессии по назначенному Unix-туннелю.
// На транзакционном порту запрашивает последние пять ответов, на Recovery
// весь доступный диапазон до 1000 ответов. Курсор задаётся до входа.
// Не влияет на состояние торгового клиента или его рабочий курсор.
func ReadTWIMEHistory(ctx context.Context, cfg moex.TWIMEConfig, expected uint64) (TWIMEHistory, error) {
	var tail bool
	switch cfg.Addr {
	case "spectra-t0.moex.com:59000", "spectra-t1.moex.com:9000":
		tail = true
	case "spectra-t0.moex.com:59001", "spectra-t1.moex.com:9001":
	default:
		return TWIMEHistory{}, errors.New("expected a SPECTRA test endpoint")
	}
	_, port, _ := net.SplitHostPort(cfg.Addr)
	if expected <= 1 || expected == twime.NullUint64 || !filepath.IsAbs(cfg.UnixSocket) || filepath.Base(cfg.UnixSocket) != port {
		return TWIMEHistory{}, errors.New("missing TWIME cursor or tunnel")
	}
	return twime.ReadHistory(ctx, twime.Config{Addr: cfg.Addr, Credentials: cfg.Credentials, Journal: cfg.Journal, KeepaliveInterval: cfg.KeepaliveInterval, DialTimeout: cfg.DialTimeout, EstablishTimeout: cfg.EstablishTimeout,
		Dialer: func(ctx context.Context, _ string) (net.Conn, error) {
			d := net.Dialer{Timeout: cfg.DialTimeout}
			return d.DialContext(ctx, "unix", cfg.UnixSocket)
		}}, expected, tail)
}
