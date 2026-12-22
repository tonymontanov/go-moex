// Потоковый наблюдатель ASTS. Архив использует часы PCAP, UDP требует
// явного назначения всех восьми групп. Результат — по одному JSON на строку.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tonymontanov/go-moex/asts/fast"
	"github.com/tonymontanov/go-moex/internal/pcap"
)

func replay(ctx context.Context, c fast.Config, path string, interval time.Duration, emit func(fast.View) error) error {
	s, err := fast.New(c)
	if err != nil {
		return err
	}
	src, err := pcap.Open(path, "")
	if err != nil {
		return err
	}
	defer src.Close()
	var now, next time.Time
	send := func(ts time.Time) error {
		v, err := s.Poll(ts)
		if err != nil {
			return err
		}
		return emit(v)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		p, err := src.Reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if p.TS.Before(now) {
			return fmt.Errorf("кадр %d: время PCAP убывает", p.Index+1)
		}
		now = p.TS
		if next.IsZero() {
			next = now.Add(interval)
		}
		if !now.Before(next) {
			if err := send(next); err != nil {
				return err
			}
			// Длинная пауза не должна порождать неограниченную серию отчётов.
			if now.Sub(next) >= interval {
				if err := send(now); err != nil {
					return err
				}
				next = now
			}
			next = next.Add(interval)
		}
		if err := s.Feed(now, netip.AddrPortFrom(netip.AddrFrom4(p.DstIP), p.DstPort), p.Payload); err != nil {
			return fmt.Errorf("кадр %d: %w", p.Index+1, err)
		}
	}
	if now.IsZero() {
		return errors.New("пустая запись")
	}
	return send(now.Add(c.Holdback))
}

func watch(ctx context.Context) error {
	var c fast.Config
	flag.StringVar(&c.Market, "market", "", "equity или currency")
	flag.StringVar(&c.Board, "board", "", "режим торгов")
	flag.StringVar(&c.Symbol, "symbol", "", "инструмент")
	flag.DurationVar(&c.Holdback, "holdback", 100*time.Millisecond, "окно перестановки")
	flag.DurationVar(&c.Silence, "silence", 15*time.Second, "максимальное молчание канала")
	flag.DurationVar(&c.MaxSnapshotAge, "snapshot-age", 5*time.Minute, "срок действия сверенного W")
	flag.DurationVar(&c.MaxDelay, "max-delay", 3*time.Second, "допустимая задержка сообщения")
	flag.DurationVar(&c.MaxFuture, "max-future", time.Second, "допустимое опережение часов")
	interval := flag.Duration("interval", time.Second, "период отчётов")
	capture := flag.String("pcap", "", "путь к локальной записи Production2")
	groups := flag.String("groups", "", "путь к JSON с назначениями восьми групп UDP")
	metricsAddr := flag.String("metrics-listen", "", "HTTP /metrics для UDP, только loopback IP:порт")
	flag.Parse()
	if *metricsAddr != "" && *capture != "" {
		return errors.New("метрики доступны только в режиме UDP")
	}
	if (*groups == "") == (*capture == "") || *interval <= 0 || *interval >= c.Silence || *interval >= c.MaxSnapshotAge || flag.NArg() != 0 {
		return errors.New("выберите один из -pcap и -groups, укажите положительный период меньше сроков свежести")
	}
	source := "pcap"
	if *groups != "" {
		source = "udp"
	}
	enc := json.NewEncoder(os.Stdout)
	send := func(v fast.View) error {
		return enc.Encode(struct {
			Source string `json:"source"`
			fast.View
		}{source, v})
	}
	if *capture != "" {
		return replay(ctx, c, *capture, *interval, send)
	}
	f, err := os.Open(*groups)
	if err != nil {
		return err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	var subs []fast.Subscription
	if err := dec.Decode(&subs); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return errors.New("данные после списка подписок")
	}
	if *metricsAddr == "" {
		return fast.Run(ctx, c, subs, *interval, send)
	}
	m := &monitor{interval: *interval}
	c.Metrics = m
	return serveMetrics(ctx, *metricsAddr, m, func(ctx context.Context) error {
		return fast.Run(ctx, c, subs, *interval, func(v fast.View) error { m.update(v); return send(v) })
	})
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := watch(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
