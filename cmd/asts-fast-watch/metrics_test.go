package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/asts/fast"
)

func TestMetrics(t *testing.T) {
	m := &monitor{interval: time.Second}
	c := archiveConfig()
	c.Metrics = m
	s, err := fast.New(c)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	v, err := s.Poll(at)
	if err != nil {
		t.Fatal(err)
	}
	v.Channels[0].B = true
	v.Channels[0].UntilB = at.Add(time.Millisecond)
	v.State = "tracking"
	v.Book = &fast.Book{ValidUntil: at.Add(time.Millisecond), SnapshotAt: at.Add(-time.Second), Report: 45, VerifiedReport: 30}
	m.update(v)
	text := m.render(at)
	for _, sample := range []string{
		`moex_asts_fast_line_up{market="currency",channel="OLR",line="B"} 1`,
		`moex_asts_fast_packets_total{channel="IDF",line="A",market="currency"} 0`,
		`moex_asts_fast_book_available{market="currency"} 1`,
		`moex_asts_fast_snapshot_age_seconds{market="currency"} 1`,
		`moex_asts_fast_unverified_reports{market="currency"} 15`,
	} {
		if !strings.Contains(text, sample+"\n") {
			t.Fatal(sample, text)
		}
	}
	if strings.Count(text, "moex_asts_fast_line_up{") != 8 || strings.Contains(text, c.Symbol) || strings.Contains(text, c.Board) {
		t.Fatal(text)
	}
	expired := m.render(at.Add(time.Millisecond))
	if !strings.Contains(expired, `moex_asts_fast_book_available{market="currency"} 0`) || !strings.Contains(expired, `moex_asts_fast_line_up{market="currency",channel="OLR",line="B"} 0`) || strings.Contains(expired, "snapshot_age") {
		t.Fatal(expired)
	}
	stale := m.render(at.Add(2 * time.Second))
	if !strings.Contains(stale, `moex_asts_fast_book_available{market="currency"} 0`) || strings.Contains(stale, "line_up") || strings.Contains(stale, "snapshot_age") || strings.Contains(stale, "tracking") {
		t.Fatal(stale)
	}
	a, _ := fast.Destination(c.Market, "OLS", "A")
	if err := s.Feed(at, a, []byte{1}); err == nil {
		t.Fatal("ожидалась ошибка")
	}
	for range 3 {
		v, err = s.Poll(at)
		if err == nil {
			t.Fatal("потеря ошибки")
		}
		m.update(v)
	}
	if text := m.render(at); !strings.Contains(text, `moex_asts_fast_failures_total{market="currency"} 1`) || strings.Contains(text, "snapshot_age") {
		t.Fatal(text)
	}
}

func TestMetricsLoopback(t *testing.T) {
	m := &monitor{interval: time.Second}
	for _, addr := range []string{"0.0.0.0:0", "localhost:0", ":8080", "[::]:0"} {
		if err := serveMetrics(t.Context(), addr, m, func(context.Context) error { return nil }); err == nil {
			t.Fatal(addr)
		}
	}
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	url := "http://" + l.Addr().String() + "/metrics"
	sentinel := errors.New("stop")
	err = serveOn(ctx, l, m, func(ctx context.Context) error {
		m.update(fast.View{At: time.Now(), Market: "equity", State: "waiting"})
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		if resp.StatusCode != 200 || !strings.Contains(string(data), `moex_asts_fast_state{market="equity",state="waiting"} 1`) {
			t.Error(resp.Status, string(data))
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
}
