package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tonymontanov/go-moex/asts/fast"
	"github.com/tonymontanov/go-moex/internal/moexmet"
)

type counter struct {
	mu    sync.Mutex
	value float64
}

func (c *counter) Inc()          { c.Add(1) }
func (c *counter) Add(d float64) { c.mu.Lock(); c.value += d; c.mu.Unlock() }
func (c *counter) read() float64 { c.mu.Lock(); defer c.mu.Unlock(); return c.value }

// Один процесс наблюдает один рынок и инструмент. В метки попадают
// только перечисления SDK. Источник PCAP не должен имитировать живой UDP.
type monitor struct {
	mu       sync.RWMutex
	counters map[string]*counter
	view     fast.View
	interval time.Duration
}

func (m *monitor) Counter(name string, labels ...string) moexmet.Counter {
	var fields []string
	for i := 0; i < len(labels); i += 2 {
		fields = append(fields, fmt.Sprintf("%s=%q", labels[i], labels[i+1]))
	}
	sort.Strings(fields)
	key := name + "{" + strings.Join(fields, ",") + "}"
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.counters == nil {
		m.counters = make(map[string]*counter)
	}
	if m.counters[key] == nil {
		m.counters[key] = &counter{}
	}
	return m.counters[key]
}

func (m *monitor) update(v fast.View) {
	m.mu.Lock()
	m.view = v
	m.mu.Unlock()
}

func flagValue(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (m *monitor) render(now time.Time) string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out strings.Builder
	keys := make([]string, 0, len(m.counters))
	for k := range m.counters {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(&out, "%s %g\n", k, m.counters[k].read())
	}
	v := m.view
	if v.At.IsZero() {
		return out.String()
	}
	gauge := func(name string, value any) {
		fmt.Fprintf(&out, "moex_asts_fast_%s{market=%q} %v\n", name, v.Market, value)
	}
	gauge("poll_timestamp_seconds", float64(v.At.UnixNano())/1e9)
	fresh := !now.Before(v.At) && now.Sub(v.At)/m.interval < 2
	gauge("poll_fresh", flagValue(fresh))
	gauge("book_available", flagValue(fresh && v.Book != nil && now.Before(v.Book.ValidUntil)))
	if !fresh {
		return out.String()
	}
	fmt.Fprintf(&out, "moex_asts_fast_state{market=%q,state=%q} 1\n", v.Market, v.State)
	gauge("pending_packets", v.Pending)
	for _, ch := range v.Channels {
		if ch.Name == "" {
			continue
		}
		for j, line := range []string{"A", "B"} {
			fmt.Fprintf(&out, "moex_asts_fast_line_up{market=%q,channel=%q,line=%q} %d\n", v.Market, ch.Name, line, flagValue([2]bool{ch.A && now.Before(ch.UntilA), ch.B && now.Before(ch.UntilB)}[j]))
		}
	}
	gauge("recovering", flagValue(v.RecoveringSince != nil))
	if v.RecoveringSince != nil {
		gauge("recovery_elapsed_seconds", now.Sub(*v.RecoveringSince).Seconds())
	}
	if b := v.Book; b != nil && now.Before(b.ValidUntil) {
		gauge("snapshot_age_seconds", max(0, now.Sub(b.SnapshotAt).Seconds()))
		gauge("unverified_reports", b.Report-b.VerifiedReport)
	}
	return out.String()
}

func (m *monitor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != "/metrics" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = io.WriteString(w, m.render(time.Now()))
}

func serveMetrics(ctx context.Context, address string, m *monitor, run func(context.Context) error) error {
	addr, err := netip.ParseAddrPort(address)
	if err != nil || !addr.Addr().IsLoopback() {
		return errors.New("метрики требуют числовой адрес loopback с портом")
	}
	l, err := net.Listen("tcp", addr.String())
	if err != nil {
		return err
	}
	return serveOn(ctx, l, m, run)
}

func serveOn(ctx context.Context, l net.Listener, m *monitor, run func(context.Context) error) error {
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	server := &http.Server{Handler: m, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second, IdleTimeout: 10 * time.Second}
	done := make(chan error, 1)
	go func() {
		err := server.Serve(l)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		done <- err
		cancel()
	}()
	err := run(child)
	_ = server.Close()
	if serveErr := <-done; serveErr != nil {
		return serveErr
	}
	return err
}
