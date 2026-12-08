package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/plaza"
)

func TestLocalRunBindsSnapshotAndOrdersToGeneration(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, os.ModeSetgid|0770); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(dir, "sim.sock")
	d := net.Dialer{Timeout: time.Second}
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return d.DialContext(ctx, "unix", socket) }}
	t.Cleanup(tr.CloseIdleConnections)
	client := http.Client{Transport: tr, Timeout: time.Second}
	start := func() (int64, func()) {
		t.Helper()
		ctx, stop := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- serveVenue(ctx, dir, false) }()
		cleanup := func() {
			stop()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
		once := false
		finish := func() {
			if !once {
				once = true
				cleanup()
			}
		}
		t.Cleanup(finish)
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			r, err := client.Get("http://venue/session")
			if err != nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			var s struct{ Life int64 }
			err = json.NewDecoder(r.Body).Decode(&s)
			r.Body.Close()
			if err != nil || r.StatusCode != 200 || s.Life <= 0 {
				t.Fatal(s, err)
			}
			return s.Life, finish
		}
		t.Fatal("simulator startup timeout")
		return 0, nil
	}
	life, stop := start()
	info, err := os.Stat(socket)
	if err != nil || info.Mode().Perm() != 0660 {
		t.Fatal(info, err)
	}
	market, err := client.Get(fmt.Sprintf("http://venue/runs/%d/market", life))
	if err != nil {
		t.Fatal(err)
	}
	var quote struct {
		Source      string
		Session     int32
		Life        int64
		Bid         float64
		Ask         float64
		PublishedAt time.Time `json:"published_at"`
	}
	if err = json.NewDecoder(market.Body).Decode(&quote); err != nil {
		t.Fatal(err)
	}
	market.Body.Close()
	if quote.Life != life || quote.Source != "spectra-sim" || quote.Bid >= quote.Ask || quote.Session <= 0 || quote.PublishedAt.IsZero() {
		t.Fatal(quote)
	}
	stop()
	fresh, _ := start()
	if fresh == life {
		t.Fatal("reused simulator life")
	}
	for _, action := range []string{"submit", "submit-checked", "cancel"} {
		resp, err := client.Post(fmt.Sprintf("http://venue/runs/%d/%s", life, action), "application/json", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatal(action, resp.Status)
		}
	}
	r, err := client.Get(fmt.Sprintf("http://venue/runs/%d/snapshot", fresh))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	s, err := plaza.Replay(r.Body, account)
	if err != nil || !s.Complete() || s.Cursors[plaza.Trades].Life != fresh || len(s.OrderLog) != 0 {
		t.Fatal(s, err)
	}
}
