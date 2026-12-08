package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/forts/types"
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
	start := func(marketSession int32) (int64, func()) {
		t.Helper()
		ctx, stop := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- serveVenue(ctx, dir, false, marketSession) }()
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
			var s struct {
				Life          int64
				MarketSource  *string `json:"market_source"`
				MarketSession *int32  `json:"market_session"`
			}
			err = json.NewDecoder(r.Body).Decode(&s)
			r.Body.Close()
			if err != nil || r.StatusCode != 200 || s.Life <= 0 {
				t.Fatal(s, err)
			}
			if marketSession > 0 {
				if s.MarketSource == nil || *s.MarketSource != "simba-t1" || s.MarketSession == nil || *s.MarketSession != marketSession {
					t.Fatal(s)
				}
			} else if s.MarketSource != nil || s.MarketSession != nil {
				t.Fatal(s)
			}
			return s.Life, finish
		}
		t.Fatal("simulator startup timeout")
		return 0, nil
	}
	order := types.CreateOrderRequest{ClientOrderID: "65537", ClOrdLinkID: 65537, ExpectedSecurityID: instrument, Account: account, Symbol: symbol, Side: types.SideBuy, Price: decimal.New(14372, -4), Quantity: 2, TimeInForce: types.TimeInForceDay}
	send := func(life int64, action string, order any, want int) types.OrderInfo {
		t.Helper()
		b, err := json.Marshal(order)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Post(fmt.Sprintf("http://venue/runs/%d/%s", life, action), "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s: got %d, want %d", action, resp.StatusCode, want)
		}
		var result types.OrderInfo
		if want == http.StatusOK {
			if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
				t.Fatal(err)
			}
		}
		return result
	}
	checked := map[string]any{"order": order, "order_log_revision": 0, "expires_at": time.Now().Add(time.Minute)}
	life, stop := start(0)
	checked["market_session"] = 11759
	send(life, "submit-checked", checked, http.StatusBadRequest)
	checked["market_session"] = 0
	checked["market_version"] = "1:2:3"
	send(life, "submit-checked", checked, http.StatusBadRequest)
	delete(checked, "market_version")
	send(life, "submit-checked", checked, http.StatusOK)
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
	fresh, _ := start(11759)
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
	market, err = client.Get(fmt.Sprintf("http://venue/runs/%d/market", fresh))
	if err != nil {
		t.Fatal(err)
	}
	var bounds map[string]any
	err = json.NewDecoder(market.Body).Decode(&bounds)
	market.Body.Close()
	if err != nil || bounds["max_long_lots"] != float64(2) || bounds["bid"] != nil || bounds["ask"] != nil || bounds["phase"] != nil {
		t.Fatalf("SIMBA session market = %v, %v", bounds, err)
	}
	send(fresh, "submit", order, http.StatusNotFound)
	for _, badSession := range []any{0, nil, -1, 11758, "11759"} {
		checked["market_session"] = badSession
		send(fresh, "submit-checked", checked, http.StatusBadRequest)
	}
	delete(checked, "market_session")
	send(fresh, "submit-checked", checked, http.StatusBadRequest)
	r, err := client.Get(fmt.Sprintf("http://venue/runs/%d/snapshot", fresh))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	s, err := plaza.Replay(r.Body, account)
	if err != nil || !s.Complete() || s.Cursors[plaza.Trades].Life != fresh || len(s.OrderLog) != 0 {
		t.Fatal(s, err)
	}
	checked["market_session"] = 11759
	send(fresh, "submit-checked", checked, http.StatusBadRequest)
	for _, invalid := range []any{"", nil, 1} {
		checked["market_version"] = invalid
		send(fresh, "submit-checked", checked, http.StatusBadRequest)
	}
	checkRejected := func(version string) {
		t.Helper()
		checked["market_version"] = version
		got := send(fresh, "submit-checked", checked, http.StatusOK)
		if got.Status != types.OrdStatusRejected || got.RejectReasonText != "simulator_admission_changed" ||
			got.OrderID != 0 || got.SecurityID != instrument || got.ClientOrderID != order.ClientOrderID || got.ClOrdLinkID != order.ClOrdLinkID ||
			got.Account != account || got.Symbol != symbol || got.Side != order.Side || got.Quantity != order.Quantity || !got.Price.Equal(order.Price) {
			t.Fatalf("unexpected market version rejection: %+v", got)
		}
	}
	frames := filepath.Join(dir, "simba.frames")
	checkRejected("1:2:3")
	next := filepath.Join(dir, "next.frames")
	if err := os.WriteFile(next, []byte("first"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(next, frames); err != nil {
		t.Fatal(err)
	}
	version := frameVersion(next)
	checkRejected(version)
	if err := os.Rename(next, frames); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(next, []byte("other"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, frames); err != nil {
		t.Fatal(err)
	}
	checkRejected(version)
	checked["market_version"] = frameVersion(frames)
	send(fresh, "submit-checked", checked, http.StatusOK)
	r, err = client.Get(fmt.Sprintf("http://venue/runs/%d/snapshot", fresh))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	s, err = plaza.Replay(r.Body, account)
	if err != nil || len(s.Orders) != 1 || len(s.OrderLog) != 1 || s.Orders[0].ExtID != 65537 {
		t.Fatal(s, err)
	}
}
