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
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
)

func newVenueClient(t *testing.T) (string, *http.Client) {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, os.ModeSetgid|0770); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(dir, "sim.sock")
	d := net.Dialer{Timeout: time.Second}
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return d.DialContext(ctx, "unix", socket) }}
	t.Cleanup(tr.CloseIdleConnections)
	client := http.Client{Transport: tr, Timeout: 8 * time.Second}
	return dir, &client
}

func startVenue(t *testing.T, dir string, client *http.Client, lose, fill bool, marketSession int32) (int64, func()) {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serveVenue(ctx, dir, lose, fill, marketSession) }()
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

func sendOrder(t *testing.T, client *http.Client, life int64, action string, order any, want int) types.OrderInfo {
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

func TestLocalRunBindsSnapshotAndOrdersToGeneration(t *testing.T) {
	dir, client := newVenueClient(t)
	socket := filepath.Join(dir, "sim.sock")
	order := types.CreateOrderRequest{ClientOrderID: "65537", ClOrdLinkID: 65537, ExpectedSecurityID: instrument, Account: account, Symbol: symbol, Side: types.SideBuy, Price: decimal.New(14372, -4), Quantity: 2, TimeInForce: types.TimeInForceDay}
	checked := map[string]any{"order": order, "order_log_revision": 0, "expires_at": time.Now().Add(time.Minute)}
	life, stop := startVenue(t, dir, client, false, false, 0)
	checked["market_session"] = 11759
	sendOrder(t, client, life, "submit-checked", checked, http.StatusBadRequest)
	checked["market_session"] = 0
	checked["market_version"] = "1:2:3"
	sendOrder(t, client, life, "submit-checked", checked, http.StatusBadRequest)
	delete(checked, "market_version")
	sendOrder(t, client, life, "submit-checked", checked, http.StatusOK)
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
	fresh, _ := startVenue(t, dir, client, false, false, 11759)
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
	sendOrder(t, client, fresh, "submit", order, http.StatusNotFound)
	for _, badSession := range []any{0, nil, -1, 11758, "11759"} {
		checked["market_session"] = badSession
		sendOrder(t, client, fresh, "submit-checked", checked, http.StatusBadRequest)
	}
	delete(checked, "market_session")
	sendOrder(t, client, fresh, "submit-checked", checked, http.StatusBadRequest)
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
	sendOrder(t, client, fresh, "submit-checked", checked, http.StatusBadRequest)
	for _, invalid := range []any{"", nil, 1} {
		checked["market_version"] = invalid
		sendOrder(t, client, fresh, "submit-checked", checked, http.StatusBadRequest)
	}
	checkRejected := func(version string) {
		t.Helper()
		checked["market_version"] = version
		got := sendOrder(t, client, fresh, "submit-checked", checked, http.StatusOK)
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
	version := frameVersion(next) + "|r1"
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
	checkRejected(frameVersion(frames))
	checkRejected(frameVersion(frames) + "|r1|12:missing")
	checked["market_version"] = frameVersion(frames) + "|r1"
	sendOrder(t, client, fresh, "submit-checked", checked, http.StatusOK)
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

func TestLocalPartialFillAfterLostAck(t *testing.T) {
	for _, side := range []types.Side{types.SideBuy, types.SideSell} {
		t.Run(string(side), func(t *testing.T) {
			dir, client := newVenueClient(t)
			life, _ := startVenue(t, dir, client, true, true, 0)
			replay := func() plaza.Snapshot {
				t.Helper()
				r, err := client.Get(fmt.Sprintf("http://venue/runs/%d/snapshot", life))
				if err != nil {
					t.Fatal(err)
				}
				defer r.Body.Close()
				s, err := plaza.Replay(r.Body, account)
				if err != nil || !s.Complete() {
					t.Fatal(s, err)
				}
				return s
			}
			order := types.CreateOrderRequest{ClientOrderID: "65537", ClOrdLinkID: 65537, ExpectedSecurityID: instrument, Account: account, Symbol: symbol, Side: side, Price: decimal.New(14372, -4), Quantity: 2, TimeInForce: types.TimeInForceDay}
			s := replay()
			if len(s.OrderLog) != 0 || len(s.Deals) != 0 || len(s.Positions) != 1 || s.Positions[0].Quantity != 0 || s.Positions[0].Rev != 1 {
				t.Fatal(s)
			}
			checked := map[string]any{"order": order, "order_log_revision": 0, "expires_at": time.Now().Add(time.Minute)}
			sendOrder(t, client, life, "submit-checked", checked, http.StatusBadGateway)
			sendOrder(t, client, life, "submit-checked", checked, http.StatusConflict)
			s = replay()
			if len(s.Orders) != 1 || len(s.OrderLog) != 2 || len(s.Deals) != 1 || len(s.Positions) != 1 {
				t.Fatalf("unexpected evidence after lost ACK: %+v", s)
			}
			active := s.Orders[0]
			add, fill, deal, pos := s.OrderLog[0], s.OrderLog[1], s.Deals[0], s.Positions[0]
			if active != fill || active.Order <= 0 || fill.Order != add.Order || fill.Action != 2 || fill.Remaining != 1 || fill.ExtID != order.ClOrdLinkID || add.Action != 1 || add.Remaining != 2 || add.Rev != 1 || fill.Rev != 2 {
				t.Fatal(add, fill, active)
			}
			var buy, sell int64
			position := int64(1)
			if side == types.SideBuy {
				buy = fill.Order
			} else {
				sell, position = fill.Order, -1
			}
			if deal.BuyOrder != buy || deal.SellOrder != sell || deal.Deal != 1 || deal.Price != order.Price.String() || deal.Session != fill.Session || deal.Instrument != instrument || deal.Quantity != 1 || pos.Quantity != position || pos.Instrument != instrument {
				t.Fatal(deal, pos)
			}
			if s.Cursors[plaza.Trades].Revisions["orders_log"] != 2 || s.Cursors[plaza.Trades].Revisions["user_deal"] != 1 || s.Cursors[plaza.Positions].Revisions["position"] != 2 {
				t.Fatal(s.Cursors)
			}
			cancel := types.CancelOrderRequest{ClientOrderID: "65538", OrderID: active.Order, Symbol: symbol, Side: side, Quantity: 1}
			ack := sendOrder(t, client, life, "cancel", cancel, http.StatusOK)
			if ack.OrderID != active.Order || ack.Status != types.OrdStatusCanceled || ack.Quantity != 1 {
				t.Fatal(ack)
			}
			s = replay()
			if len(s.Orders) != 0 || len(s.OrderLog) != 3 || s.OrderLog[2].Action != 0 || s.OrderLog[2].Order != active.Order || s.OrderLog[2].Remaining != 0 || len(s.Deals) != 1 || s.Deals[0] != deal || len(s.Positions) != 1 || s.Positions[0] != pos {
				t.Fatal(s)
			}
			order.ClientOrderID = "65539"
			order.ClOrdLinkID = 65539
			sendOrder(t, client, life, "submit", order, http.StatusOK)
			s = replay()
			if len(s.Orders) != 1 || s.Orders[0].Remaining != 2 || len(s.OrderLog) != 4 || len(s.Deals) != 1 || s.Deals[0] != deal || len(s.Positions) != 1 || s.Positions[0] != pos {
				t.Fatal(s)
			}
		})
	}
}

func TestWorkingOrderConditionalCancel(t *testing.T) {
	dir, c := newVenueClient(t)
	life, _ := startVenue(t, dir, c, false, true, 0)
	req := types.CreateOrderRequest{ClientOrderID: "65537", ClOrdLinkID: 65537, ExpectedSecurityID: instrument, Account: account, Symbol: symbol, Side: types.SideBuy, Price: decimal.New(14372, -4), Quantity: 2, TimeInForce: types.TimeInForceDay}
	first := sendOrder(t, c, life, "submit", req, 200)
	req.ClientOrderID = "131073"
	req.ClOrdLinkID = 131073
	second := sendOrder(t, c, life, "submit", req, 200)
	lookup := func(id int64, want int) twimetest.WorkingOrder {
		resp, err := c.Get(fmt.Sprintf("http://venue/runs/%d/working/%d", life, id))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var w twimetest.WorkingOrder
		if resp.StatusCode != want || want == 200 && json.NewDecoder(resp.Body).Decode(&w) != nil {
			t.Fatal(resp.Status)
		}
		return w
	}
	order := lookup(first.OrderID, 200)
	if order.Quantity != 2 || order.Remaining != 1 || order.ClientID != "65537" || order.Life != life {
		t.Fatal(order)
	}
	stale := order
	stale.Remaining++
	sendOrder(t, c, life, "cancel-owned", stale, 409)
	stale = order
	stale.OrderID = second.OrderID
	sendOrder(t, c, life, "cancel-owned", stale, 409)
	sendOrder(t, c, life, "cancel-owned", order, 200)
	sendOrder(t, c, life, "cancel-owned", order, 409)
	lookup(first.OrderID, 409)
	lookup(second.OrderID, 200)
	req.ClientOrderID = "131074"
	sendOrder(t, c, life, "submit", req, 200)
	lookup(second.OrderID, 409)
}

func handoverVenue(t *testing.T) (*http.Client, *http.Client, *http.Client, int64, func(*http.Client, bool) int64) {
	t.Helper()
	dir, a := newVenueClient(t)
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runVenue(ctx, dir, false, false, 0, true, false) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	dial := func(name string) *http.Client {
		tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(dir, name))
		}}
		t.Cleanup(tr.CloseIdleConnections)
		return &http.Client{Transport: tr, Timeout: 3 * time.Second}
	}
	b, admin := dial("standby.sock"), dial("admin.sock")
	session := func(c *http.Client, readonly bool) int64 {
		for i := 0; i < 100; i++ {
			r, err := c.Get("http://venue/session")
			if err != nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			defer r.Body.Close()
			var v struct {
				Life     int64
				ReadOnly bool `json:"read_only"`
			}
			if err := json.NewDecoder(r.Body).Decode(&v); err != nil || v.Life <= 0 || v.ReadOnly != readonly {
				t.Fatalf("%+v %v", v, err)
			}
			return v.Life
		}
		t.Fatal("no session")
		return 0
	}
	life := session(a, false)
	if session(b, true) != life {
		t.Fatal("different life")
	}
	return a, b, admin, life, session
}

func TestAdminFillBeforeCancel(t *testing.T) {
	t.Run("full", func(t *testing.T) { adminFillBeforeCancel(t, "fill", 2) })
	t.Run("partial", func(t *testing.T) { adminFillBeforeCancel(t, "fill-one", 1) })
}

func adminFillBeforeCancel(t *testing.T, action string, quantity int64) {
	a, b, admin, life, _ := handoverVenue(t)
	req := types.CreateOrderRequest{ClientOrderID: "65537", ClOrdLinkID: 65537, ExpectedSecurityID: instrument, Account: account, Symbol: symbol, Side: types.SideBuy, Price: decimal.New(14372, -4), Quantity: 2, TimeInForce: types.TimeInForceDay}
	got := sendOrder(t, a, life, "submit", req, 200)
	r, err := a.Get(fmt.Sprintf("http://venue/runs/%d/working/%d", life, got.OrderID))
	if err != nil {
		t.Fatal(err)
	}
	var expected twimetest.WorkingOrder
	err = json.NewDecoder(r.Body).Decode(&expected)
	r.Body.Close()
	if err != nil || expected.Remaining != 2 {
		t.Fatal(err, expected)
	}
	for _, c := range []*http.Client{a, b} {
		sendOrder(t, c, life, action, expected, 404)
	}
	sendOrder(t, admin, life+1, action, expected, 404)
	sendOrder(t, admin, life, action, map[string]string{"extra": "invalid"}, 400)
	stale := expected
	stale.Remaining--
	sendOrder(t, admin, life, action, stale, 409)
	sendOrder(t, admin, life, action, expected, 204)
	sendOrder(t, admin, life, action, expected, 409)
	sendOrder(t, a, life, "cancel-owned", expected, 409)
	rows := 2
	if quantity == 1 {
		rows++
		expected.Remaining = 1
		sendOrder(t, admin, life, "fill", expected, 409)
		sendOrder(t, a, life, "cancel-owned", expected, 200)
		sendOrder(t, a, life, "cancel-owned", expected, 409)
	}
	r, err = a.Get(fmt.Sprintf("http://venue/runs/%d/snapshot", life))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	v, err := plaza.Replay(r.Body, account)
	if err != nil || !v.Complete() || len(v.Orders) != 0 || len(v.OrderLog) != rows || len(v.Deals) != 1 || len(v.Positions) != 1 {
		t.Fatal(err, v)
	}
	fill, deal := v.OrderLog[1], v.Deals[0]
	if fill.Action != 2 || fill.Order != got.OrderID || fill.Remaining != 2-quantity || deal.BuyOrder != got.OrderID || deal.Quantity != quantity || v.Positions[0].Quantity != quantity {
		t.Fatal(v)
	}
	if rows == 3 {
		cancel := v.OrderLog[2]
		if cancel.Action != 0 || cancel.Remaining != 0 || cancel.Order != got.OrderID {
			t.Fatal(cancel)
		}
	}
}

func TestOneWayHandover(t *testing.T) {
	a, b, admin, life, session := handoverVenue(t)
	deny := func(c *http.Client) {
		for _, op := range []string{"submit", "submit-checked", "cancel", "cancel-owned"} {
			sendOrder(t, c, life, op, nil, 403)
		}
		sendOrder(t, c, life, "handover", nil, 404)
	}
	deny(b)
	sendOrder(t, admin, life+1, "handover", nil, 404)
	order := types.CreateOrderRequest{ClientOrderID: "65537", ClOrdLinkID: 65537, ExpectedSecurityID: instrument, Account: account, Symbol: symbol, Side: types.SideBuy, Price: decimal.New(14372, -4), Quantity: 2, TimeInForce: types.TimeInForceDay}
	got := sendOrder(t, a, life, "submit", order, 200)
	sendOrder(t, admin, life, "handover", nil, 204)
	sendOrder(t, admin, life, "handover", nil, 409)
	deny(a)
	if session(a, true) != life || session(b, false) != life {
		t.Fatal("life changed")
	}
	cancel := types.CancelOrderRequest{ClientOrderID: "65538", OrderID: got.OrderID, Symbol: symbol, Side: types.SideBuy, Quantity: 2}
	sendOrder(t, a, life, "cancel", cancel, 403)
	sendOrder(t, b, life, "cancel", cancel, 200)
}

type boundTransport struct {
	http.RoundTripper
	id string
}

func (b boundTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	r.Header.Set("X-Simulator-Core-ID", b.id)
	return b.RoundTripper.RoundTrip(r)
}

func TestIndependentSenderBinding(t *testing.T) {
	dir, a := newVenueClient(t)
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- runVenue(ctx, dir, true, true, 0, true, true) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	var life int64
	session := func(c *http.Client, id string, want, owner int) {
		for range 100 {
			req, _ := http.NewRequestWithContext(ctx, "GET", "http://venue/session", nil)
			req.Header.Set("X-Simulator-Core-ID", id)
			r, err := c.Do(req)
			if err != nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			defer r.Body.Close()
			if r.StatusCode != want {
				t.Fatalf("status=%d want %d", r.StatusCode, want)
			}
			var v struct {
				Owner int
				Life  int64
			}
			if want == 200 && (json.NewDecoder(r.Body).Decode(&v) != nil || v.Owner != owner) {
				t.Fatalf("owner=%d", v.Owner)
			}
			if want == 200 {
				life = v.Life
			}
			return
		}
		t.Fatal("no session")
	}
	b := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(dir, "standby.sock"))
	}}}
	defer b.CloseIdleConnections()
	session(a, "", 403, 0)
	session(a, "core-a", 200, 1)
	session(a, "core-b", 403, 0)
	session(b, "core-a", 403, 0)
	admin := &http.Client{Timeout: 8 * time.Second, Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(dir, "admin.sock"))
	}}}
	defer admin.CloseIdleConnections()
	sendOrder(t, admin, life, "handover", nil, 409)
	session(b, "core-b", 200, 3)
	a.Transport = boundTransport{a.Transport, "core-a"}
	b.Transport = boundTransport{b.Transport, "core-b"}
	order := types.CreateOrderRequest{ClientOrderID: "65537", ClOrdLinkID: 65537, ExpectedSecurityID: instrument, Account: account, Symbol: symbol, Side: types.SideBuy, Price: decimal.New(14372, -4), Quantity: 2, TimeInForce: types.TimeInForceDay}
	checked := map[string]any{"order": order, "order_log_revision": 0, "expires_at": time.Now().Add(time.Minute)}
	// Шлюз принял заявку и исполнил одну штуку, подтверждение потеряно.
	sendOrder(t, a, life, "submit-checked", checked, 502)
	sendOrder(t, admin, life, "handover", nil, 409)
	cancel := types.CancelOrderRequest{OrderID: 1, Symbol: symbol, Side: types.SideBuy, Quantity: 1}
	sendOrder(t, b, life, "cancel", cancel, 403)
	sendOrder(t, a, life, "cancel", cancel, 200)
	sendOrder(t, admin, life, "handover", nil, 204)
	sendOrder(t, a, life, "submit-checked", checked, 403)
	sendOrder(t, admin, life, "handover", nil, 409)
}
