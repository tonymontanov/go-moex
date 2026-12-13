package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
)

const symbol = "ED-6.27"

// У всех операций одного процесса общий локальный счёт и номер жизни репликации.
// Клиент выбирает этот номер в пути запроса до обращения к TWIME.
func serveVenue(ctx context.Context, dir string, lose, fillOne bool, marketSession int32) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	mode := info.Mode()
	shared := mode.Perm() == 0770 && mode&os.ModeSetgid != 0
	if !info.IsDir() || (mode.Perm() != 0700 && !shared) {
		return errors.New("run-dir must be a private directory (0700 or managed 02770)")
	}
	n, err := rand.Int(rand.Reader, big.NewInt(1<<63-2))
	if err != nil {
		return err
	}
	life := n.Int64() + 1
	listen := twimetest.ListenMarketAccountGeneration
	if fillOne {
		listen = twimetest.ListenPartialFillAccountGeneration
	}
	sim, err := listen(account, instrument, life)
	if err != nil {
		return err
	}
	defer sim.Close()
	if lose {
		sim.LoseNextCreateAck()
	}
	// Удаление чужого или оставшегося после аварии сокета требует участия владельца каталога.
	ln, err := net.Listen("unix", filepath.Join(dir, "sim.sock"))
	if err != nil {
		return err
	}
	defer ln.Close()
	socketMode := os.FileMode(0600)
	if shared {
		socketMode = 0660
	}
	if err := os.Chmod(ln.Addr().String(), socketMode); err != nil {
		return err
	}
	mux := http.NewServeMux()
	prefix := "/runs/" + strconv.FormatInt(life, 10)
	session := struct {
		Life           int64  `json:"life"`
		Account        string `json:"account"`
		Instrument     int32  `json:"instrument"`
		WorkingVersion int    `json:"working_version"`
		ReplayVersion  int    `json:"replay_version,omitempty"`
		MarketSource   string `json:"market_source,omitempty"`
		MarketSession  int32  `json:"market_session,omitempty"`
	}{WorkingVersion: 1, Life: life, Account: account, Instrument: instrument}
	if marketSession > 0 {
		session.ReplayVersion = 1
		session.MarketSource, session.MarketSession = "simba-t1", marketSession
	}
	mux.HandleFunc("GET /session", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(session)
	})
	// Модель раз в секунду публикует полный срез своего постоянного рынка.
	// Чтение по HTTP само не обновляет время публикации.
	var published atomic.Int64
	published.Store(time.Now().UnixNano())
	marketCtx, stopMarket := context.WithCancel(ctx)
	defer stopMarket()
	go func() {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-marketCtx.Done():
				return
			case at := <-tick.C:
				published.Store(at.UnixNano())
			}
		}
	}()
	mux.HandleFunc("GET "+prefix+"/market", func(w http.ResponseWriter, r *http.Request) {
		market := map[string]any{
			"source": "spectra-sim", "account": account, "life": life,
			"instrument": instrument, "session": twimetest.AccountSession,
			"published_at": time.Unix(0, published.Load()).UTC(),
			"min_price":    1.40, "max_price": 1.48, "max_long_lots": 2,
		}
		if marketSession == 0 {
			market["phase"] = "continuous"
			market["bid"], market["ask"] = 1.4373, 1.4375
			market["bid_lots"], market["ask_lots"] = 2, 2
		}
		_ = json.NewEncoder(w).Encode(market)
	})
	mux.HandleFunc("GET "+prefix+"/snapshot", func(w http.ResponseWriter, r *http.Request) { _ = sim.WriteCapture(w) })
	gateway := sim.(*twimetest.AccountGateway)
	mux.HandleFunc("GET "+prefix+"/working/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		order, ok := gateway.Working(id)
		if err != nil || !ok {
			http.Error(w, "unverified order", 409)
			return
		}
		_ = json.NewEncoder(w).Encode(order)
	})
	// Один TWIME-клиент на запрос: потерянная сессия закрывается до следующей команды.
	var mu sync.Mutex
	trade := func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		actionCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		cfg := moex.DefaultConfig()
		cfg.TWIME.Addr, cfg.TWIME.Account, cfg.TWIME.Credentials = sim.Addr(), account, "simulator"
		root, err := moex.NewClient(cfg)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		client := forts.NewClient(root)
		client.SetSecurityID(symbol, instrument)
		defer client.Close()
		var create types.CreateOrderRequest
		var cancelOrder types.CancelOrderRequest
		checked := r.URL.Path == prefix+"/submit-checked"
		submitting := checked || r.URL.Path == prefix+"/submit"
		var submission struct {
			Order         types.CreateOrderRequest `json:"order"`
			Revision      *int64                   `json:"order_log_revision"`
			ExpiresAt     time.Time                `json:"expires_at"`
			MarketSession json.RawMessage          `json:"market_session"`
			MarketVersion json.RawMessage          `json:"market_version"`
		}
		var expected twimetest.WorkingOrder
		conditional := r.URL.Path == prefix+"/cancel-owned"
		var request any = &cancelOrder
		if conditional {
			request = &expected
		}
		if checked {
			request = &submission
		} else if submitting {
			request = &create
		}
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		d.DisallowUnknownFields()
		if d.Decode(request) != nil || d.Decode(new(any)) != io.EOF {
			http.Error(w, "invalid order", 400)
			return
		}
		if conditional {
			side := types.SideBuy
			if expected.Side == "sell" {
				side = types.SideSell
			}
			// Отдельное пространство номеров для условной отмены.
			id := uint64(1)<<63 | uint64(expected.OrderID)
			if !gateway.RequireCancelPermit(id, expected) {
				http.Error(w, "order changed", 409)
				return
			}
			cancelOrder = types.CancelOrderRequest{ClientOrderID: strconv.FormatUint(id, 10), OrderID: expected.OrderID, Symbol: symbol, Side: side, Quantity: expected.Remaining}
		}
		var version string
		if checked {
			create = submission.Order
			if submission.Revision == nil || *submission.Revision < 0 || submission.ExpiresAt.IsZero() || !matchesMarketSession(submission.MarketSession, marketSession) {
				http.Error(w, "invalid admission", 400)
				return
			}
			if marketSession == 0 && submission.MarketVersion != nil ||
				marketSession > 0 && (json.Unmarshal(submission.MarketVersion, &version) != nil || version == "") {
				http.Error(w, "invalid market version", http.StatusBadRequest)
				return
			}
		}
		if submitting && (create.Symbol != symbol || create.ExpectedSecurityID != instrument || create.Account != account || create.TimeInForce != types.TimeInForceDay) || !submitting && (cancelOrder.Symbol != symbol || cancelOrder.OrderID <= 0) {
			http.Error(w, "invalid ED order binding", 400)
			return
		}
		if err := client.Connect(actionCtx); err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		if checked {
			id, err := strconv.ParseUint(create.ClientOrderID, 10, 64)
			if err != nil || id == 0 {
				http.Error(w, "invalid or reused permit", http.StatusConflict)
				return
			}
			var marketCurrent func() bool
			if marketSession > 0 {
				path := filepath.Join(dir, "simba.frames")
				parts := strings.Split(version, "|")
				marketCurrent = func() bool {
					return len(parts) >= 2 && parts[0] != "" && parts[1] == "r1" && replayCurrent(dir, parts[2:]) && frameVersion(path) == parts[0]
				}
				if !marketCurrent() {
					rejectAdmission(w, create)
					return
				}
			}
			if !sim.RequireOrderPermitWithMarket(id, *submission.Revision, submission.ExpiresAt, marketCurrent) {
				http.Error(w, "invalid or reused permit", http.StatusConflict)
				return
			}
		}
		var result *types.OrderInfo
		if submitting {
			result, err = client.Trading().CreateOrder(actionCtx, create)
		} else {
			result, err = client.Trading().CancelOrder(actionCtx, cancelOrder)
		}
		var rejection *moex.Error
		if checked && errors.As(err, &rejection) && rejection.Transport == moex.TransportTWIME && rejection.Kind == moex.ErrorKindExchange && rejection.Code == strconv.Itoa(int(twimetest.AdmissionReject)) {
			rejectAdmission(w, create)
			return
		}
		if err != nil {
			http.Error(w, "TWIME: "+err.Error(), 502)
			return
		}
		_ = json.NewEncoder(w).Encode(result)
	}
	if marketSession == 0 {
		mux.HandleFunc("POST "+prefix+"/submit", trade)
	}
	mux.HandleFunc("POST "+prefix+"/submit-checked", trade)
	mux.HandleFunc("POST "+prefix+"/cancel", trade)
	mux.HandleFunc("POST "+prefix+"/cancel-owned", trade)
	server := &http.Server{Handler: mux, ReadTimeout: 10 * time.Second, WriteTimeout: 12 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		closing, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(closing); err != nil {
			return fmt.Errorf("shutdown: %w", err)
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

// Старый клиент модели может опустить поле. При выбранном источнике SIMBA
// допуск обязан содержать номер публичной сессии, заданный владельцем процесса.
func matchesMarketSession(value json.RawMessage, expected int32) bool {
	if value == nil {
		return expected == 0
	}
	id, err := strconv.ParseInt(string(value), 10, 32)
	return err == nil && int32(id) == expected
}

func rejectAdmission(w http.ResponseWriter, create types.CreateOrderRequest) {
	_ = json.NewEncoder(w).Encode(types.OrderInfo{
		Status: types.OrdStatusRejected, RejectReasonText: "simulator_admission_changed",
		Account: account, Symbol: symbol, SecurityID: instrument, TradingSessionID: twimetest.AccountSession,
		ClientOrderID: create.ClientOrderID, ClOrdLinkID: create.ClOrdLinkID, Side: create.Side, Quantity: create.Quantity, Price: create.Price,
	})
}
