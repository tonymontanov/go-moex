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
	return runVenue(ctx, dir, lose, fillOne, marketSession, false, false)
}

func runVenue(ctx context.Context, dir string, lose, fillOne bool, marketSession int32, handover, independent bool) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	mode := info.Mode()
	shared := mode.Perm() == 0770 && mode&os.ModeSetgid != 0
	if handover && shared {
		return errors.New("handover requires a private simulator directory (0700)")
	}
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
	// Право задаёт сокет, к которому подключён процесс. Входы ядер
	// пробрасываются отдельно. Каталог шлюза доступен только оператору.
	listeners := []net.Listener{ln}
	if handover {
		for _, name := range []string{"standby.sock", "admin.sock"} {
			socket, err := net.Listen("unix", filepath.Join(dir, name))
			if err != nil {
				return err
			}
			defer socket.Close()
			if err := os.Chmod(socket.Addr().String(), 0600); err != nil {
				return err
			}
			listeners = append(listeners, socket)
		}
	}
	var mu sync.Mutex
	active := ln.Addr().String()
	sender := func(r *http.Request) bool {
		return r.Context().Value(http.LocalAddrContextKey).(net.Addr).String() == active
	}
	mux := http.NewServeMux()
	prefix := "/runs/" + strconv.FormatInt(life, 10)
	// Вход определяет пространство номеров. ID закрепляется при первом
	// обращении и защищает от случайного подключения второго ядра к тому же
	// входу. Граница доступа — права Unix-сокета, не заголовок клиента.
	owner := func(r *http.Request) int32 {
		if independent && r.Context().Value(http.LocalAddrContextKey).(net.Addr).String() == listeners[1].Addr().String() {
			return 3
		}
		return 1 // диапазон 2 зарезервирован для посторонней заявки стенда.
	}
	bindings := map[int32]string{}
	session := struct {
		Owner          int32  `json:"owner,omitempty"`
		ReadOnly       bool   `json:"read_only,omitempty"`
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
		view := session
		mu.Lock()
		id := r.Header.Get("X-Simulator-Core-ID")
		n := owner(r)
		if (independent && id == "") || (id != "" && (len(id) > 128 || bindings[n] != "" && bindings[n] != id || independent && bindings[4-n] == id)) {
			mu.Unlock()
			http.Error(w, "simulator core mismatch", 403)
			return
		}
		if id != "" {
			bindings[n] = id
		}
		if independent {
			view.Owner = n
		}
		view.ReadOnly = !sender(r)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(view)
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
	trade := func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if !sender(r) || independent && (bindings[owner(r)] == "" || bindings[owner(r)] != r.Header.Get("X-Simulator-Core-ID")) {
			http.Error(w, "observer only", http.StatusForbidden)
			return
		}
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
		if independent {
			// Обычная отмена приходит с номером заявки из приватной ленты.
			// Привязываем её к проверенной записи шлюза до выдачи разрешения.
			if !submitting && !conditional {
				current, ok := gateway.Working(cancelOrder.OrderID)
				side := types.SideBuy
				if current.Side == "sell" {
					side = types.SideSell
				}
				if !ok || cancelOrder.Symbol != symbol || cancelOrder.Side != side || cancelOrder.Quantity != current.Remaining {
					http.Error(w, "unverified simulator remainder", 409)
					return
				}
				expected, conditional = current, true
			}
			n := owner(r)
			valid := func(link int32) bool { return link>>16 == n && link&0xffff != 0 }
			if !(conditional && valid(expected.Link) || checked && valid(submission.Order.ClOrdLinkID) && submission.Order.ClientOrderID == strconv.FormatInt(int64(submission.Order.ClOrdLinkID), 10)) {
				http.Error(w, "unverified simulator owner", 403)
				return
			}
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
	var handler http.Handler = mux
	if handover {
		admin := http.NewServeMux()
		// Только через закрытый сокет стенда. Ядру доступен лишь клиентский вход.
		fill := func(apply func(twimetest.WorkingOrder) bool) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				var expected twimetest.WorkingOrder
				d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
				d.DisallowUnknownFields()
				if d.Decode(&expected) != nil || d.Decode(new(any)) != io.EOF {
					http.Error(w, "invalid order", http.StatusBadRequest)
					return
				}
				mu.Lock()
				defer mu.Unlock()
				if !apply(expected) {
					http.Error(w, "cannot fill order", http.StatusConflict)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			}
		}
		admin.HandleFunc("POST "+prefix+"/fill", fill(gateway.FillRemaining))
		admin.HandleFunc("POST "+prefix+"/fill-one", fill(gateway.FillOne))
		admin.HandleFunc("POST "+prefix+"/handover", func(w http.ResponseWriter, r *http.Request) {
			// Смена после завершения принятой команды, даже при потере ответа.
			mu.Lock()
			defer mu.Unlock()
			if active != ln.Addr().String() {
				http.Error(w, "already transferred", 409)
				return
			}
			if independent {
				if bindings[1] == "" || bindings[3] == "" {
					http.Error(w, "both independent senders must be bound", http.StatusConflict)
					return
				}
				if !gateway.RetireSender(1) {
					http.Error(w, "sender has working orders", http.StatusConflict)
					return
				}
			}
			active = listeners[1].Addr().String()
			w.WriteHeader(http.StatusNoContent)
		})
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Context().Value(http.LocalAddrContextKey).(net.Addr).String() == listeners[2].Addr().String() {
				admin.ServeHTTP(w, r)
				return
			}
			mux.ServeHTTP(w, r)
		})
	}
	server := &http.Server{Handler: handler, ReadTimeout: 10 * time.Second, WriteTimeout: 12 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	defer server.Close()
	done := make(chan error, len(listeners))
	for _, socket := range listeners {
		go func(l net.Listener) { done <- server.Serve(l) }(socket)
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		closing, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(closing); err != nil {
			return fmt.Errorf("shutdown: %w", err)
		}
		for range listeners {
			if err := <-done; !errors.Is(err, http.ErrServerClosed) {
				return err
			}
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
