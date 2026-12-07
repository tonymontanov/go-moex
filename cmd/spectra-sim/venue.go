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
	"sync"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/forts/types"
)

const symbol = "ED-6.27"

// У всех операций одного процесса общий локальный счёт и номер жизни репликации.
// Клиент выбирает этот номер в пути запроса до обращения к TWIME.
func serveVenue(ctx context.Context, dir string, lose bool) error {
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
	sim, err := twimetest.ListenAccountGeneration(account, instrument, life)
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
	mux.HandleFunc("GET /session", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(struct {
			Life       int64  `json:"life"`
			Account    string `json:"account"`
			Instrument int32  `json:"instrument"`
		}{life, account, instrument})
	})
	mux.HandleFunc("GET "+prefix+"/snapshot", func(w http.ResponseWriter, r *http.Request) { _ = sim.WriteCapture(w) })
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
		submitting := r.URL.Path == prefix+"/submit"
		var request any = &cancelOrder
		if submitting {
			request = &create
		}
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		d.DisallowUnknownFields()
		if d.Decode(request) != nil || d.Decode(new(any)) != io.EOF {
			http.Error(w, "invalid order", 400)
			return
		}
		if submitting && (create.Symbol != symbol || create.ExpectedSecurityID != instrument || create.Account != account || create.TimeInForce != types.TimeInForceDay) || !submitting && (cancelOrder.Symbol != symbol || cancelOrder.OrderID <= 0) {
			http.Error(w, "invalid ED order binding", 400)
			return
		}
		if err := client.Connect(actionCtx); err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		var result *types.OrderInfo
		if submitting {
			result, err = client.Trading().CreateOrder(actionCtx, create)
		} else {
			result, err = client.Trading().CancelOrder(actionCtx, cancelOrder)
		}
		if err != nil {
			http.Error(w, "TWIME: "+err.Error(), 502)
			return
		}
		_ = json.NewEncoder(w).Encode(result)
	}
	mux.HandleFunc("POST "+prefix+"/submit", trade)
	mux.HandleFunc("POST "+prefix+"/cancel", trade)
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
