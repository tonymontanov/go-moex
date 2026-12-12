// Command trading demonstrates the FORTS order-entry flow: Connect,
// CreateOrder, watch its acknowledgement via WatchOpenOrders, then
// CancelOrder. The same code runs over TWIME (when MOEX_TWIME_ADDR is
// set) or FIX Gate (otherwise) — the TradingClient API does not change.
//
// Requires exchange/broker-issued credentials — will not run against a
// public endpoint. Environment:
//
//	MOEX_FORTS_SYMBOL        (default: "Si-12.26")
//
//	TWIME (preferred when set):
//	MOEX_TWIME_ADDR          host:port of the transactional gateway
//	MOEX_TWIME_LOGIN         TWIME login (Establish.Credentials)
//	MOEX_TWIME_ACCOUNT       7-symbol client account
//	MOEX_TWIME_SECURITY_ID   numeric SecurityID of MOEX_FORTS_SYMBOL (TWIME
//	                         addresses instruments by id; without the SIMBA
//	                         Instruments feed the id must be seeded by hand)
//
//	FIX Gate (fallback):
//	MOEX_FIX_HOST            (default: moex.DefaultFIXHostDSP)
//	MOEX_FIX_SENDER_COMP_ID  (required)
//	MOEX_FIX_ACCOUNT         (required — FORTS trading account code)
//
// Для заявки задайте MOEX_FORTS_PRICE (лимит покупки), MOEX_FORTS_PRICE_STEP,
// MOEX_FORTS_LOW_LIMIT и MOEX_FORTS_HIGH_LIMIT. Возьмите шаг и действующие
// границы для того же контракта и полигона. Формат — десятичная запись с
// точкой (до 5 знаков). Для пробы постановки и отмены выберите цену ниже
// лучшей продажи. До подтверждения отмены заявка может исполниться.
//
// Запуск с настроенным окружением: go run ./examples/trading
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"regexp"
	"strconv"
	"time"

	"github.com/shopspring/decimal"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts"
	"github.com/tonymontanov/go-moex/forts/types"
)

// По схеме TWIME Decimal5 содержит до 16 цифр мантиссы и 5 знаков после точки.
var decimal5Input = regexp.MustCompile(`^[+-]?[0-9]{1,11}(\.[0-9]{1,5})?$`)

func readPrice(name string) (decimal.Decimal, error) {
	raw := os.Getenv(name)
	if !decimal5Input.MatchString(raw) {
		return decimal.Zero, fmt.Errorf("%s: требуется число в формате Decimal5", name)
	}
	return decimal.NewFromString(raw)
}

func configuredPrice() (decimal.Decimal, error) {
	price, err := readPrice("MOEX_FORTS_PRICE")
	if err != nil {
		return decimal.Zero, err
	}
	step, err := readPrice("MOEX_FORTS_PRICE_STEP")
	if err != nil {
		return decimal.Zero, err
	}
	low, err := readPrice("MOEX_FORTS_LOW_LIMIT")
	if err != nil {
		return decimal.Zero, err
	}
	high, err := readPrice("MOEX_FORTS_HIGH_LIMIT")
	if err != nil {
		return decimal.Zero, err
	}
	switch {
	case step.Sign() <= 0:
		return decimal.Zero, fmt.Errorf("шаг цены должен быть положительным")
	case low.GreaterThan(high):
		return decimal.Zero, fmt.Errorf("нижняя граница %s выше верхней %s", low, high)
	case price.IsZero() || price.LessThan(low) || price.GreaterThan(high):
		return decimal.Zero, fmt.Errorf("нужна ненулевая цена в коридоре [%s, %s], задана %s", low, high, price)
	case !price.Mod(step).IsZero():
		return decimal.Zero, fmt.Errorf("цена %s не кратна шагу %s", price, step)
	}
	return price, nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	price, err := configuredPrice()
	if err != nil {
		return err
	}
	var symbol string = envOr("MOEX_FORTS_SYMBOL", "Si-12.26")
	var cfg moex.Config = moex.DefaultConfig()
	var account string
	var securityID int64

	if addr := os.Getenv("MOEX_TWIME_ADDR"); addr != "" {
		account = os.Getenv("MOEX_TWIME_ACCOUNT")
		var err error
		securityID, err = strconv.ParseInt(os.Getenv("MOEX_TWIME_SECURITY_ID"), 10, 32)
		if os.Getenv("MOEX_TWIME_LOGIN") == "" || account == "" || err != nil || securityID <= 0 {
			return fmt.Errorf("MOEX_TWIME_LOGIN, MOEX_TWIME_ACCOUNT and MOEX_TWIME_SECURITY_ID are required with MOEX_TWIME_ADDR")
		}
		cfg.TWIME.Addr = addr
		cfg.TWIME.Credentials = os.Getenv("MOEX_TWIME_LOGIN")
		cfg.TWIME.Account = account
	} else {
		var senderCompID string = os.Getenv("MOEX_FIX_SENDER_COMP_ID")
		account = os.Getenv("MOEX_FIX_ACCOUNT")
		if senderCompID == "" || account == "" {
			return fmt.Errorf("set MOEX_TWIME_* or MOEX_FIX_SENDER_COMP_ID and MOEX_FIX_ACCOUNT (see file header)")
		}
		cfg.FIX.SenderCompID = senderCompID
		if host := os.Getenv("MOEX_FIX_HOST"); host != "" {
			cfg.FIX.Host = host
		}
	}

	client, err := moex.NewClient(cfg)
	if err != nil {
		return fmt.Errorf("moex.NewClient: %w", err)
	}
	defer client.Close()

	var fortsClient *forts.Client = client.Forts().(*forts.Client)
	if securityID != 0 {
		fortsClient.SetSecurityID(symbol, int32(securityID))
	}

	var ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err = fortsClient.Connect(ctx); err != nil {
		return fmt.Errorf("Connect: %w", err)
	}
	log.Printf("connected over %s", fortsClient.OrderEntryTransport())

	var watchCtx, watchCancel = context.WithCancel(context.Background())
	defer watchCancel()
	var updates = fortsClient.Trading().WatchOpenOrders(watchCtx)
	go func() {
		for order := range updates {
			log.Printf("order update: id=%d status=%s leaves=%d cum=%d", order.OrderID, order.Status, order.LeavesQty, order.CumQty)
		}
	}()

	createReq := types.CreateOrderRequest{
		Symbol:      symbol,
		Side:        types.SideBuy,
		Quantity:    1,
		Price:       price,
		Account:     account,
		TimeInForce: types.TimeInForceDay,
	}
	start := time.Now()
	info, err := fortsClient.Trading().CreateOrder(ctx, createReq)
	createRTT := time.Since(start)
	if err != nil {
		return fmt.Errorf("CreateOrder (%s): %w", createRTT, err)
	}
	log.Printf("CreateOrder id=%d status=%s rtt=%s", info.OrderID, info.Status, createRTT)
	if info.Status == types.OrdStatusFilled {
		return fmt.Errorf("заявка %d полностью исполнена до отмены", info.OrderID)
	}
	cancelReq := types.CancelOrderRequest{
		OrderID:  info.OrderID,
		Symbol:   symbol,
		Side:     types.SideBuy,
		Quantity: 1,
	}
	// Отмена получает полный таймаут даже при запоздалом подтверждении постановки.
	cancelCtx, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	start = time.Now()
	canceled, err := fortsClient.Trading().CancelOrder(cancelCtx, cancelReq)
	cancelRTT := time.Since(start)
	if err != nil {
		return fmt.Errorf("CancelOrder id=%d (%s): %w", info.OrderID, cancelRTT, err)
	}
	log.Printf("CancelOrder id=%d status=%s rtt=%s", canceled.OrderID, canceled.Status, cancelRTT)
	return nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
