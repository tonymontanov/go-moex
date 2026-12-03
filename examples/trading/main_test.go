package main

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/internal/twime"
	"github.com/tonymontanov/go-moex/internal/twime/twimetest"
)

func TestConfiguredPrice(t *testing.T) {
	for _, tc := range []struct {
		name, price, step, low, high string
		valid                        bool
	}{
		{"верхняя граница", "101.25", "0.25", "1", "101.25", true},
		{"нижняя граница", "-1.25", "0.25", "-1.25", "5", true},
		{"ниже коридора", "99", "1", "100", "110", false},
		{"выше коридора", "111", "1", "100", "110", false},
		{"нулевая цена", "0", "1", "-1", "1", false},
		{"обратный коридор", "1", "1", "2", "1", false},
		{"шаг не задан", "1", "", "1", "10", false},
		{"нулевой шаг", "1", "0", "1", "10", false},
		{"между шагами", "1.1", "0.25", "1", "5", false},
		{"потеря точности", "1.000001", "0.00001", "1", "2", false},
		{"предел формата", "99999999999.99999", "0.00001", "0", "99999999999.99999", true},
		{"выше предела формата", "100000000000", "1", "0", "100000000000", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("MOEX_FORTS_PRICE", tc.price)
			t.Setenv("MOEX_FORTS_PRICE_STEP", tc.step)
			t.Setenv("MOEX_FORTS_LOW_LIMIT", tc.low)
			t.Setenv("MOEX_FORTS_HIGH_LIMIT", tc.high)
			price, err := configuredPrice()
			if (err == nil) != tc.valid || (tc.valid && price.String() != tc.price) {
				t.Fatalf("price=%s err=%v", price, err)
			}
		})
	}
}

func TestTradingExampleOnLocalGateway(t *testing.T) {
	gateway := twimetest.New(t)
	t.Setenv("MOEX_TWIME_ADDR", gateway.Addr())
	t.Setenv("MOEX_TWIME_ACCOUNT", "5000061")
	t.Setenv("MOEX_TWIME_LOGIN", "TEST")
	t.Setenv("MOEX_FORTS_SYMBOL", "TEST-FUT")
	t.Setenv("MOEX_TWIME_SECURITY_ID", "305203")
	t.Setenv("MOEX_FORTS_PRICE", "101.25")
	t.Setenv("MOEX_FORTS_PRICE_STEP", "0.25")
	t.Setenv("MOEX_FORTS_LOW_LIMIT", "95")
	t.Setenv("MOEX_FORTS_HIGH_LIMIT", "110")
	if err := run(); err != nil {
		t.Fatal(err)
	}
	gateway.Expect(twime.TemplateEstablish, time.Second)
	order := gateway.Expect(twime.TemplateNewOrderSingle, time.Second)
	if price := binary.LittleEndian.Uint64(order.Body[16:]); price != 10125000 {
		t.Fatalf("цена TWIME на проводе: %d", price)
	}
	cancel := gateway.Expect(twime.TemplateOrderCancelRequest, time.Second)
	if id := binary.LittleEndian.Uint64(cancel.Body[8:]); id != twimetest.ClOrdID(order)*10 {
		t.Fatalf("неверный идентификатор отмены: %d", id)
	}
}
