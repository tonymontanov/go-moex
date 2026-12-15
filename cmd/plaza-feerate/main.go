//go:build linux && amd64 && cgate && cgo

// plaza-feerate читает один публичный снимок FEERATE через локальный CGate.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"time"

	"github.com/tonymontanov/go-moex/forts/plaza"
)

func main() {
	dir := flag.String("scheme-dir", "", "каталог схем CGate")
	ini := flag.String("ini", "", "конфигурация CGate")
	port := flag.Int("port", 0, "порт локального роутера")
	session := flag.Int64("session", 0, "торговый день sess_id")
	instrument := flag.Int64("instrument", 0, "идентификатор isin_id")
	timeout := flag.Duration("timeout", 30*time.Second, "срок ожидания снимка")
	flag.Parse()
	if flag.NArg() != 0 || *session < 1 || *session > math.MaxInt32 || *instrument < 1 || *instrument > math.MaxInt32 || *timeout <= 0 || *dir == "" || *ini == "" || *port < 1 || *port > 65535 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	rate, err := plaza.ReadFuturesRate(ctx, *dir, *ini, *port, int32(*session), int32(*instrument))
	cancel()
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(rate)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
