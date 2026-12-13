package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts"
	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/forts/types"
)

func TestSimulatorSurvivesClientRestart(t *testing.T) {
	if os.Getenv("SPECTRA_SIM_TEST_CHILD") == "1" {
		if err := run(os.Stdin, os.Stdout); err != nil {
			t.Fatal(err)
		}
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	process := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSimulatorSurvivesClientRestart$")
	process.Env = append(os.Environ(), "SPECTRA_SIM_TEST_CHILD=1")
	input, err := process.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := process.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = input.Close()
		if process.ProcessState == nil {
			cancel()
			_ = process.Wait()
		}
	})
	decoder := json.NewDecoder(output)
	read := func(command, event string) reply {
		t.Helper()
		if command != "" {
			if _, err := fmt.Fprintln(input, command); err != nil {
				t.Fatal(err)
			}
		}
		var result reply
		if err := decoder.Decode(&result); err != nil {
			t.Fatal(err)
		}
		if result.Event != event {
			t.Fatalf("expected %s, got %s", event, result.Event)
		}
		return result
	}
	ready := read("", "ready")
	host, _, err := net.SplitHostPort(ready.TWIME)
	if err != nil || !net.ParseIP(host).IsLoopback() || ready.Account != account || ready.Instrument != instrument {
		t.Fatal(ready)
	}
	connect := func() *forts.Client {
		t.Helper()
		cfg := moex.DefaultConfig()
		cfg.TWIME.Addr, cfg.TWIME.Account, cfg.TWIME.Credentials = ready.TWIME, ready.Account, "simulator"
		root, err := moex.NewClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		client := forts.NewClient(root)
		client.SetSecurityID("ED-6.27", ready.Instrument)
		if err := client.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		return client
	}
	snapshot := func() plaza.Snapshot {
		t.Helper()
		capture := read("snapshot", "snapshot")
		s, err := plaza.Replay(strings.NewReader(capture.Capture), ready.Account)
		if err != nil || !s.Complete() {
			t.Fatalf("incomplete snapshot: %v", err)
		}
		return s
	}
	first := connect()
	read("lose-next-ack", "armed")
	_, err = first.Trading().CreateOrder(ctx, types.CreateOrderRequest{ClientOrderID: "65537", ClOrdLinkID: 65537, Symbol: "ED-6.27", Side: types.SideBuy, Quantity: 2, Price: decimal.New(14372, -4), TimeInForce: types.TimeInForceDay})
	_ = first.Close()
	before := snapshot()
	if err == nil || len(before.Orders) != 1 || len(before.OrderLog) != 1 || before.OrderLog[0].ExtID != 65537 {
		t.Fatalf("lost acknowledgement did not leave exactly one order: %v", err)
	}
	second := connect()
	defer second.Close()
	orderID := before.Orders[0].Order
	_, err = second.Trading().CancelOrder(ctx, types.CancelOrderRequest{ClientOrderID: "65538", OrderID: orderID, Symbol: "ED-6.27", Side: types.SideBuy})
	if err != nil {
		t.Fatal(err)
	}
	after := snapshot()
	if len(after.Orders) != 0 || len(after.OrderLog) != 2 || after.OrderLog[1].Order != orderID || after.OrderLog[1].Action != 0 {
		t.Fatal(after.OrderLog)
	}
	// Остановка стенда должна завершиться и при подключённом втором клиенте.
	if _, err := fmt.Fprintln(input, "quit"); err != nil {
		t.Fatal(err)
	}
	if err := process.Wait(); err != nil {
		t.Fatal(err)
	}
}
