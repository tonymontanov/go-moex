package main

import (
	"bufio"
	"net"
	"os"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/internal/fix"
)

func TestMarketProfileIsolation(t *testing.T) {
	for _, tc := range []struct {
		selected, other         marketProfile
		endpoint, target, scope string
	}{
		{equity, currency, "91.208.232.200:9120", "MFIXTradeID", "asts-eq-t1/MFIXTradeID"},
		{currency, equity, "91.208.232.200:9212", "MFIXTradeIDCurr", "asts-fx-developers/MFIXTradeIDCurr"},
	} {
		t.Run(tc.selected.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Chmod(dir, 0700); err != nil {
				t.Fatal(err)
			}
			// Одинаковый SenderCompID и совпадающие номера не объединяют два рынка.
			c := credentials{Sender: "TEST", Password: "fixture"}
			noDial := func(string) (net.Conn, error) {
				t.Fatal("попытка подключения с чужим курсором")
				return nil, nil
			}
			res := tc.selected.probe(dir, c, true, 5, 7, nil, noDial)
			if res.Reason != "initialized" || res.Market != tc.selected.name {
				t.Fatal(res)
			}
			d, err := openCursor(dir)
			if err != nil {
				t.Fatal(err)
			}
			cursor, err := d.read(tc.scope, c.Sender)
			d.Close()
			if err != nil || cursor.NextIn != 5 || cursor.NextOut != 7 {
				t.Fatal(cursor, err)
			}

			res = tc.other.probe(dir, c, false, 0, 0, nil, noDial)
			if res.Reason != "state_missing_or_invalid" || res.TCP {
				t.Fatal(res)
			}

			client, server := net.Pipe()
			defer server.Close()
			server.SetDeadline(time.Now().Add(2 * time.Second))
			done := make(chan result, 1)
			endpoints := make(chan string, 1)
			go func() {
				done <- tc.selected.probe(dir, c, false, 0, 0, nil, func(address string) (net.Conn, error) {
					endpoints <- address
					return client, nil
				})
			}()
			m, err := readFrame(bufio.NewReader(server))
			if err != nil {
				t.Fatal(err)
			}
			peer, _ := m.GetStr(56)
			seq, _ := m.GetInt(34)
			if address := <-endpoints; address != tc.endpoint || peer != tc.target || seq != 7 || m.MsgType() != "A" {
				t.Fatalf("выбран маршрут %s, Logon %s №%d", address, peer, seq)
			}
			wrongMarket := fix.NewMessage("A").SetInt(98, 0).SetInt(108, 10)
			if _, err := server.Write(fix.Encode(tc.other.peer, c.Sender, 5, time.Now().UTC().Format(astsTimeLayout), wrongMarket)); err != nil {
				t.Fatal(err)
			}
			res = <-done
			if res.Reason != "unexpected_peer" || res.Logon || res.Received != 4 {
				t.Fatal(res)
			}
			res = tc.selected.probe(dir, c, false, 0, 0, nil, noDial)
			if res.Reason != "sequence_reconciliation_required" {
				t.Fatal(res)
			}
		})
	}
}
