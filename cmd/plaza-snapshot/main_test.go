package main

import (
	"os"
	"strings"
	"testing"

	"github.com/tonymontanov/go-moex/forts/plaza"
)

func TestRecordBoundary(t *testing.T) {
	data, err := os.ReadFile("../../forts/plaza/testdata/private-session.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	valid := string(data)
	for _, tc := range []struct {
		name, account, body string
		ok                  bool
	}{
		{"complete", "TEST001", valid, true},
		{"wrong account", "TEST002", valid, false},
		{"truncated", "TEST001", strings.TrimSuffix(valid, "{\"kind\":\"end\"}\n"), false},
		{"trailing data", "TEST001", valid + "{}\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := plaza.Replay(strings.NewReader(tc.body), tc.account)
			if (err == nil) != tc.ok {
				t.Fatal(err)
			}
		})
	}
}

func TestT1PrivateRecord(t *testing.T) {
	f, err := os.Open("../../forts/plaza/testdata/t1-private.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s, err := plaza.Replay(f, "TEST001")
	if err != nil {
		t.Fatal(err)
	}
	if s.LatestEventSession != 100 || len(s.Orders)+len(s.Positions)+len(s.Deals) != 0 || len(s.OrderLog) != 2 {
		t.Fatal(s)
	}
	add, cancel := s.OrderLog[0], s.OrderLog[1]
	if add.Order != 901 || cancel.Order != add.Order || add.Action != 1 || add.Remaining != 1 || cancel.Action != 0 || cancel.Remaining != 0 || s.TradesRev < cancel.Rev {
		t.Fatal(s.OrderLog)
	}
}
