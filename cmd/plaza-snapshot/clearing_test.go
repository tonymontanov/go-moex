package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/plaza"
)

func TestClearingPastDateRejectedBeforeConnecting(t *testing.T) {
	msk, err := time.LoadLocation("Europe/Moscow")
	if err != nil {
		t.Fatal(err)
	}
	prev := time.Now().In(msk).AddDate(0, 0, -1).Format(time.DateOnly)
	original := readClearing
	defer func() { readClearing = original }()
	readClearing = func(context.Context, string, string, string, int, func(plaza.Event) error) error {
		t.Fatal("reader called for a past clearing date")
		return nil
	}
	err = readClearingSnapshot(context.Background(), "TEST001", "", "", 1, prev, 501, 0)
	if err == nil {
		t.Fatal("past date accepted")
	}
}

func TestClearingProgressReportsTransitionsOnly(t *testing.T) {
	obs, err := plaza.NewClearingObservation("TEST001", "2026-12-15", 11763, 0)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	report := clearingProgress(&buf, obs)
	report()
	report()
	for _, stream := range []plaza.Stream{plaza.Clearing, plaza.Participant} {
		for _, e := range []plaza.Event{{Stream: stream, Kind: "life", Value: 21}, {Stream: stream, Kind: "online"}} {
			if err := obs.Apply(e); err != nil {
				t.Fatal(err)
			}
			report()
		}
	}
	if err := obs.Apply(plaza.Event{Stream: plaza.Participant, Kind: "close"}); err == nil {
		t.Fatal("missing failure")
	}
	report()
	report()
	var lines []string
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if strings.Contains(line, " clearing: ") {
			lines = append(lines, line)
		}
	}
	if strings.Count(buf.String(), " clearing progress: ") != 2 {
		t.Fatal(buf.String())
	}
	if len(lines) != 3 {
		t.Fatalf("status count %d", len(lines))
	}
	for i, want := range []string{"waiting for CLR and PART ONLINE", "waiting for PART clearing_started", "observation failed"} {
		at, status, found := strings.Cut(lines[i], " clearing: ")
		if !found || status != want {
			t.Fatalf("unexpected status at %d", i)
		}
		if _, err := time.Parse(time.RFC3339Nano, at); err != nil {
			t.Fatal(err)
		}
	}
}

func TestClearingTimeoutDiagnostics(t *testing.T) {
	original := readClearing
	defer func() { readClearing = original }()
	readClearing = func(context.Context, string, string, string, int, func(plaza.Event) error) error {
		return context.DeadlineExceeded
	}
	zone, err := time.LoadLocation("Europe/Moscow")
	if err != nil {
		t.Fatal(err)
	}
	var out, diagnostics bytes.Buffer
	err = observeClearing(context.Background(), "TEST001", "", "", 1, time.Now().In(zone).Format(time.DateOnly), 501, 0, &out, &diagnostics)
	if err == nil || out.Len() != 0 || strings.Contains(diagnostics.String(), "TEST001") || strings.Count(diagnostics.String(), "clearing diagnostics:") != 1 || !strings.Contains(diagnostics.String(), "CLRType3:0") {
		t.Fatal("unsafe or missing timeout diagnostics")
	}
}
