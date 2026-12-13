package main

import (
	"context"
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
