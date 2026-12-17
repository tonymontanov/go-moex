//go:build linux && amd64 && cgate && cgo

package main

import "time"

import "context"
import "os"
import "github.com/tonymontanov/go-moex/forts/plaza"

var readLive = plaza.Read
var readWithFunds = plaza.ReadParticipantFunds

var readParticipant = plaza.ReadParticipant

func readProfile(ctx context.Context, account, dir, ini string, port int, emit func(plaza.Event) error) error {
	return plaza.ReadProfile(ctx, account, os.Getenv("MOEX_PLAZA2_LOGIN"), dir, ini, port, emit)
}

var readClearing = plaza.ReadClearing

var readPositionIndex = plaza.ReadPositionIndex
var readRiskParameters = plaza.ReadRiskParameters

func readRiskPair(ctx context.Context, account, dir, ini string, port int) (plaza.RiskParameters, error) {
	return plaza.ReadRiskPair(ctx, account, os.Getenv("MOEX_PLAZA2_LOGIN"), dir, ini, port)
}

func readRiskMonitor(ctx context.Context, account, dir, ini string, port int) (plaza.RiskParameters, error) {
	return plaza.ReadRiskMonitor(ctx, account, os.Getenv("MOEX_PLAZA2_LOGIN"), dir, ini, port)
}

func observeRiskMonitor(ctx context.Context, account, dir, ini string, port int, duration time.Duration) (plaza.RiskParameters, error) {
	return plaza.ObserveRiskMonitor(ctx, account, os.Getenv("MOEX_PLAZA2_LOGIN"), dir, ini, port, duration)
}
