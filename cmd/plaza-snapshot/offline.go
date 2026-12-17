//go:build !linux || !amd64 || !cgate || !cgo

package main

import "time"

import (
	"context"
	"errors"
	"github.com/tonymontanov/go-moex/forts/plaza"
)

func readLive(context.Context, string, string, string, int, func(plaza.Event) error) error {
	return errors.New("live reading requires linux/amd64, cgo and -tags cgate")
}

var readParticipant = readLive

var readProfile = readLive

var readWithFunds = readLive

var readClearing = readLive

func readPositionIndex(context.Context, string, string, string, string, int) (plaza.PositionIndex, error) {
	return plaza.PositionIndex{}, errors.New("position index requires CGate")
}
func readRiskParameters(context.Context, string, string, string, int) (plaza.RiskParameters, error) {
	return plaza.RiskParameters{}, errors.New("risk parameters require CGate")
}

var readRiskPair = readRiskParameters
var readRiskMonitor = readRiskParameters

func observeRiskMonitor(ctx context.Context, account, dir, ini string, port int, duration time.Duration) (plaza.RiskParameters, error) {
	return readRiskMonitor(ctx, account, dir, ini, port)
}
