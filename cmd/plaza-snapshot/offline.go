//go:build !linux || !amd64 || !cgate || !cgo

package main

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
