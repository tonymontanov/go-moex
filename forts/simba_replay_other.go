//go:build !linux

package forts

import (
	"context"
	"errors"
)

func ReplayTestRange(context.Context, string, string, uint32, uint32) ([2][][]byte, error) {
	return [2][][]byte{}, errors.New("для тестового Replay нужен Linux")
}

func ReserveReplayPair(string) (func(), error) { return nil, errors.New("нужен Linux") }
