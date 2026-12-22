//go:build !linux

package main

import (
	"errors"
	"net"
)

func t0Dialer() (*net.Dialer, error) {
	return nil, errors.New("для Т0 нужен Linux с интерфейсом moex-t1")
}
