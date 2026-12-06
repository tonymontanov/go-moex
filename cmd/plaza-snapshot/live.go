//go:build linux && amd64 && cgate && cgo

package main

import "github.com/tonymontanov/go-moex/forts/plaza"

var readLive = plaza.Read
