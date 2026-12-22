package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strconv"

	"github.com/tonymontanov/go-moex/forts"
)

// Сервис на выделенном приёмнике принимает только полигон и номера.
func pair(args []string) error {
	if len(args) != 3 {
		return errors.New("pair t0|t1 FIRST LAST")
	}
	a, e := strconv.ParseUint(args[1], 10, 32)
	if e != nil {
		return e
	}
	b, e := strconv.ParseUint(args[2], 10, 32)
	if e != nil {
		return e
	}
	v, e := forts.SpectraTestReplay(args[0], os.Getenv("CORE_SPECTRA_REPLAY_DIR")).Range(context.Background(), uint32(a), uint32(b))
	if errors.Is(e, forts.ErrReplayBusy) {
		return json.NewEncoder(os.Stdout).Encode("busy")
	}
	if e != nil {
		return e
	}
	return json.NewEncoder(os.Stdout).Encode(v)
}
