package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"time"

	"github.com/tonymontanov/go-moex/forts/plaza"
)

func readClearingSnapshot(ctx context.Context, account, dir, ini string, port int, date string, closing, opening int64) error {
	if closing <= 0 || opening < 0 || closing > math.MaxInt32 || opening > math.MaxInt32 {
		return errors.New("invalid expected clearing or PART session")
	}
	msk, err := time.LoadLocation("Europe/Moscow")
	if err != nil {
		return err
	}
	today := func() string { return time.Now().In(msk).Format(time.DateOnly) }
	if date != today() {
		return errors.New("expected clearing date must be today in Moscow")
	}
	obs, err := plaza.NewClearingObservation(account, date, int32(closing), int32(opening))
	if err != nil {
		return err
	}
	c, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	done := errors.New("clearing observed")
	var proof plaza.ClearingProof
	err = readClearing(c, account, dir, ini, port, func(e plaza.Event) error {
		if c.Err() != nil {
			return nil
		}
		if err := obs.Apply(e); err != nil {
			return err
		}
		if e.Kind != "commit" && e.Kind != "rollback" {
			return nil
		}
		var ready bool
		proof, ready = obs.Proof()
		if ready {
			cancel(done)
		}
		return nil
	})
	if context.Cause(c) != done || !errors.Is(err, context.Canceled) {
		return fmt.Errorf("clearing proof unavailable (%s): %v", obs.Status(), err)
	}
	if date != today() {
		return errors.New("Moscow date changed during observation")
	}
	return json.NewEncoder(os.Stdout).Encode(proof)
}
