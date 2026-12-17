package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"time"
	_ "time/tzdata" // Минимальный образ CGate может не содержать /usr/share/zoneinfo.

	"github.com/tonymontanov/go-moex/forts/plaza"
)

// Пишем в stderr только статусы, обезличенные счётчики и время
// локального наблюдения. В stdout остаётся единственный итоговый JSON.
func clearingProgress(w io.Writer, obs *plaza.ClearingObservation) func() {
	previous := ""
	var prior plaza.ClearingDiagnostics
	return func() {
		status := obs.Status()
		if d := obs.Diagnostics(); d != prior {
			fmt.Fprintf(w, "%s clearing progress: %+v\n", time.Now().UTC().Format(time.RFC3339Nano), d)
			prior = d
		}
		if status != previous {
			fmt.Fprintf(w, "%s clearing: %s\n", time.Now().UTC().Format(time.RFC3339Nano), status)
			previous = status
		}
	}
}

func readClearingSnapshot(ctx context.Context, account, dir, ini string, port int, date string, closing, opening int64) error {
	return observeClearing(ctx, account, dir, ini, port, date, closing, opening, os.Stdout, os.Stderr)
}

func observeClearing(ctx context.Context, account, dir, ini string, port int, date string, closing, opening int64, out, diagnostics io.Writer) error {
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
	progress := clearingProgress(diagnostics, obs)
	progress()
	var proof plaza.ClearingProof
	err = readClearing(c, account, dir, ini, port, func(e plaza.Event) error {
		if c.Err() != nil {
			return nil
		}
		err := obs.Apply(e)
		if err != nil || e.Kind == "online" || e.Kind == "commit" || e.Kind == "rollback" {
			progress()
		}
		if err != nil {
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
		fmt.Fprintf(diagnostics, "clearing diagnostics: %+v\n", obs.Diagnostics())
		return fmt.Errorf("clearing proof unavailable (%s): %v", obs.Status(), err)
	}
	if date != today() {
		return errors.New("Moscow date changed during observation")
	}
	return json.NewEncoder(out).Encode(proof)
}
