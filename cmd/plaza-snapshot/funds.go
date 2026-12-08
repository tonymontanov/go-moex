package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/tonymontanov/go-moex/forts/plaza"
)

func readFundsSnapshot(ctx context.Context, account, dir, ini string, port int) error {
	replica := plaza.NewParticipantReplica(account)
	got := errors.New("participant funds observed")
	c, finish := context.WithCancelCause(ctx)
	defer finish(nil)
	var funds plaza.FundsSnapshot
	err := readWithFunds(c, account, dir, ini, port, func(e plaza.Event) error {
		if c.Err() != nil {
			return nil
		}
		if err := replica.Apply(e); err != nil {
			return err
		}
		if e.Kind != "commit" && e.Kind != "online" && e.Kind != "rollback" && e.Kind != "clear" {
			return nil
		}
		var ok bool
		funds, ok = replica.ParticipantFunds()
		if !ok {
			return nil
		}
		finish(got)
		return nil
	})
	if context.Cause(c) != got || !errors.Is(err, context.Canceled) {
		if err == nil {
			return errors.New("participant stream ended before funds were observed")
		}
		return fmt.Errorf("participant funds unavailable: %w", err)
	}
	return json.NewEncoder(os.Stdout).Encode(funds)
}
