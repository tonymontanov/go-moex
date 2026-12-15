//go:build moexcert

package main

import (
	"testing"
	"time"
)

func TestMinuteT1(t *testing.T) {
	start := time.Now()
	r, log, err := simulate(t, "session", 5, time.Minute)
	if err != nil || time.Since(start) < time.Minute || r.Connections != 2 {
		t.Fatalf("%+v %v", r, err)
	}
	t.Logf("%+v\n%s", r, log)
}
