//go:build moexcert

package twime_test

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// Репетиция 1-1 и 1-2 занимает настоящую минуту. Только локальный шлюз.
// Проверяем оба направления TCP, без реквизитов входа.
func TestCertificationMinuteReconnect(t *testing.T) {
	g := twimetest.New(t)
	g.SetKeepalive(15000)
	cfg := twime.Config{KeepaliveInterval: 10 * time.Second}
	checkClient := func(f twime.Frame, m twime.Marshaler) {
		t.Helper()
		_, err := twime.CertificationLine(f, m)
		if err != nil {
			t.Fatal(err)
		}
	}
	for cycle := 0; cycle < 2; cycle++ {
		var wire certWire
		cfg.Dialer = wire.dial
		s, _ := dialTest(t, g, cfg)
		start := time.Now()
		f := g.Expect(twime.TemplateEstablish, time.Second)
		checkClient(f, twime.Establish{Timestamp: binary.LittleEndian.Uint64(f.Body), KeepaliveInterval: 10000, Credentials: "TEST"})
		if s.NextSeqNo() != 1 || s.ServerKeepalive() != 15*time.Second {
			t.Fatal("unexpected session state")
		}
		if cycle == 0 {
			deadline := time.NewTimer(time.Minute)
			beats := 0
		wait:
			for {
				select {
				case f := <-g.Inbound():
					checkClient(f, twime.Sequence{NextSeqNo: twime.NullUint64})
					beats++
				case <-deadline.C:
					break wait
				}
			}
			if beats == 0 || time.Since(start) < time.Minute {
				t.Fatal("heartbeat or interval missing")
			}
			t.Logf("interval=%s heartbeats=%d", time.Since(start), beats)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := s.Terminate(ctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		checkClient(g.Expect(twime.TemplateTerminate, time.Second), twime.Terminate{Code: twime.TerminationFinished})
		select {
		case <-g.Closed():
			wire.verify(t, nil)
		case <-time.After(2 * time.Second):
			t.Fatal("gateway still connected")
		}
	}
}
