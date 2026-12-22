package forts

import (
	"context"
	"errors"
	"testing"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/internal/simba"
)

type testPacketSource struct {
	n      byte
	closed bool
}

func (s *testPacketSource) Close() error { s.closed = true; return nil }
func (s *testPacketSource) Run(ctx context.Context, send func([]byte)) error {
	b := []byte{s.n}
	send(b)
	b[0] = 255
	<-ctx.Done()
	return ctx.Err()
}
func testSIMBAConfig() moex.SIMBAConfig {
	return moex.SIMBAConfig{
		NetworkInterface: "lo", SourceIPA: "127.0.0.1", SourceIPB: "127.0.0.2",
		IncrementalGroupA: "239.1.1.1:10100", IncrementalGroupB: "239.1.1.2:10100",
		SnapshotGroupA: "239.1.1.3:10100", SnapshotGroupB: "239.1.1.4:10100",
		InstrumentsGroupA: "239.1.1.5:10100", InstrumentsGroupB: "239.1.1.6:10100",
		InstrumentsIncrementalGroupA: "239.1.1.7:10100", InstrumentsIncrementalGroupB: "239.1.1.8:10100",
	}
}
func TestReceiveSIMBA(t *testing.T) {
	for _, failAt := range []int{3, 8} {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		var opened []*testPacketSource
		stop := errors.New("stop")
		var packets []SIMBAPacket
		joins := 0
		err := receiveSIMBA(ctx, testSIMBAConfig(), func() {
			joins++
			if len(opened) != 8 || len(packets) != 0 {
				t.Fatal("неполная подписка")
			}
		}, func(p SIMBAPacket) error {
			packets = append(packets, p)
			if len(packets) == 8 {
				return stop
			}
			return nil
		}, func(c simba.ListenerConfig) (packetReceiver, error) {
			if len(opened) == failAt {
				return nil, stop
			}
			s := &testPacketSource{n: byte(len(opened))}
			opened = append(opened, s)
			return s, nil
		})
		cancel()
		if (failAt == 8 && joins != 1) || (failAt < 8 && joins != 0) {
			t.Fatal(joins)
		}
		if !errors.Is(err, stop) || len(opened) != failAt {
			t.Fatal(err, len(opened))
		}
		for _, s := range opened {
			if !s.closed {
				t.Fatal("не закрыта подписка")
			}
		}
		if failAt < 8 && len(packets) != 0 {
			t.Fatal("публикация неполной подписки")
		}
		var at time.Time
		var seen [8]bool
		for _, p := range packets {
			n := p.Data[0]
			if n >= 8 || seen[n] || p.Line != 'A'+n%2 || p.Channel != SIMBAChannel(n/2) || p.Received.Before(at) {
				t.Fatal(p)
			}
			seen[n] = true
			at = p.Received
		}
	}
}
func TestReceiveSIMBARejectsAmbiguousConfig(t *testing.T) {
	for _, mutate := range []func(*moex.SIMBAConfig){
		func(c *moex.SIMBAConfig) { c.SourceIPA = "" },
		func(c *moex.SIMBAConfig) { c.InstrumentsGroupB = c.IncrementalGroupA },
		func(c *moex.SIMBAConfig) { c.IncrementalGroupB = "localhost:2020" },
		func(c *moex.SIMBAConfig) { c.NetworkInterface = "" },
	} {
		c := testSIMBAConfig()
		mutate(&c)
		if err := receiveSIMBA(t.Context(), c, nil, func(SIMBAPacket) error { return nil }, func(simba.ListenerConfig) (packetReceiver, error) {
			t.Fatal("неверная конфигурация дошла до сокета")
			return nil, nil
		}); err == nil {
			t.Fatal("не отклонено")
		}
	}
}

func TestSpectraTestFeeds(t *testing.T) {
	for _, env := range []string{"", "production", "T0"} {
		if _, _, err := SpectraTestFeeds(env, "eth0"); err == nil {
			t.Fatal(env)
		}
	}
	a, n, e := SpectraTestFeeds("t0", "eth0")
	if e != nil || n != 100 || a.IncrementalGroupA != "239.195.9.100:42100" || a.InstrumentsIncrementalGroupB != "239.195.137.103:43103" || a.SourceIPB != "91.203.255.250" {
		t.Fatal(a)
	}
	b, n, e := SpectraTestFeeds("t1", "eth0")
	if e != nil || n != 81 || b.IncrementalGroupB != "239.195.137.81:43081" || b.InstrumentsIncrementalGroupA != "239.195.9.84:42084" || b.SourceIPA != "91.203.253.243" {
		t.Fatal(b)
	}
}
