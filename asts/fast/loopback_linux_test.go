//go:build integration && linux

package fast

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// Настоящие UDP-сокеты. Отправка только через lo с multicast TTL=0.
func TestLoopback(t *testing.T) {
	local := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	sender, err := net.ListenUDP("udp4", local)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	sock, err := sender.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var setup error
	err = sock.Control(func(fd uintptr) {
		setup = syscall.SetsockoptInet4Addr(int(fd), syscall.IPPROTO_IP, syscall.IP_MULTICAST_IF, [4]byte{127, 0, 0, 1})
		if setup == nil {
			setup = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IP, syscall.IP_MULTICAST_TTL, 0)
		}
	})
	if err != nil || setup != nil {
		t.Fatal(err, setup)
	}
	probe, err := net.ListenUDP("udp4", nil)
	if err != nil {
		t.Fatal(err)
	}
	port := probe.LocalAddr().(*net.UDPAddr).AddrPort().Port()
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	subs := subscriptions()
	for i := range subs {
		subs[i].Group = netip.AddrPortFrom(subs[i].Group.Addr(), port)
	}
	c := testConfig()
	c.Silence = 400 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	views := make(chan View, 32)
	exit := make(chan error, 1)
	go func() {
		exit <- Run(ctx, c, subs, 25*time.Millisecond, func(v View) error {
			select {
			case views <- v:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	defer func() {
		cancel()
		if exit != nil {
			<-exit
		}
	}()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	var seq uint32
	stage := 0
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("нет перехода, этап %d: %v", stage, ctx.Err())
		case err := <-exit:
			exit = nil
			t.Fatal(err)
		case now := <-ticker.C:
			seq++
			payload := heartbeatPacket(seq, now)
			for i, sub := range subs {
				if stage >= 1 && i == 0 || stage == 2 && i == 1 {
					continue
				}
				if _, err := sender.WriteToUDPAddrPort(payload, sub.Group); err != nil {
					t.Fatal(err)
				}
			}
		case v := <-views:
			if v.Book != nil || v.TradingEnabled {
				t.Fatal(v)
			}
			switch stage {
			case 0:
				all := true
				for _, ch := range v.Channels {
					all = all && ch.A && ch.B
				}
				if all {
					stage++
					t.Log("все восемь линий активны")
				}
			case 1:
				if !v.Channels[0].A && v.Channels[0].B && v.Resets == 0 {
					stage++
					t.Log("потеря A без сброса")
				}
			case 2:
				if v.Resets == 1 && v.State == "stale" {
					stage++
					t.Log("потеря A+B, сброс")
				}
			case 3:
				if v.Channels[0].B && v.State == "waiting" && v.Resets == 1 {
					t.Log("линии восстановлены, книга ожидает новых подтверждений")
					cancel()
					err := <-exit
					exit = nil
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
					return
				}
			}
		}
	}
}
func heartbeatPacket(seq uint32, at time.Time) []byte {
	stamp, _ := strconv.ParseUint(at.UTC().Format("060102150405")+at.UTC().Format(".000000")[1:], 10, 64)
	b := binary.LittleEndian.AppendUint32(nil, seq)
	b = append(b, 0xc0, 16, 0xbc)
	for _, n := range []uint64{uint64(seq), stamp} {
		var buf [10]byte
		i := len(buf) - 1
		buf[i] = byte(n&127) | 128
		for n >>= 7; n > 0; n >>= 7 {
			i--
			buf[i] = byte(n & 127)
		}
		b = append(b, buf[i:]...)
	}
	return b
}
