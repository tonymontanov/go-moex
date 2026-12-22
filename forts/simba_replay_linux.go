package forts

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"syscall"
	"time"

	"github.com/tonymontanov/go-moex/internal/simba"
)

// ReplayTestRange возвращает две независимо полученные копии. Привязка
// к сессии, соседям UDP и снимку проверяется владельцем книги.
func ReplayTestRange(ctx context.Context, stand, budget string, first, last uint32) ([2][][]byte, error) {
	var empty [2][][]byte
	cfg, _, err := SpectraTestFeeds(stand, "moex-t1")
	if err != nil || first == 0 || last <= first || last-first > MaxSIMBAGap+1 || last == simba.NullUint32 {
		return empty, errors.New("неверный диапазон тестового Replay")
	}
	dial := &net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		var bind error
		if e := raw.Control(func(fd uintptr) { bind = syscall.BindToDevice(int(fd), cfg.NetworkInterface) }); e != nil {
			return e
		}
		return bind
	}}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	a := netip.AddrPortFrom(netip.MustParseAddr(cfg.SourceIPA), 7029)
	b := netip.AddrPortFrom(netip.MustParseAddr(cfg.SourceIPB), 7029)
	return NewSIMBAReplay(a, b, dial, budget).Range(ctx, first, last)
}
