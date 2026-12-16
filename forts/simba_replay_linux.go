package forts

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/tonymontanov/go-moex/internal/simba"
)

// ReplayTestRange возвращает две независимо полученные копии. Привязка
// к сессии, соседям UDP и снимку проверяется владельцем книги.
func ReplayTestRange(ctx context.Context, stand, budget string, first, last uint32) ([2][][]byte, error) {
	var empty [2][][]byte
	cfg, _, err := SpectraTestFeeds(stand, "moex-t1")
	if err != nil || first == 0 || last <= first || last-first > 65 || last == simba.NullUint32 {
		return empty, errors.New("неверный диапазон тестового Replay")
	}
	lock, e := reserveReplay(budget, time.Now())
	if e != nil {
		return empty, e
	}
	defer lock.Close()
	dial := &net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		var bind error
		if e := raw.Control(func(fd uintptr) { bind = syscall.BindToDevice(int(fd), cfg.NetworkInterface) }); e != nil {
			return e
		}
		return bind
	}}
	var wg sync.WaitGroup
	var pair [2][][]byte
	var errs [2]error
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for i, host := range []string{cfg.SourceIPA, cfg.SourceIPB} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client := simba.ReplayClient{Addr: net.JoinHostPort(host, "7029"), Dialer: dial, Version: simba.SchemaVersion10}
			count := int(last-first) + 1
			res, e := client.Replay(ctx, first, last, func(b []byte) {
				if len(pair[i]) < count {
					pair[i] = append(pair[i], bytes.Clone(b))
				}
			})
			if e != nil {
				errs[i] = e
				cancel()
				return
			}
			if res.FirstSeq != first || res.LastSeq != last || res.Packets != count || len(pair[i]) != count {
				errs[i] = errors.New("неполный ответ SIMBA Replay")
			}
		}()
	}
	wg.Wait()
	if err := errors.Join(errs[0], errs[1]); err != nil {
		return empty, err
	}
	if e := validateReplayPair(pair, first); e != nil {
		return empty, e
	}
	return pair, ctx.Err()
}
func validateReplayPair(pair [2][][]byte, first uint32) error {
	if len(pair[0]) == 0 || len(pair[0]) != len(pair[1]) {
		return errors.New("неполный Replay")
	}
	for i, v := range pair[0] {
		if len(v) < 28 || binary.LittleEndian.Uint32(v) != first+uint32(i) {
			return errors.New("нарушена последовательность Replay")
		}
		if !bytes.Equal(v, pair[1][i]) {
			return errors.New("серверы Replay расходятся")
		}
	}
	return nil
}
