package main

import (
	"net"
	"syscall"
)

// Та же явная привязка, что у UDP-подписок. Не меняем таблицу маршрутов.
func t0Dialer() (*net.Dialer, error) {
	return &net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		var bindErr error
		if err := raw.Control(func(fd uintptr) { bindErr = syscall.BindToDevice(int(fd), "moex-t1") }); err != nil {
			return err
		}
		return bindErr
	}}, nil
}
