//go:build !linux

package main

import "errors"

func pair([]string) error {
	return errors.New("нужен выделенный приёмник Linux")
}
