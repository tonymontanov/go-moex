//go:build unix

package main

import (
	"fmt"
	"os"
	"syscall"
)

// Окно публикуется атомарной заменой файла. Отсутствие обычного файла
// (включая ссылку) не подтверждает ни одну версию.
func frameVersion(path string) string {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return ""
	}
	stat := info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%d:%d:%d", stat.Ino, info.Size(), info.ModTime().UnixNano())
}
