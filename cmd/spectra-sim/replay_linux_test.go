package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestReplayVersionRequiresCurrentPair(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "simba-replay")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	packet := make([]byte, 16)
	packet[0] = 12
	stamp := "2026-12-10T11:00:00Z"
	proof := fmt.Sprintf("%x", sha256.Sum256(append(packet, stamp...)))
	write := func(name string, b []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("primary.packet", packet)
	write("secondary.packet", packet)
	write("verified-at", []byte(stamp))
	for _, key := range []string{"0", "12"} {
		if !replayCurrent(dir, []string{key + ":" + proof}) {
			t.Fatal(key)
		}
	}
	for _, keys := range [][]string{{"13:" + proof}, {"12:" + proof, "12:" + proof}, {"0:" + proof, "12:" + proof}, {"../:" + proof}, {"012:" + proof}} {
		if replayCurrent(dir, keys) {
			t.Fatal(keys)
		}
	}
	write("verified-at", []byte("2026-12-10T11:00:01Z"))
	if replayCurrent(dir, []string{"12:" + proof}) {
		t.Fatal("замена времени")
	}
	write("verified-at", []byte(stamp))
	write("secondary.packet", []byte("changed"))
	if replayCurrent(dir, []string{"12:" + proof}) {
		t.Fatal("замена пакета")
	}
	if err := os.Symlink(".", filepath.Join(root, "12")); err != nil {
		t.Fatal(err)
	}
	write("secondary.packet", packet)
	if replayCurrent(dir, []string{"12:" + proof}) {
		t.Fatal("ссылка вместо каталога")
	}
}
