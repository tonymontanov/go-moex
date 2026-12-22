package forts

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSharedReplayBudget(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	f, e := reserveReplay(dir, now)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = reserveReplay(dir, now); !errors.Is(e, ErrReplayBusy) {
		t.Fatalf("want busy for simultaneous replay pairs, got %v", e)
	}
	f.Close()
	raw := make([]byte, 4000)
	for i := 0; i < len(raw); i += 8 {
		binary.LittleEndian.PutUint64(raw[i:], uint64(now.UnixNano()))
	}
	if e = os.WriteFile(filepath.Join(dir, "replay.pairs"), raw, 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = reserveReplay(dir, now.Add(23*time.Hour)); e == nil {
		t.Fatal("превышение лимита")
	}
	f, e = reserveReplay(dir, now.Add(24*time.Hour))
	if e != nil {
		t.Fatal(e)
	}
	f.Close()
	if _, e = reserveReplay(dir, now); e == nil {
		t.Fatal("перевод часов назад")
	}
}

func TestPairMiddleSequence(t *testing.T) {
	var pair [2][][]byte
	for i := range pair {
		for _, n := range []uint32{10, 10, 12} {
			b := make([]byte, 36)
			binary.LittleEndian.PutUint32(b, n)
			pair[i] = append(pair[i], b)
		}
	}
	if validateReplayPair(pair, 10) == nil {
		t.Fatal("повтор вместо 11")
	}
	for i := range pair {
		binary.LittleEndian.PutUint32(pair[i][1], 11)
	}
	if e := validateReplayPair(pair, 10); e != nil {
		t.Fatal(e)
	}
}
