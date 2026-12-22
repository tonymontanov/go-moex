//go:build linux

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Версия допуска SIMBA имеет вид file|r1[|номер:sha256...]. Номер 0
// обозначает прежнюю раскладку единственной пары без подкаталога.
// Проверяем именно те ответы, на которых основано решение ядра.
func replayCurrent(dir string, proofs []string) bool {
	if len(proofs) == 0 {
		return true
	}
	if len(proofs) > 64 {
		return false
	}
	root, err := os.OpenFile(filepath.Join(dir, "simba-replay"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		return false
	}
	defer root.Close()
	var prev uint64
	for i, proof := range proofs {
		name, digest, ok := strings.Cut(proof, ":")
		seq, err := strconv.ParseUint(name, 10, 32)
		if !ok || err != nil || strconv.FormatUint(seq, 10) != name || len(digest) != 64 || (seq == 0 && len(proofs) != 1) || (i > 0 && seq <= prev) {
			return false
		}
		if !currentPair(root, name, uint32(seq), digest) {
			return false
		}
		prev = seq
	}
	return true
}

func proofFile(dir *os.File, name string, flags int) (*os.File, error) {
	fd, err := syscall.Openat(int(dir.Fd()), name, flags|syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func currentPair(root *os.File, name string, seq uint32, digest string) bool {
	dir := root
	if seq != 0 {
		entry, err := proofFile(root, name, syscall.O_DIRECTORY)
		if err == nil {
			dir = entry
			defer dir.Close()
		} else if err != syscall.ENOENT {
			return false
		}
	}
	read := func(file string, max int64) []byte {
		f, err := proofFile(dir, file, 0)
		if err != nil {
			return nil
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil || !info.Mode().IsRegular() || info.Size() > max {
			return nil
		}
		data, err := io.ReadAll(io.LimitReader(f, max+1))
		if err != nil || int64(len(data)) != info.Size() {
			return nil
		}
		return data
	}
	packet := read("primary.packet", 65535)
	if len(packet) < 16 || (seq != 0 && binary.LittleEndian.Uint32(packet) != seq) || !bytes.Equal(packet, read("secondary.packet", 65535)) {
		return false
	}
	at, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(string(read("verified-at", 128))))
	if err != nil {
		return false
	}
	h := sha256.New()
	h.Write(packet)
	h.Write([]byte(at.UTC().Format(time.RFC3339Nano)))
	return fmt.Sprintf("%x", h.Sum(nil)) == digest
}
