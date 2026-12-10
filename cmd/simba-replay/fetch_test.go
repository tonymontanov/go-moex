package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/internal/simba"
)

func replayWire(seq uint32, sent uint64, session uint32, tid uint16) []byte {
	off := 16
	flags := uint16(simba.FlagLastFragment)
	if session != 0 {
		off = 28
		flags |= simba.FlagIncrementalPacket
	}
	p := make([]byte, off+8)
	binary.LittleEndian.PutUint32(p, seq)
	binary.LittleEndian.PutUint16(p[4:], uint16(len(p)))
	binary.LittleEndian.PutUint16(p[6:], flags)
	binary.LittleEndian.PutUint64(p[8:], sent)
	if session != 0 {
		binary.LittleEndian.PutUint32(p[24:], session)
	}
	binary.LittleEndian.PutUint16(p[off+2:], tid)
	binary.LittleEndian.PutUint16(p[off+4:], simba.SchemaID)
	binary.LittleEndian.PutUint16(p[off+6:], simba.SchemaVersion10)
	return p
}

func replayArchive(before, after []byte) []byte {
	var out bytes.Buffer
	for _, p := range [][]byte{before, after} {
		for _, leg := range []byte{'A', 'B'} {
			h := []byte{81, leg, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
			binary.LittleEndian.PutUint16(h[2:], uint16(len(p)))
			out.Write(h)
			out.Write(p)
		}
	}
	return out.Bytes()
}

// Два независимых loopback-сервера проверяют именно запрошенный диапазон.
func serveReplay(t *testing.T, packets ...[]byte) (string, <-chan error) {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	done := make(chan error, 1)
	go func() {
		err := func() error {
			conn, err := ln.Accept()
			if err != nil {
				return err
			}
			defer conn.Close()
			conn.SetDeadline(time.Now().Add(4 * time.Second))
			logon := make([]byte, 24)
			if _, err = io.ReadFull(conn, logon); err != nil {
				return err
			}
			if binary.LittleEndian.Uint16(logon[18:]) != 1000 {
				return errors.New("expected Logon")
			}
			if _, err = conn.Write(replayWire(1, 1, 0, 1000)); err != nil {
				return err
			}
			req := make([]byte, 32)
			if _, err = io.ReadFull(conn, req); err != nil {
				return err
			}
			if binary.LittleEndian.Uint16(req[18:]) != 1002 || binary.LittleEndian.Uint32(req[24:]) != 21 || binary.LittleEndian.Uint32(req[28:]) != 21 {
				return fmt.Errorf("wrong request %x", req)
			}
			for _, p := range packets {
				if _, err = conn.Write(p); err != nil {
					return err
				}
			}
			if _, err = conn.Write(replayWire(2, 1, 0, 1001)); err != nil {
				return err
			}
			if _, err = io.ReadFull(conn, logon); err != nil {
				return err
			}
			if binary.LittleEndian.Uint16(logon[18:]) != 1001 {
				return errors.New("expected Logout")
			}
			return nil
		}()
		done <- err
	}()
	return ln.Addr().String(), done
}

func TestFetchPublishesOnlyConfirmedGap(t *testing.T) {
	p := replayWire(21, 100, 7, 1)
	for _, tc := range []struct {
		name               string
		primary, secondary [][]byte
		ok                 bool
	}{
		{"confirmed", [][]byte{p}, [][]byte{p}, true},
		{"different", [][]byte{p}, [][]byte{replayWire(21, 101, 7, 1)}, false},
		{"missing primary", nil, [][]byte{p}, false},
		{"duplicate", [][]byte{p, p}, [][]byte{p}, false},
		{"other session", [][]byte{replayWire(21, 100, 8, 1)}, [][]byte{p}, false},
		{"reused sequence next day", [][]byte{replayWire(21, 200, 7, 1)}, [][]byte{p}, false},
		{"unexpected seq", [][]byte{replayWire(22, 100, 7, 1)}, [][]byte{p}, false},
		{"other feed", [][]byte{replayWire(21, 100, 7, 17)}, [][]byte{p}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			input := filepath.Join(root, "frames.raw")
			out := filepath.Join(root, "proof")
			if err := os.WriteFile(input, replayArchive(replayWire(20, 99, 7, 1), replayWire(22, 102, 7, 1)), 0600); err != nil {
				t.Fatal(err)
			}
			a, first := serveReplay(t, tc.primary...)
			b, second := serveReplay(t, tc.secondary...)
			args := []string{"-primary", a, "-secondary", b, "-seq", "21", "-frames", input, "-out", out}
			err := fetch(args)
			for _, done := range []<-chan error{first, second} {
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
			if (err == nil) != tc.ok {
				t.Fatal("unexpected result", err)
			}
			if !tc.ok {
				if _, err := os.Lstat(out); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("visible partial evidence", err)
				}
				return
			}
			for _, name := range []string{"primary.packet", "secondary.packet"} {
				data, err := os.ReadFile(filepath.Join(out, name))
				if err != nil || !bytes.Equal(data, p) {
					t.Fatal(name, err)
				}
			}
			at, err := os.ReadFile(filepath.Join(out, "verified-at"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err = time.Parse(time.RFC3339Nano, string(bytes.TrimSpace(at))); err != nil {
				t.Fatal(err)
			}
			if err = fetch(args); err == nil {
				t.Fatal("overwrote existing result")
			}
		})
	}
}

func TestCannotBindReplayToNullSession(t *testing.T) {
	if _, _, err := orderLogIdentity(replayWire(21, 100, simba.NullUint32, 1), 21); err == nil {
		t.Fatal("принята неопределённая сессия")
	}
}

func TestArchiveRequiresSingleUnambiguousGapOnBothLines(t *testing.T) {
	left, right := replayWire(20, 99, 7, 1), replayWire(22, 102, 7, 1)
	good := replayArchive(left, right)
	for _, bad := range [][]byte{good[:len(good)-1], good[:len(good)/2], replayArchive(left, replayWire(22, 102, 8, 1)), replayArchive(left, replayWire(22, 98, 7, 1)), append(bytes.Clone(good), good...), replayArchive(left, replayWire(21, 100, 7, 1))} {
		if _, err := findReplayGap(bytes.NewReader(bad), 21); err == nil {
			t.Fatal("accepted invalid archive")
		}
	}
}
