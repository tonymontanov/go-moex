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
	var blockLength uint16
	if tid == simba.TemplateLogout {
		blockLength = 256
	}
	p := make([]byte, off+8+int(blockLength))
	binary.LittleEndian.PutUint32(p, seq)
	binary.LittleEndian.PutUint16(p[4:], uint16(len(p)))
	binary.LittleEndian.PutUint16(p[6:], flags)
	binary.LittleEndian.PutUint64(p[8:], sent)
	if session != 0 {
		binary.LittleEndian.PutUint32(p[24:], session)
	}
	binary.LittleEndian.PutUint16(p[off:], blockLength)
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
	return serveReplayRange(t, 21, 21, packets...)
}

func serveReplayRange(t *testing.T, first, last uint32, packets ...[]byte) (string, <-chan error) {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	if err := ln.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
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
			if binary.LittleEndian.Uint16(req[18:]) != 1002 || binary.LittleEndian.Uint32(req[24:]) != first || binary.LittleEndian.Uint32(req[28:]) != last {
				return fmt.Errorf("wrong request %x", req)
			}
			for _, p := range packets {
				if _, err = conn.Write(p); err != nil {
					return err
				}
			}
			logout := replayWire(2, 1, 0, simba.TemplateLogout)
			if _, err = conn.Write(logout); err != nil {
				return err
			}
			ack := make([]byte, len(logout))
			if _, err = io.ReadFull(conn, ack); err != nil {
				return err
			}
			if binary.LittleEndian.Uint16(ack[4:]) != uint16(len(ack)) || !bytes.Equal(ack[16:], logout[16:]) {
				return errors.New("expected Logout with an empty 256-byte Text field")
			}
			return nil
		}()
		done <- err
	}()
	return ln.Addr().String(), done
}

func TestFetchPublishesOnlyConfirmedGap(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CORE_SPECTRA_REPLAY_DIR", "")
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
		if _, err := findReplayGap(bytes.NewReader(bad), 21, false); err == nil {
			t.Fatal("accepted invalid archive")
		}
	}
}

func TestReplayRangeConfirmsBothUDPNeighbors(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CORE_SPECTRA_REPLAY_DIR", "")
	left, mid, right := replayWire(20, 99, 7, 1), replayWire(21, 100, 7, 1), replayWire(22, 101, 7, 1)
	all := replayArchive(left, right)
	size := len(all) / 4
	one := append(bytes.Clone(all[:size]), all[2*size:3*size]...)
	if _, err := findReplayGap(bytes.NewReader(one), 21, false); err == nil {
		t.Fatal("ordinary fetch accepted one line")
	}
	conflict := bytes.Clone(all)
	conflict[size+12+8]++
	for _, good := range [][]byte{all[:3*size], all[size:], append(bytes.Clone(one), all[3*size:]...)} {
		if _, err := findReplayGap(bytes.NewReader(good), 21, true); err != nil {
			t.Fatal(err)
		}
	}
	split := append(bytes.Clone(all[:size]), all[3*size:]...)
	for _, bad := range [][]byte{nil, conflict, conflict[:3*size], split, all[:2*size], append(bytes.Clone(one), one...)} {
		if _, err := findReplayGap(bytes.NewReader(bad), 21, true); err == nil {
			t.Fatal("invalid boundaries")
		}
	}
	for _, tc := range []struct {
		name  string
		reply [][]byte
		ok    bool
	}{
		{"valid", [][]byte{left, mid, right}, true},
		{"wrong left", [][]byte{replayWire(20, 98, 7, 1), mid, right}, false},
		{"wrong right", [][]byte{left, mid, replayWire(22, 102, 7, 1)}, false},
		{"missing", [][]byte{left, right}, false},
		{"conflict", [][]byte{left, replayWire(21, 101, 7, 1), right}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			input, out := filepath.Join(dir, "frames.raw"), filepath.Join(dir, "proof")
			if err := os.WriteFile(input, one, 0600); err != nil {
				t.Fatal(err)
			}
			a, doneA := serveReplayRange(t, 20, 22, left, mid, right)
			b, doneB := serveReplayRange(t, 20, 22, tc.reply...)
			err := fetch([]string{"-verify-range", "-primary", a, "-secondary", b, "-seq", "21", "-frames", input, "-out", out})
			if e := <-doneA; e != nil {
				t.Fatal(e)
			}
			if e := <-doneB; e != nil {
				t.Fatal(e)
			}
			if (err == nil) != tc.ok {
				t.Fatal("unexpected result", err)
			}
			if !tc.ok {
				if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("partial proof")
				}
				return
			}
			for name, want := range map[string][]byte{"before": left, "after": right, "primary": mid, "secondary": mid} {
				got, err := os.ReadFile(filepath.Join(out, name+".packet"))
				if err != nil || !bytes.Equal(got, want) {
					t.Fatal(name, err)
				}
			}
		})
	}
}

func TestRangeRejectsFutureBoundary(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CORE_SPECTRA_REPLAY_DIR", "")
	left, mid, right := replayWire(20, 99, 7, 1), replayWire(21, 100, 7, 1), replayWire(22, uint64(time.Now().Add(time.Hour).UnixNano()), 7, 1)
	dir := t.TempDir()
	input, out := filepath.Join(dir, "frames.raw"), filepath.Join(dir, "proof")
	if err := os.WriteFile(input, replayArchive(left, right), 0600); err != nil {
		t.Fatal(err)
	}
	a, one := serveReplayRange(t, 20, 22, left, mid, right)
	b, two := serveReplayRange(t, 20, 22, left, mid, right)
	err := fetch([]string{"-verify-range", "-primary", a, "-secondary", b, "-seq", "21", "-frames", input, "-out", out})
	if err == nil || <-one != nil || <-two != nil {
		t.Fatal("future boundary", err)
	}
	if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("premature proof")
	}
}

func TestAdjacentLossAcrossLines(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CORE_SPECTRA_REPLAY_DIR", "")
	a, b, c, d := replayWire(20, 99, 7, 1), replayWire(21, 100, 7, 1), replayWire(22, 101, 7, 1), replayWire(23, 103, 7, 1)
	all := replayArchive(a, d)
	size := len(all) / 4
	input := filepath.Join(t.TempDir(), "frames")
	if err := os.WriteFile(input, append(bytes.Clone(all[:size]), all[3*size:]...), 0600); err != nil {
		t.Fatal(err)
	}
	for _, second := range [][]byte{c, replayWire(22, 102, 7, 1), replayWire(22, 99, 7, 1), replayWire(22, 101, 8, 1)} {
		out := filepath.Join(t.TempDir(), "proofs")
		x, dx := serveReplayRange(t, 20, 23, a, b, c, d)
		y, dy := serveReplayRange(t, 20, 23, a, b, second, d)
		err := fetch([]string{"-frames", input, "-seq", "21", "-end-seq", "22", "-verify-range", "-primary", x, "-secondary", y, "-out", out})
		if ex, ey := <-dx, <-dy; ex != nil || ey != nil {
			t.Fatal(ex, ey)
		}
		if !bytes.Equal(second, c) {
			if _, stat := os.Stat(out); err == nil || !os.IsNotExist(stat) {
				t.Fatal("опубликован противоречивый интервал")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		for n, want := range map[string][]byte{"21": b, "22": c} {
			for _, file := range []string{"primary.packet", "secondary.packet"} {
				if got, e := os.ReadFile(filepath.Join(out, n, file)); e != nil || !bytes.Equal(got, want) {
					t.Fatal(n, file, e)
				}
			}
		}
	}
}

func TestSeparateTestGroups(t *testing.T) {
	a, b := replayWire(20, 99, 7, 1), replayWire(22, 102, 7, 1)
	data := replayArchive(a, b)
	for _, src := range []byte{81, 100} {
		for off := 0; off < len(data); off += 12 + len(a) {
			data[off] = src
		}
		for _, want := range []byte{81, 100} {
			_, err := scanGroup(bytes.NewReader(data), want, 21, 21, true, true)
			if (err == nil) != (src == want) {
				t.Fatalf("src=%d want=%d err=%v", src, want, err)
			}
		}
	}
}

func TestBatchComparesInterior(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CORE_SPECTRA_REPLAY_DIR", "")
	a, b, c, d, e := replayWire(20, 99, 7, 1), replayWire(21, 100, 7, 1), replayWire(22, 101, 7, 1), replayWire(23, 103, 7, 1), replayWire(24, 104, 7, 1)
	left, right := replayArchive(a, c), replayArchive(c, e)
	input := filepath.Join(t.TempDir(), "frames")
	if err := os.WriteFile(input, append(left, right[len(right)/2:]...), 0600); err != nil {
		t.Fatal(err)
	}
	for _, center := range [][]byte{c, replayWire(22, 102, 7, 1)} {
		out := filepath.Join(t.TempDir(), "proofs")
		x, dx := serveReplayRange(t, 20, 24, a, b, center, d, e)
		y, dy := serveReplayRange(t, 20, 24, a, b, center, d, e)
		err := fetch([]string{"-frames", input, "-seq", "21", "-end-seq", "23", "-batch", "-verify-range", "-primary", x, "-secondary", y, "-out", out})
		if ex, ey := <-dx, <-dy; ex != nil || ey != nil {
			t.Fatal(ex, ey)
		}
		dirs, stat := os.ReadDir(out)
		if bytes.Equal(center, c) {
			if err != nil || stat != nil || len(dirs) != 2 || dirs[0].Name() != "21" || dirs[1].Name() != "23" {
				t.Fatal(dirs, err, stat)
			}
		} else if err == nil || !os.IsNotExist(stat) {
			t.Fatal("не подтверждено UDP")
		}
	}
}

func TestReplayPrefix(t *testing.T) {
	a := replayWire(8, 101, simba.NullUint32, 1)
	b := replayWire(9, 112, simba.NullUint32, 1)
	g := replayGap{seq: 8, end: 8, session: 11, to: 112, snapshot: 110, boundaries: [2][]byte{nil, b}}
	if v, e := g.checkPrefix([][]byte{a, b}); e != nil || len(v) != 2 {
		t.Fatal(v, e)
	}
	for _, at := range []int{0, 4, 6, 8, 16, 24, 28, 30, 32, 34} {
		bad := bytes.Clone(a)
		bad[at] ^= 128
		if _, e := g.checkPrefix([][]byte{bad, b}); e == nil {
			t.Error(at)
		}
	}
	if _, e := g.checkPrefix([][]byte{a, a}); e == nil {
		t.Fatal("нет правой границы")
	}
	g.snapshot = 99
	if _, e := g.checkPrefix([][]byte{a, b}); e == nil {
		t.Fatal("граница после снимка")
	}
}

func TestBRPrefix(t *testing.T) {
	path := os.Getenv("SPECTRA_BR_20261216_t0")
	if path == "" {
		t.Skip("нет архива BR")
	}
	f, e := os.Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	g, e := scanPrefix(f, 100, 5323998, 2632390, 2632392)
	if e != nil || g.session != 11706 || g.to != 1797435956222208900 || g.snapshot != 1797436050517692529 {
		t.Fatal(g, e)
	}
}

func TestBRPrefixProof(t *testing.T) {
	dir := os.Getenv("SPECTRA_BR_PREFIX_20261216")
	if dir == "" {
		t.Skip("нет архива Replay")
	}
	f, e := os.Open(filepath.Join(dir, "window.frames"))
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	report := surveyReport{Instruments: map[int32]*candidate{}}
	if e = report.scan(f, 100); e != nil {
		t.Fatal(e)
	}
	proof := filepath.Join(dir, "prefix")
	packets, e := report.loadPrefix(proof)
	if e != nil {
		t.Fatal(e)
	}
	if report.First != 2632393 || len(packets) != len(report.inc)+3 || report.inc[2632390] != nil {
		t.Fatal("исходный UDP изменён")
	}
	row := report.Instruments[5323998]
	snapshot := report.snaps[0][row.ID]
	if got := checkBook(row, snapshot, packets, report.Last); got != "no_two_sides" {
		t.Fatal(got)
	}
	broken := filepath.Join(t.TempDir(), "proof")
	if e = os.CopyFS(broken, os.DirFS(proof)); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(broken, "2632393", "secondary.packet"), packets[2632392], 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = report.loadPrefix(broken); e == nil {
		t.Fatal("подмена правой границы")
	}
}
