package astsfast

import (
	"encoding/binary"
	"os"
	"strings"
	"testing"
)

// Шаблон 2108 с обязательными полями 34 и 52.
func heartbeat(seq uint32, sent uint64) []byte {
	b := binary.LittleEndian.AppendUint32(nil, seq)
	b = append(b, 0xc0, 16, 0xbc)
	for _, n := range []uint64{uint64(seq), sent} {
		digits := [10]byte{}
		i := len(digits) - 1
		digits[i] = byte(n&127) | 128
		for n >>= 7; n > 0; n >>= 7 {
			i--
			digits[i] = byte(n & 127)
		}
		b = append(b, digits[i:]...)
	}
	return b
}

var (
	updateA   = [4]byte{239, 195, 1, 1}
	updateB   = [4]byte{239, 195, 1, 129}
	snapshotA = [4]byte{239, 195, 1, 2}
	snapshotB = [4]byte{239, 195, 1, 130}
)

func TestLinesMerge(t *testing.T) {
	l, err := NewLines("currency", &Review{Board: "CETS", Symbol: "GLDRUB_TOM"})
	if err != nil {
		t.Fatal(err)
	}
	// Совпадающий номер другого потока и новая единица OLS независимы.
	for i, p := range []struct {
		ip    [4]byte
		port  uint16
		seq   uint32
		stamp uint64
	}{
		{updateA, 18001, 3, 13}, {updateB, 19001, 2, 12}, {updateB, 19001, 3, 13},
		{updateB, 19001, 3, 13}, {updateA, 18001, 1, 11},
		{snapshotA, 18002, 1, 11}, {snapshotB, 19002, 1, 11},
		{snapshotB, 19002, 1, 17}, {snapshotA, 18002, 2, 14},
		{snapshotB, 19002, 2, 14}, {snapshotA, 18002, 1, 17},
		{[4]byte{239, 195, 2, 1}, 18001, 4, 18}, {updateA, 19001, 5, 19},
	} {
		raw := heartbeat(p.seq, p.stamp)
		if err := l.Feed(p.ip, p.port, uint64(i+1), raw); err != nil {
			t.Fatal(err)
		}
		clear(raw) // Reader.Next переиспользует память.
	}
	for l.queue.Len() > 0 {
		if err := l.emit(); err != nil {
			t.Fatal(err)
		}
	}
	if !l.CompletePair() || l.Heartbeats != 6 || l.Updates.OnlyA != 1 || l.Updates.OnlyB != 1 || l.Updates.Both != 1 || l.Updates.Repeats != 1 || l.Snapshots.Restarts != 1 || l.Snapshots.Both != 3 {
		t.Fatal(l.LineReport)
	}
}

func TestLinesPublishedFrames(t *testing.T) {
	for _, tc := range []struct {
		market, file, board, symbol string
		ipA, ipB                    [4]byte
		port                        uint16
		count                       int
	}{
		{"currency", "30956", "CETS", "GLDRUB_TOM", updateA, updateB, 18001, 2},
		{"equity", "31", "TQBR", "MGNT", [4]byte{239, 195, 1, 41}, [4]byte{239, 195, 1, 169}, 18041, 1},
	} {
		r := Review{Board: tc.board, Symbol: tc.symbol}
		l, err := NewLines(tc.market, &r)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile("testdata/" + tc.file + ".udp")
		if err != nil {
			t.Fatal(err)
		}
		if err = l.Feed(tc.ipB, tc.port+1000, 1, raw); err != nil {
			t.Fatal(err)
		}
		if err = l.Feed(tc.ipA, tc.port, 2, raw); err != nil {
			t.Fatal(err)
		}
		if err = l.emit(); err != nil {
			t.Fatal(err)
		}
		if l.Updates.Both != 1 || r.Tail() != tc.count || r.Duplicates != 0 || l.CompletePair() {
			t.Fatal(l.LineReport, r.Tail())
		}
	}
}

func TestLinesRejectConflicts(t *testing.T) {
	l, _ := NewLines("currency", &Review{})
	if err := l.Feed(updateA, 18001, 1, heartbeat(1, 1)); err != nil {
		t.Fatal(err)
	}
	if err := l.Feed(updateB, 19001, 2, heartbeat(1, 2)); err == nil || !strings.Contains(err.Error(), "разные данные") {
		t.Fatal(err)
	}
	for _, raw := range [][]byte{heartbeat(0, 1), heartbeat(1, 0), append(heartbeat(2, 2), 128), heartbeat(2, 2)[:8]} {
		if _, err := Decode(raw); err == nil {
			t.Fatal("неверный heartbeat")
		}
	}
}

func TestLinesGapAndLateCopy(t *testing.T) {
	l, _ := NewLines("currency", &Review{})
	for n := uint32(1); n <= MaxPending+5; n++ {
		if n == 3 {
			continue
		}
		if err := l.Feed(updateA, 18001, uint64(n), heartbeat(n, uint64(n))); err != nil {
			t.Fatal(err)
		}
		if len(l.pending) > MaxPending {
			t.Fatal("переполнение")
		}
	}
	if l.Updates.FirstMissing != 3 || l.Updates.Missing != 1 || l.CompletePair() {
		t.Fatal(l.LineReport)
	}
	if err := l.Feed(updateB, 19001, 400, heartbeat(1, 1)); err == nil || !strings.Contains(err.Error(), "за пределами окна") {
		t.Fatal(err)
	}
}

func TestGapRecovery(t *testing.T) {
	initial := snap(0, Entry{Kind: "J"})
	add := row(1, "0", 0, 10)
	changed := row(2, "0", 1, 5)
	next := row(3, "0", 1, 4)
	for _, tc := range []struct {
		name    string
		gap     uint32
		recover bool
		want    string
	}{
		{"default", 101, false, "пропуск RptSeq 1"},
		{"unrelated", 103, true, "пропуск RptSeq 1"},
		{"before snapshot", 99, true, "пропуск RptSeq 1"},
		{"recover", 101, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := Review{Board: "CETS", Symbol: "GLDRUB_TOM", AllowRecovery: tc.recover}
			if err := r.Feed(initial); err != nil {
				t.Fatal(err)
			}
			if err := r.noteGap(tc.gap, tc.gap); err != nil {
				t.Fatal(err)
			}
			if err := r.Feed(Message{Entries: []Entry{changed}}); err != nil {
				t.Fatal(err)
			}
			err := r.Feed(snap(2, changed))
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatal(err)
				}
				return
			}
			if err != nil || r.Finish() == nil || r.Matched != 0 || r.Applied != 0 {
				t.Fatal(err, r)
			}
			if err := r.Feed(Message{Entries: []Entry{next}}); err != nil {
				t.Fatal(err)
			}
			if err := r.Feed(snap(3, next)); err != nil {
				t.Fatal(err)
			}
			if err := r.Finish(); err != nil || r.RecoveredAt != 2 || r.FirstLostReport != 1 || r.Recoveries != 1 || r.Applied != 1 || r.Matched != 1 || r.SkippedReports != 2 || r.Orders != 1 {
				t.Fatal(err, r)
			}
		})
	}
	t.Run("second gap not explained", func(t *testing.T) {
		r := Review{Board: "CETS", Symbol: "GLDRUB_TOM", AllowRecovery: true}
		for _, m := range []Message{initial, {Entries: []Entry{changed}}} {
			if err := r.Feed(m); err != nil {
				t.Fatal(err)
			}
		}
		if err := r.noteGap(101, 101); err != nil {
			t.Fatal(err)
		}
		if err := r.Feed(snap(3, next)); err == nil {
			t.Fatal("принят второй пропуск без основания")
		}
	})
	t.Run("mismatch not recoverable", func(t *testing.T) {
		r := Review{Board: "CETS", Symbol: "GLDRUB_TOM", AllowRecovery: true}
		if err := r.Feed(initial); err != nil {
			t.Fatal(err)
		}
		add.Sequence = 102
		if err := r.Feed(Message{Entries: []Entry{add}}); err != nil {
			t.Fatal(err)
		}
		if err := r.noteGap(101, 101); err != nil {
			t.Fatal(err)
		}
		bad := snap(1, changed)
		bad.Watermark = 102
		if err := r.Feed(bad); err == nil || !strings.Contains(err.Error(), "расхождение") {
			t.Fatal(err)
		}
	})
}
