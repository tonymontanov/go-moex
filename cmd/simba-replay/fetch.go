package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"time"

	"github.com/tonymontanov/go-moex/forts"
	"github.com/tonymontanov/go-moex/internal/simba"
)

// Границы пропуска в публичном архиве SPECTRA Т1, ORDERS-LOG A/B.
type replayGap struct {
	snapshot          uint64
	seq, end, session uint32
	to                uint64
	boundaries        [2][]byte
}

func fetch(args []string) error {
	flags := flag.NewFlagSet("fetch", flag.ContinueOnError)
	prefix := flags.Int64("prefix-instrument", 0, "восстановить начало от полного снимка SecurityID до первой пары UDP")
	t0 := flags.Bool("t0", false, "группы 100–103 Т0 и два фиксированных сервера через moex-t1")
	batch := flags.Bool("batch", false, "сверить также все имеющиеся UDP внутри интервала, сохранить только пропуски")
	verifyRange := flags.Bool("verify-range", false, "запросить также обоих соседей и сверить с UDP")
	frames := flags.String("frames", "", "публичный frames.raw с исходными пакетами A/B")
	seq := flags.Uint64("seq", 0, "первый пропущенный номер ORDERS-LOG Incremental")
	end := flags.Uint64("end-seq", 0, "последний номер интервала включительно, с -verify-range и выводом по подкаталогам")
	primary := flags.String("primary", "", "IP:порт первого ORDERS-LOG Historical Replay или его проброса")
	secondary := flags.String("secondary", "", "IP:порт второго ORDERS-LOG Historical Replay или его проброса")
	out := flags.String("out", "", "новый каталог доказательств")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *seq <= 1 || *seq >= math.MaxUint32 || *out == "" || *frames == "" {
		return errors.New("нужны frames, seq с двумя соседями, два endpoint и новый каталог out")
	}
	group := byte(81)
	var dial *net.Dialer
	if *t0 {
		if *primary != "" || *secondary != "" || !*verifyRange {
			return errors.New("Т0 требует фиксированные адреса и проверку соседей")
		}
		group = 100
		*primary, *secondary = "91.203.253.250:7029", "91.203.255.250:7029"
		var err error
		dial, err = t0Dialer()
		if err != nil {
			return err
		}
	}
	a, err := netip.ParseAddrPort(*primary)
	if err != nil || a.Port() == 0 {
		return errors.New("некорректный primary")
	}
	b, err := netip.ParseAddrPort(*secondary)
	if err != nil || b.Port() == 0 || (a.Addr().Unmap() == b.Addr().Unmap() && a.Port() == b.Port()) {
		return errors.New("требуется отдельный secondary")
	}
	if _, err := os.Lstat(*out); !errors.Is(err, os.ErrNotExist) {
		return errors.New("out должен указывать на новый каталог")
	}
	f, err := os.Open(*frames)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() > 1<<30 {
		return errors.New("ожидался обычный архив размером до 1 ГиБ")
	}
	ranged := *end != 0
	if !ranged {
		*end = *seq
	}
	limit := uint64(forts.MaxSIMBAGap)
	if *batch {
		limit = 500000
	}
	if *end < *seq || *end >= math.MaxUint32 || *end-*seq >= limit || ranged && !*verifyRange {
		return errors.New("интервал требует -verify-range, для нескольких разрывов нужен -batch")
	}
	var inside map[uint32][]byte
	if *batch {
		if !ranged || !*verifyRange {
			return errors.New("batch требует проверяемый диапазон")
		}
		inside = make(map[uint32][]byte)
	}
	var gap replayGap
	if *prefix != 0 {
		if *prefix < 1 || *prefix > math.MaxInt32 || !ranged || !*verifyRange || *batch {
			return errors.New("начало требует SecurityID и проверяемый интервал")
		}
		gap, err = scanPrefix(bufio.NewReader(f), group, int32(*prefix), uint32(*seq), uint32(*end))
	} else {
		gap, err = scanBatch(bufio.NewReader(f), group, uint32(*seq), uint32(*end), *verifyRange, ranged, inside)
	}
	if err != nil {
		return err
	}

	budget := os.Getenv("CORE_SPECTRA_REPLAY_DIR")
	if budget == "" {
		home, e := os.UserHomeDir()
		if e != nil {
			return e
		}
		budget = filepath.Join(home, ".local", "state", "sleipnir-simba-budget")
		if e = os.MkdirAll(budget, 0700); e != nil {
			return e
		}
	}
	source := forts.NewSIMBAReplay(a, b, dial, budget)
	pair, err := gap.fetchFrom(context.Background(), source, *verifyRange, inside)
	if err != nil {
		return err
	}
	p, q := pair[0], pair[1]
	now := time.Now().UTC()
	if now.UnixNano() < int64(binary.LittleEndian.Uint64(p[len(p)-1][8:])) || now.UnixNano() < int64(gap.to) {
		return errors.New("время подтверждения раньше времени пакета")
	}

	stage, err := os.MkdirTemp(filepath.Dir(*out), ".simba-replay-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	for i, packet := range p {
		if inside[gap.seq+uint32(i)] != nil {
			continue
		}
		dir := stage
		if ranged {
			dir = filepath.Join(stage, fmt.Sprint(gap.seq+uint32(i)))
			if err := os.Mkdir(dir, 0700); err != nil {
				return err
			}
		}
		files := map[string][]byte{"primary.packet": packet, "secondary.packet": q[i], "verified-at": []byte(now.Format(time.RFC3339Nano) + "\n")}
		if *verifyRange && !ranged {
			files["before.packet"] = gap.boundaries[0]
			files["after.packet"] = gap.boundaries[1]
		}
		for name, data := range files {
			if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
				return err
			}
		}
	}
	return os.Rename(stage, *out)
}

func (gap replayGap) fetchFrom(ctx context.Context, source forts.SIMBAReplay, verifyRange bool, inside map[uint32][]byte) ([2][][]byte, error) {
	if verifyRange && gap.snapshot == 0 {
		return source.Repair(ctx, gap.session, gap.boundaries[0], gap.boundaries[1], inside)
	}
	last := gap.end
	if gap.snapshot != 0 {
		last++
	}
	pair, err := source.Range(ctx, gap.seq, last)
	if err != nil {
		return [2][][]byte{}, err
	}
	if gap.snapshot != 0 {
		_, err = gap.checkPrefix(pair[0])
	} else {
		err = forts.VerifySIMBAInterior(gap.session, gap.boundaries[0], gap.boundaries[1], nil, pair)
	}
	if err != nil {
		return [2][][]byte{}, err
	}
	return pair, nil
}

func findReplayGap(r io.Reader, seq uint32, verifyRange bool) (replayGap, error) {
	return scanReplayGap(r, seq, seq, verifyRange, false)
}

func scanReplayGap(r io.Reader, seq, end uint32, verifyRange, ranged bool) (replayGap, error) {
	return scanGroup(r, 81, seq, end, verifyRange, ranged)
}
func scanGroup(r io.Reader, group byte, seq, end uint32, verifyRange, ranged bool) (replayGap, error) {
	return scanBatch(r, group, seq, end, verifyRange, ranged, nil)
}
func scanBatch(r io.Reader, group byte, seq, end uint32, verifyRange, ranged bool, inside map[uint32][]byte) (replayGap, error) {
	// Запись t1-simba-capture: group uint8, leg byte, size uint16 LE, received_ns uint64 LE.
	var header [12]byte
	buf := make([]byte, math.MaxUint16)
	var neighbors [2][2][]byte
	var last [2]uint32
	for {
		_, err := io.ReadFull(r, header[:])
		if err == io.EOF {
			break
		}
		if err != nil {
			return replayGap{}, err
		}
		n := binary.LittleEndian.Uint16(header[2:4])
		leg := int(header[1]) - 'A'
		if leg < 0 || leg > 1 || n < 24 || header[0] < group || header[0] > group+3 {
			return replayGap{}, errors.New("повреждён заголовок архивной записи")
		}
		packet := buf[:n]
		if _, err := io.ReadFull(r, packet); err != nil {
			return replayGap{}, err
		}
		if header[0] != group {
			continue
		}
		num := binary.LittleEndian.Uint32(packet)
		switch {
		case num > seq && num < end && inside != nil:
			if old := inside[num]; old != nil && !bytes.Equal(old, packet) {
				return replayGap{}, errors.New("расхождение UDP внутри интервала")
			}
			inside[num] = bytes.Clone(packet)
			continue
		case num >= seq && num <= end:
			return replayGap{}, fmt.Errorf("пакет %d уже есть в архиве", num)
		case num == seq-1 || num == end+1:
			index := 0
			if num == end+1 {
				if last[leg] != seq-1 && (!verifyRange || neighbors[leg][0] != nil || last[leg] >= seq-1) {
					return replayGap{}, errors.New("пропуск не ограничен соседними номерами")
				}
				index = 1
			}
			if neighbors[leg][index] != nil || (index == 0 && neighbors[leg][1] != nil) {
				return replayGap{}, errors.New("неоднозначный номер соседа")
			}
			neighbors[leg][index] = bytes.Clone(packet)
		}
		last[leg] = num
	}
	// В режиме интервала оба сервера подтверждают обе границы,
	// даже если разные линии потеряли разных соседей.
	selected := neighbors[0]

	if ranged {
		for i := range selected {
			if selected[i] == nil {
				selected[i] = neighbors[1][i]
			}
		}
	} else if verifyRange && (selected[0] == nil || selected[1] == nil) {
		selected = neighbors[1]
	}
	if selected[0] == nil || selected[1] == nil {
		return replayGap{}, errors.New("нет полной пары соседей в UDP")
	}
	for _, pair := range neighbors {
		for i, p := range pair {
			if verifyRange && p == nil {
				continue
			}
			if !bytes.Equal(selected[i], p) {
				return replayGap{}, errors.New("нет совпадающих соседей на линиях A/B")
			}
		}
	}

	var stamps [2]uint64
	var session uint32
	for i, num := range []uint32{seq - 1, end + 1} {
		raw := selected[i]
		sid, stamp, err := orderLogIdentity(raw, num)
		if err != nil {
			return replayGap{}, err
		}
		if i == 1 && (session != sid || stamps[0] > stamp) {
			return replayGap{}, errors.New("соседи относятся к разным сессиям или время убывает")
		}
		session, stamps[i] = sid, stamp
	}
	return replayGap{seq: seq, end: end, session: session, to: stamps[1], boundaries: selected}, nil
}

func orderLogIdentity(raw []byte, seq uint32) (uint32, uint64, error) {
	return simba.OrderLogIdentity(raw, seq)
}
