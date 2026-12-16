package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/tonymontanov/go-moex/internal/simba"
)

// У начала окна нет левого соседа UDP. Требуем одинаковые полные снимки,
// справочник той же сессии и первый пакет обеих линий. Правый сосед
// входит в оба ответа Replay и сверяется с UDP до сохранения доказательств.
func scanPrefix(r io.Reader, base byte, id int32, first, last uint32) (replayGap, error) {
	var empty replayGap
	bad := errors.New("нет согласованного начала окна SIMBA")
	s := surveyReport{Instruments: map[int32]*candidate{}}
	if e := s.scan(r, base); e != nil {
		return empty, e
	}
	c := s.Instruments[id]
	a, b := s.snaps[0][id], s.snaps[1][id]
	if s.First != last+1 || s.seen[s.First] != 3 || c == nil || c.Definitions[0] == 0 || c.Definitions[1] == 0 || !c.agreeTerms() || a.watermark != first || b.watermark != first || len(a.parts) == 0 || len(a.parts) != len(b.parts) {
		return empty, bad
	}
	for i, v := range a.parts {
		if !bytes.Equal(v, b.parts[i]) {
			return empty, bad
		}
	}
	stamp, e := prefixStamp(s.inc[s.First], s.First, s.Session)
	if e != nil {
		return empty, e
	}
	at := binary.LittleEndian.Uint64(a.parts[0][8:])
	if at == 0 || at > math.MaxInt64 {
		return empty, bad
	}
	return replayGap{seq: first, end: last, session: s.Session, to: stamp, boundaries: [2][]byte{nil, s.inc[s.First]}, snapshot: at}, nil
}

// NULL допустим только у точного служебного heartbeat при независимо
// установленном номере сессии. Обычная проверка разрыва не меняется.
func prefixStamp(raw []byte, seq, session uint32) (uint64, error) {
	le := binary.LittleEndian
	if session != 0 && session != simba.NullUint32 {
		if len(raw) == 36 && le.Uint32(raw) == seq && le.Uint16(raw[4:]) == 36 && le.Uint16(raw[6:]) == 9 && le.Uint64(raw[16:]) == 0 && le.Uint32(raw[24:]) == simba.NullUint32 && le.Uint16(raw[28:]) == 0 && le.Uint16(raw[30:]) == 1 && le.Uint16(raw[32:]) == simba.SchemaID && le.Uint16(raw[34:]) == simba.SchemaVersion10 {
			if t := le.Uint64(raw[8:]); t > 0 && t <= math.MaxInt64 {
				return t, nil
			}
		}
		if sid, t, e := orderLogIdentity(raw, seq); e == nil && sid == session {
			return t, nil
		}
	}
	return 0, errors.New("неверный пакет начала окна")
}

func (gap replayGap) checkPrefix(packets [][]byte) ([][]byte, error) {
	if len(packets) != int(gap.end-gap.seq)+2 || !bytes.Equal(packets[len(packets)-1], gap.boundaries[1]) {
		return nil, errors.New("правая граница Replay расходится с UDP")
	}
	var prev uint64
	for i, p := range packets {
		t, e := prefixStamp(p, gap.seq+uint32(i), gap.session)
		if e != nil || t < prev || t > gap.to || i == 0 && (t > gap.snapshot || p[6]&1 == 0) {
			return nil, errors.New("не подтверждена граница транзакции или порядок Replay")
		}
		prev = t
	}
	return packets, nil
}

// Не меняем счётчики или границы исходного UDP. Проверяем дату, принадлежность
// всех номеров одному запросу и правую границу при каждом воспроизведении.
func (s *surveyReport) loadPrefix(dir string) (map[uint32][]byte, error) {
	entries, e := os.ReadDir(dir)
	bad := errors.New("неверное доказательство начала окна")
	if e != nil || len(entries) < 2 || len(entries) > 65 || s.seen[s.First] != 3 || s.First <= uint32(len(entries)) {
		return nil, bad
	}
	first := s.First - uint32(len(entries)) + 1
	var packets [][]byte
	var at time.Time
	for n := first; n <= s.First; n++ {
		root := filepath.Join(dir, strconv.FormatUint(uint64(n), 10))
		a, e1 := os.ReadFile(filepath.Join(root, "primary.packet"))
		b, e2 := os.ReadFile(filepath.Join(root, "secondary.packet"))
		stamp, e3 := os.ReadFile(filepath.Join(root, "verified-at"))
		t, e4 := time.Parse(time.RFC3339Nano, string(bytes.TrimSpace(stamp)))
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil || !bytes.Equal(a, b) || !at.IsZero() && !at.Equal(t) || t.After(time.Now()) || t.UnixNano() < int64(s.EndNS) {
			return nil, bad
		}
		packets = append(packets, a)
		at = t
	}
	for id, a := range s.snaps[0] {
		b := s.snaps[1][id]
		c := s.Instruments[id]
		if a.watermark != first || len(a.parts) == 0 || len(a.parts) != len(b.parts) || c == nil || c.Definitions[0] == 0 || c.Definitions[1] == 0 || !c.agreeTerms() {
			continue
		}
		same := true
		for i, v := range a.parts {
			if !bytes.Equal(v, b.parts[i]) {
				same = false
			}
		}
		if !same {
			continue
		}
		g := replayGap{seq: first, end: s.First - 1, session: s.Session, to: binary.LittleEndian.Uint64(s.inc[s.First][8:]), boundaries: [2][]byte{nil, s.inc[s.First]}, snapshot: binary.LittleEndian.Uint64(a.parts[0][8:])}
		if _, err := g.checkPrefix(packets); err != nil {
			return nil, err
		}
		out := make(map[uint32][]byte, len(s.inc)+len(entries))
		for k, v := range s.inc {
			out[k] = v
		}
		for i, v := range packets[:len(packets)-1] {
			out[first+uint32(i)] = v
		}
		return out, nil
	}
	return nil, bad
}
