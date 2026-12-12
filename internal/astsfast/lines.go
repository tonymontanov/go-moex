package astsfast

import (
	"bytes"
	"container/heap"
	"errors"
	"fmt"
)

// MaxPending ограничивает перестановку по числу уникальных сообщений в
// объединённой записи. Это параметр офлайн-проверки, не таймаут живой книги.
const MaxPending = 256

type LineStats struct {
	OnlyA, OnlyB, Both, Repeats uint64
	Missing                     uint64
	FirstMissing                uint32
	Restarts                    uint64
	last                        uint32
}

type LineReport struct {
	Updates, Snapshots LineStats
	Heartbeats         uint64
}

type packetKey struct {
	snapshot bool
	seq      uint32
	// Номер снимка повторяется в каждом цикле OLS.
	stamp uint64
}

type packet struct {
	key   packetKey
	msg   Message
	raw   []byte
	lines byte
	frame uint64
}

type packets []*packet

func (q packets) Len() int      { return len(q) }
func (q packets) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q packets) Less(i, j int) bool {
	a, b := q[i], q[j]
	if a.msg.SendingTime != b.msg.SendingTime {
		return a.msg.SendingTime < b.msg.SendingTime
	}
	if a.key.snapshot != b.key.snapshot {
		return !a.key.snapshot
	}
	return a.key.seq < b.key.seq
}
func (q *packets) Push(x any) { *q = append(*q, x.(*packet)) }
func (q *packets) Pop() any {
	a := *q
	i := len(a) - 1
	p := a[i]
	a[i] = nil
	*q = a[:i]
	return p
}

// Lines собирает одну запись двух пар линий Production2. У потока
// обновлений и потока снимков собственные номера, включая heartbeat.
// После любой ошибки обработку записи следует прекратить.
type Lines struct {
	LineReport
	book             *Review
	update, snapshot uint32
	port             uint16
	pending          map[packetKey]*packet
	queue            packets
	lastTime         uint64
}

func NewLines(market string, book *Review) (*Lines, error) {
	if book == nil {
		return nil, errors.New("нужна книга для сверки")
	}
	l := &Lines{book: book, pending: make(map[packetKey]*packet)}
	switch market {
	case "equity":
		l.port, l.update, l.snapshot = 18041, EquityUpdate, EquitySnapshot
	case "currency":
		l.port, l.update, l.snapshot = 18001, CurrencyUpdate, CurrencySnapshot
	default:
		return nil, errors.New("требуется -market equity или currency")
	}
	return l, nil
}

func (l *Lines) Feed(ip [4]byte, port uint16, frame uint64, raw []byte) error {
	line := byte(1)
	offset := uint16(0)
	if port == l.port+1000 || port == l.port+1001 {
		line, offset = 2, 128
		port -= 1000
	}
	if (port != l.port && port != l.port+1) || ip != [4]byte{239, 195, 1, byte(port - 18000 + offset)} {
		return nil
	}
	m, err := Decode(raw)
	if err != nil {
		return fmt.Errorf("кадр %d: %w", frame, err)
	}
	snapshot := port == l.port+1
	if m.Template != Heartbeat && ((snapshot && m.Template != l.snapshot) || (!snapshot && m.Template != l.update)) {
		return fmt.Errorf("кадр %d: неожиданный шаблон %d", frame, m.Template)
	}
	key := packetKey{snapshot: snapshot, seq: m.Sequence}
	if snapshot {
		key.stamp = m.SendingTime
	}
	if prev := l.pending[key]; prev != nil {
		if !bytes.Equal(raw, prev.raw) {
			return fmt.Errorf("пакет %d: разные данные в кадрах %d и %d", key.seq, prev.frame, frame)
		}
		if prev.lines&line != 0 {
			l.stats(snapshot).Repeats++
		}
		prev.lines |= line
		return nil
	}
	p := &packet{key: key, raw: bytes.Clone(raw), msg: m, lines: line, frame: frame}
	l.pending[key] = p
	heap.Push(&l.queue, p)
	if l.queue.Len() > MaxPending {
		return l.emit()
	}
	return nil
}
func (l *Lines) stats(snapshot bool) *LineStats {
	if snapshot {
		return &l.Snapshots
	}
	return &l.Updates
}

func (l *Lines) emit() error {
	p := heap.Pop(&l.queue).(*packet)
	delete(l.pending, p.key)
	m := p.msg
	if m.SendingTime < l.lastTime {
		return fmt.Errorf("кадр %d: пакет %d за пределами окна перестановки", p.frame, m.Sequence)
	}
	l.lastTime = m.SendingTime
	s := l.stats(p.key.snapshot)
	switch p.lines {
	case 1:
		s.OnlyA++
	case 2:
		s.OnlyB++
	case 3:
		s.Both++
	}
	switch {
	case s.last == 0:
	case p.key.snapshot && m.Sequence == 1 && s.last > 1:
		s.Restarts++
	case m.Sequence <= s.last:
		return fmt.Errorf("кадр %d: обратный переход %d → %d", p.frame, s.last, m.Sequence)
	case m.Sequence > s.last+1:
		if s.FirstMissing == 0 {
			s.FirstMissing = s.last + 1
		}
		s.Missing += uint64(m.Sequence - s.last - 1)
		if !p.key.snapshot {
			if err := l.book.noteGap(s.last+1, m.Sequence-1); err != nil {
				return err
			}
		}
	}
	s.last = m.Sequence
	if m.Template == Heartbeat {
		l.Heartbeats++
		return nil
	}
	if err := l.book.Feed(m); err != nil {
		return fmt.Errorf("кадр %d: %w", p.frame, err)
	}
	return nil
}

func (l *Lines) Finish() error {
	for l.queue.Len() > 0 {
		if err := l.emit(); err != nil {
			return err
		}
	}
	return l.book.Finish()
}

func (r LineReport) CompletePair() bool {
	return r.Updates.Both > 0 && r.Snapshots.Both > 0 && r.Updates.Missing == 0 && r.Snapshots.Missing == 0
}
