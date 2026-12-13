package astsfast

import (
	"bytes"
	"container/heap"
	"errors"
	"fmt"
	"time"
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

type feed uint16

const (
	updates     feed = 0
	snapshots   feed = 1
	definitions feed = 8
	statuses    feed = 9
)

func (f feed) cyclic() bool { return f == snapshots || f == definitions }

type packetKey struct {
	feed feed
	seq  uint32
	// Номера OLS и IDF повторяются в каждом цикле.
	stamp uint64
}

type packet struct {
	key      packetKey
	msg      Message
	raw      []byte
	lines    byte
	frame    uint64
	received time.Time
}

type packets []*packet

func (q packets) Len() int      { return len(q) }
func (q packets) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q packets) Less(i, j int) bool {
	a, b := q[i], q[j]
	if a.msg.SendingTime != b.msg.SendingTime {
		return a.msg.SendingTime < b.msg.SendingTime
	}
	if a.key.feed != b.key.feed {
		return a.key.feed < b.key.feed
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

// Lines объединяет линии Production2 в одном PCAP. У потока
// обновлений и потока снимков собственные номера, включая heartbeat.
// После любой ошибки обработку записи следует прекратить.
type Lines struct {
	stream    *Stream
	Audit     *ReportAudit
	Reference *Reference
	LineReport
	marketName       string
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
		l.marketName = "MOEX Stock Market"
		l.port, l.update, l.snapshot = 18041, EquityUpdate, EquitySnapshot
	case "currency":
		l.marketName = "MOEX FX Market"
		l.port, l.update, l.snapshot = 18001, CurrencyUpdate, CurrencySnapshot
	default:
		return nil, errors.New("требуется -market equity или currency")
	}
	return l, nil
}

func (l *Lines) Feed(ip [4]byte, port uint16, frame uint64, raw []byte) error {
	line := byte(1)
	offset := uint16(0)
	if port >= 19000 && port < 20000 {
		line, offset = 2, 128
		port -= 1000
	}
	channel := feed(port - l.port)
	switch channel {
	case updates, snapshots:
	case definitions, statuses:
		if l.Reference == nil {
			return nil
		}
	default:
		return nil
	}
	if ip != [4]byte{239, 195, 1, byte(port - 18000 + offset)} {
		return nil
	}
	if l.stream != nil {
		l.stream.metrics.packets[channel][line-1].Inc()
	}
	m, err := Decode(raw)
	if err != nil {
		return fmt.Errorf("кадр %d: %w", frame, err)
	}
	if m.Template != Heartbeat {
		valid := channel == updates && m.Template == l.update ||
			channel == snapshots && m.Template == l.snapshot ||
			channel == definitions && m.Template == SecurityDefinition ||
			channel == statuses && (m.Template == SecurityStatus || m.Template == SessionStatus)
		if !valid {
			return fmt.Errorf("кадр %d: неожиданный шаблон %d", frame, m.Template)
		}
	}
	key := packetKey{feed: channel, seq: m.Sequence}
	if channel.cyclic() {
		key.stamp = m.SendingTime
	}
	if l.stream != nil {
		if done, err := l.stream.accept(key, line, m.SendingTime, raw); done || err != nil {
			return err
		}
	}
	if prev := l.pending[key]; prev != nil {
		if !bytes.Equal(raw, prev.raw) {
			return fmt.Errorf("пакет %d: разные данные в кадрах %d и %d", key.seq, prev.frame, frame)
		}
		if prev.lines&line != 0 {
			l.stats(channel).Repeats++
		}
		prev.lines |= line
		return nil
	}
	p := &packet{key: key, raw: bytes.Clone(raw), msg: m, lines: line, frame: frame}
	if l.stream != nil {
		p.received = l.stream.received
	}
	l.pending[key] = p
	heap.Push(&l.queue, p)
	if l.stream != nil {
		l.stream.queuedBytes += len(raw)
		if l.queue.Len() > 16384 || l.stream.queuedBytes > 8<<20 {
			return errors.New("переполнение окна перестановки FAST")
		}
	} else if l.queue.Len() > MaxPending {
		return l.emit()
	}
	return nil
}

func (l *Lines) stats(channel feed) *LineStats {
	switch channel {
	case definitions:
		return &l.Reference.Definitions
	case statuses:
		return &l.Reference.Statuses
	case snapshots:
		return &l.Snapshots
	default:
		return &l.Updates
	}
}

func (l *Lines) emit() error {
	p := heap.Pop(&l.queue).(*packet)
	delete(l.pending, p.key)
	m := p.msg
	if m.SendingTime < l.lastTime {
		return fmt.Errorf("кадр %d: пакет %d за пределами окна перестановки", p.frame, m.Sequence)
	}
	l.lastTime = m.SendingTime
	if l.stream != nil {
		l.stream.remember(p)
	}
	s := l.stats(p.key.feed)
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
	case p.key.feed.cyclic() && m.Sequence == 1 && s.last > 1:
		s.Restarts++
	case m.Sequence <= s.last:
		return fmt.Errorf("кадр %d: обратный переход %d → %d", p.frame, s.last, m.Sequence)
	case m.Sequence > s.last+1:
		if s.FirstMissing == 0 {
			s.FirstMissing = s.last + 1
		}
		lost := m.Sequence - s.last - 1
		s.Missing += uint64(lost)
		if l.stream != nil {
			l.stream.metrics.gap(p.key.feed, lost, l.stream.now)
		}
		switch p.key.feed {
		case definitions:
			return fmt.Errorf("кадр %d: пропуск IDF %d", p.frame, s.FirstMissing)
		case statuses:
			return fmt.Errorf("кадр %d: пропуск ISF %d", p.frame, s.FirstMissing)
		case updates:
			if l.Audit != nil {
				l.Audit.lastMissing = m.Sequence - 1
			}
			if ref := l.Reference; ref != nil {
				ref.Phase.gapThrough = int64(m.Sequence - 1)
				if err := ref.Phase.invalidate(m, ref.Latest, "gap", 0, ""); err != nil {
					return err
				}
				ref.Phase.History[len(ref.Phase.History)-1].FirstMissing = s.last + 1
			}
			if err := l.book.noteGap(s.last+1, m.Sequence-1); err != nil {
				return err
			}
		}
	}
	s.last = m.Sequence
	if p.key.feed == statuses || p.key.feed == definitions {
		ref := l.Reference
		old, events := ref.Latest, len(ref.Events)
		if err := ref.feed(p.key.feed, m, l.book); err != nil {
			return fmt.Errorf("кадр %d: %w", p.frame, err)
		}
		if len(ref.Events) > events {
			if m.Template == SessionStatus && m.Board != l.marketName {
				return fmt.Errorf("кадр %d: чужой рынок %q в ISF", p.frame, m.Board)
			}
			return ref.Phase.status(m, ref.Latest)
		}
		if old != ref.Latest && !sameTerms(old, ref.Latest) {
			return ref.Phase.invalidate(m, ref.Latest, "definition", ref.Latest.Status, ref.Latest.Period)
		}
		return nil
	}
	if m.Template == Heartbeat {
		l.Heartbeats++
		return nil
	}
	if l.Audit != nil && p.key.feed == updates {
		if err := l.Audit.observe(m); err != nil {
			return err
		}
	}
	if l.Reference != nil {
		if m.First && m.Board == l.book.Board && m.Symbol == l.book.Symbol {
			l.Reference.atFirst = l.Reference.Latest
		}
		if err := l.Reference.checkPrices(m, l.book); err != nil {
			return fmt.Errorf("кадр %d: %w", p.frame, err)
		}
	}
	before, matched, incomplete := l.book.Snapshots, l.book.Matched, l.book.Incomplete
	if err := l.book.Feed(m); err != nil {
		return fmt.Errorf("кадр %d: %w", p.frame, err)
	}
	if ref := l.Reference; ref != nil && incomplete != l.book.Incomplete {
		if err := ref.Phase.invalidate(m, ref.Latest, "fragment_loss", 0, ""); err != nil {
			return err
		}
	}
	if l.Reference != nil && before != l.book.Snapshots {
		l.Reference.atSnapshot = l.Reference.atFirst
		if l.stream == nil {
			if l.Reference.SnapshotStatuses == nil {
				l.Reference.SnapshotStatuses = make(map[int64]uint64)
			}
			l.Reference.SnapshotStatuses[m.SecurityStatus]++
		} else {
			at, err := sendingTime(l.book.lastTime)
			if err != nil {
				return err
			}
			l.stream.lastSnapshot = at
		}
		phase := &l.Reference.Phase
		if err := phase.snapshot(m, l.book, l.Reference, l.book.Matched > matched); err != nil {
			return err
		}
		if l.stream != nil && phase.State == verified && !phase.verifiedAt.IsZero() {
			l.stream.metrics.finish(l.stream.now, true)
		}
	}
	return nil
}

func (l *Lines) Finish() error {
	for l.queue.Len() > 0 {
		if err := l.emit(); err != nil {
			return err
		}
	}
	if l.Reference != nil {
		if err := l.Reference.finish(); err != nil {
			return err
		}
		if l.book.assembling != nil {
			// Последний W так и не собрался. Разрыв стал известен на границе записи.
			tail := Message{SendingTime: l.lastTime, Sequence: l.Snapshots.last}
			if err := l.Reference.Phase.invalidate(tail, l.Reference.Latest, "fragment_loss", 0, ""); err != nil {
				return err
			}
		}
	}
	return l.book.Finish()
}

func (r LineReport) CompletePair() bool {
	return r.Updates.Both > 0 && r.Snapshots.Both > 0 && r.Updates.Missing == 0 && r.Snapshots.Missing == 0
}
