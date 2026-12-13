// Package astsfast разбирает журнал заявок, справочник и статусы ASTS по FIX50SP2-2025-Oct.
// Раскладка полей закреплена за конкретными шаблонами двух рынков.
package astsfast

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/shopspring/decimal"
)

const (
	Heartbeat          = 2108
	SecurityDefinition = 2915
	SecurityStatus     = 2106
	SessionStatus      = 2107
	EquitySnapshot     = 2910
	EquityUpdate       = 2920
	CurrencySnapshot   = 3700
	CurrencyUpdate     = 3710
)

var ErrInvalid = errors.New("ASTS FAST: неверный пакет")
var ErrUnsupported = errors.New("ASTS FAST: другой шаблон")

type Message struct {
	Definition                    *Definition
	Period                        string
	Auction                       int64
	Template, Sequence            uint32
	SendingTime                   uint64
	Snapshot                      bool
	Board, Symbol                 string
	First, Last                   bool
	Watermark, Report             int64
	TradingStatus, SecurityStatus int64
	Entries                       []Entry
}
type Entry struct {
	Sequence                                 uint32
	Action, Report                           int64
	Kind, ID, Board, Symbol, Status, Session string
	Price, Quantity                          decimal.Decimal
}

type decoder struct {
	data []byte
	err  error
	bits uint32
	mask uint32
}

func (d *decoder) number(signed bool) uint64 {
	var n uint64
	if signed && len(d.data) > 0 && d.data[0]&64 != 0 {
		n = math.MaxUint64
	}
	for i := 0; i < 10 && len(d.data) > 0; i++ {
		c := d.data[0]
		d.data = d.data[1:]
		if i == 9 && ((!signed && n > math.MaxUint64>>7) || (signed && (int64(n) < -1<<56 || int64(n) >= 1<<56))) {
			d.err = ErrInvalid
			return 0
		}
		n = n<<7 | uint64(c&127)
		if c&128 != 0 {
			return n
		}
	}
	d.err = ErrInvalid
	return 0
}

func (d *decoder) pmap() {
	d.bits = 0
	d.mask = 1 << 27
	for i := 0; i < 4 && len(d.data) > 0; i++ {
		b := d.data[0]
		d.data = d.data[1:]
		d.bits |= uint32(b&127) << (21 - 7*i)
		if b&128 != 0 {
			return
		}
	}
	d.err = ErrInvalid
}
func (d *decoder) present() bool {
	bit := d.bits & d.mask
	d.mask >>= 1
	return bit != 0
}
func (d *decoder) endMap() {
	if d.bits&(d.mask*2-1) != 0 {
		d.err = ErrInvalid
	}
}
func (d *decoder) optional(signed bool) int64 {
	n := int64(d.number(signed))
	if n == 0 {
		return -1
	}
	if n > 0 {
		n--
	}
	if signed && (n < math.MinInt32 || n > math.MaxInt32) || !signed && (n < 0 || n > math.MaxUint32) {
		d.err = ErrInvalid
	}
	return n
}
func (d *decoder) text() string {
	for i, b := range d.data {
		if b&128 != 0 {
			s := d.data[:i+1]
			d.data = d.data[i+1:]
			if b == 128 {
				if i > 1 || i == 1 && s[0] != 0 {
					d.err = ErrInvalid
				}
				return ""
			}
			if i > 255 {
				d.err = ErrInvalid
				return ""
			}
			var buf [256]byte
			copy(buf[:], s)
			buf[i] &= 127
			return string(buf[:i+1])
		}
	}
	d.err = ErrInvalid
	return ""
}
func (d *decoder) copyText(value *string) {
	if d.present() {
		*value = d.text()
	}
}
func (d *decoder) skipText() {
	if d.present() {
		d.text()
	}
}
func (d *decoder) skipNumber() {
	if d.present() {
		d.optional(false)
	}
}
func (d *decoder) copyDecimal(value *decimal.Decimal) {
	if !d.present() {
		return
	}
	d.readDecimal(value)
}

func (d *decoder) readDecimal(value *decimal.Decimal) {
	e := int64(d.number(true))
	if e == 0 {
		*value = decimal.Zero
		return
	}
	if e > 0 {
		e--
	}
	if e < -63 || e > 63 {
		d.err = ErrInvalid
		return
	}
	*value = decimal.New(int64(d.number(true)), int32(e))
}

func (d *decoder) entry(e *Entry, snapshot, fx bool) {
	d.pmap()
	if !snapshot && (!fx || d.present()) {
		e.Action = d.optional(false)
	}
	d.copyText(&e.Kind)
	e.ID = d.text()
	if !snapshot {
		d.copyText(&e.Symbol)
		e.Report = d.optional(true)
	}
	if snapshot {
		d.skipNumber() // MDEntryDate
		d.skipNumber() // MDEntryTime
		d.skipNumber() // OrigTime
	}
	d.copyDecimal(&e.Price)
	d.copyDecimal(&e.Quantity)
	if !snapshot {
		d.skipNumber()
		d.skipNumber()
		d.skipNumber()
	}
	var ignored decimal.Decimal
	if !fx {
		d.copyDecimal(&ignored)
	} // Yield
	d.copyText(&e.Status)
	if !fx {
		d.skipText()            // OrdType
		d.copyDecimal(&ignored) // Цена РЕПО
	}
	if snapshot {
		d.text()
		d.optional(false)
	} else if !fx {
		d.skipText()
		d.skipNumber()
	}
	if !fx {
		d.text()
	}
	if !snapshot {
		d.copyText(&e.Board)
	}
	d.copyText(&e.Session)
	if snapshot && !fx {
		d.skipNumber()
	}
	if !snapshot && fx {
		d.skipText()
		d.skipNumber()
	}
	if !snapshot && !fx {
		d.optional(false)
	}
	d.endMap()
}

// Decode включает 4 байта номера UDP в начале. Словарь copy действует
// между элементами одной датаграммы и начинается заново для каждой линии.
func Decode(raw []byte) (Message, error) {
	var m Message
	if len(raw) < 6 || len(raw) > 65535 {
		return m, ErrInvalid
	}
	d := decoder{data: raw[4:]}
	d.pmap()
	if !d.present() {
		return m, ErrInvalid
	}
	id := d.number(false)
	if d.err != nil {
		return m, d.err
	}
	switch id {
	case EquitySnapshot, CurrencySnapshot:
		m.Snapshot = true
	case SecurityDefinition:
		// Increment без значения из предыдущего сообщения недопустим.
		if !d.present() {
			return m, ErrInvalid
		}
	case EquityUpdate, CurrencyUpdate, Heartbeat, SecurityStatus, SessionStatus:
	default:
		return m, ErrUnsupported
	}
	m.Template = uint32(id)
	fx := id == CurrencySnapshot || id == CurrencyUpdate
	seq := d.number(false)
	if seq == 0 || seq != uint64(binary.LittleEndian.Uint32(raw)) {
		return Message{}, ErrInvalid
	}
	m.Sequence = uint32(seq)
	m.SendingTime = d.number(false)
	if d.err != nil || m.SendingTime == 0 {
		return Message{}, ErrInvalid
	}
	if id == SecurityDefinition && d.present() && d.text() != "UTF-8" {
		return Message{}, ErrInvalid
	}
	d.endMap()
	if d.err != nil {
		return Message{}, ErrInvalid
	}
	switch id {
	case SecurityDefinition, SecurityStatus, SessionStatus, Heartbeat:
		d.reference(&m)
		if d.err != nil || len(d.data) != 0 {
			return Message{}, ErrInvalid
		}
		return m, nil
	}
	if m.Snapshot {
		m.Watermark = d.optional(false)
		m.Report = int64(d.number(true))
		last, first := d.optional(false), d.optional(false)
		if last > 1 || first > 1 {
			return Message{}, ErrInvalid
		}
		m.Last, m.First = last == 1, first == 1
		m.TradingStatus = d.optional(true)
		m.Board = d.text()
		m.Symbol = d.text()
		m.SecurityStatus = d.optional(true)
		if !fx {
			d.optional(false)
		}
		if m.Report < 0 || m.Report > math.MaxInt32 || m.Symbol == "" {
			return Message{}, ErrInvalid
		}
	}
	count := d.number(false)
	if d.err != nil || count > uint64(len(d.data))/2 {
		return Message{}, ErrInvalid
	}
	m.Entries = make([]Entry, 0, count)
	e := Entry{Sequence: m.Sequence, Board: m.Board, Symbol: m.Symbol, Report: m.Report, Action: -1}
	for range count {
		d.entry(&e, m.Snapshot, fx)
		if d.err != nil {
			return Message{}, d.err
		}
		m.Entries = append(m.Entries, e)
	}
	if len(d.data) != 0 {
		return Message{}, ErrInvalid
	}
	return m, nil
}
