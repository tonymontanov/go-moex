package astsfast

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"time"

	"github.com/shopspring/decimal"
	"github.com/tonymontanov/go-moex/internal/moexmet"
)

// StreamConfig задаёт политику наблюдателя. Интервалы выбирает оператор
// по частоте потоков, циклу W и допустимому рассогласованию часов.
type StreamConfig struct {
	// Metrics принимает moex.CounterFactory. При nil счётчики отключены.
	Metrics                                                moexmet.CounterFactory
	Market, Board, Symbol                                  string
	Holdback, Silence, MaxSnapshotAge, MaxDelay, MaxFuture time.Duration
}

type Channel struct {
	// Сроки нужны для проверки живости между двумя вызовами Poll.
	UntilA  time.Time `json:"-"`
	UntilB  time.Time `json:"-"`
	Name    string    `json:"name"`
	A       bool      `json:"a"`
	B       bool      `json:"b"`
	Missing uint64    `json:"missing"`
}

type StreamBook struct {
	ValidUntil         time.Time       `json:"valid_until"`
	SnapshotAt         time.Time       `json:"snapshot_at"`
	VerifiedAt         time.Time       `json:"verified_at"`
	VerifiedReport     int64           `json:"verified_report"`
	Report             int64           `json:"report"`
	Tick               decimal.Decimal `json:"tick"`
	Lot                decimal.Decimal `json:"lot"`
	Divider            int64           `json:"divider"`
	Currency           string          `json:"currency"`
	SettlementCurrency string          `json:"settlement_currency"`
	Bids               []Level         `json:"bids"`
	Asks               []Level         `json:"asks"`
}

// StreamView не является разрешением на торговлю. Report может опережать
// VerifiedReport: это непрерывные обновления после последней сверки.
type StreamView struct {
	RecoveringSince *time.Time  `json:"recovering_since,omitempty"`
	At              time.Time   `json:"at"`
	Market          string      `json:"market"`
	Board           string      `json:"board"`
	Symbol          string      `json:"symbol"`
	State           string      `json:"state"`
	TradingEnabled  bool        `json:"trading_enabled"`
	Channels        [4]Channel  `json:"channels"`
	Pending         int         `json:"pending"`
	Resets          uint64      `json:"resets"`
	Recoveries      uint64      `json:"recoveries"`
	Book            *StreamBook `json:"book,omitempty"`
}

var streams = [...]struct {
	channel feed
	name    string
}{
	{updates, "OLR"}, {snapshots, "OLS"}, {definitions, "IDF"}, {statuses, "ISF"},
}

// Destination задаёт логический вход в декодер. Физические подписки
// сопоставляются с ним по роли канала и линии, независимо от полигона.
func Destination(market, name, line string) (netip.AddrPort, error) {
	var base uint16
	switch market {
	case "currency":
		base = 18001
	case "equity":
		base = 18041
	default:
		return netip.AddrPort{}, errors.New("неизвестный рынок ASTS")
	}
	for _, ch := range streams {
		if ch.name != name {
			continue
		}
		port := base + uint16(ch.channel)
		suffix := byte(port - 18000)
		switch line {
		case "A":
		case "B":
			port += 1000
			suffix += 128
		default:
			return netip.AddrPort{}, errors.New("неизвестная линия ASTS")
		}
		return netip.AddrPortFrom(netip.AddrFrom4([4]byte{239, 195, 1, suffix}), port), nil
	}
	return netip.AddrPort{}, errors.New("неизвестный канал ASTS")
}

const recentSize = 16384

type emitted struct {
	digest [32]byte
	lines  byte
}

// Stream использует одного последовательного владельца. После ошибки
// требуется новый экземпляр. Poll обслуживает таймер без закрытия потока.
type Stream struct {
	received, resetAt         time.Time
	metrics                   streamMetrics
	lastSnapshot              time.Time
	queuedBytes               int
	cfg                       StreamConfig
	lines                     *Lines
	now                       time.Time
	fatal                     error
	frame, resets, recoveries uint64
	expired                   bool
	seen                      [10][2]time.Time
	recent                    map[packetKey]emitted
	ring                      [recentSize]packetKey
	index                     int
}

func NewStream(cfg StreamConfig) (*Stream, error) {
	if cfg.Board == "" || cfg.Symbol == "" || cfg.Holdback <= 0 || cfg.Silence <= cfg.Holdback || cfg.MaxDelay <= 0 || cfg.MaxFuture < 0 || cfg.MaxSnapshotAge <= cfg.Holdback {
		return nil, errors.New("нужны инструмент, режим и допустимые интервалы наблюдения ASTS")
	}
	s := &Stream{cfg: cfg}
	if err := s.start(); err != nil {
		return nil, err
	}
	s.metrics.init(cfg)
	return s, nil
}

func (s *Stream) start() error {
	l, err := NewLines(s.cfg.Market, &Review{Board: s.cfg.Board, Symbol: s.cfg.Symbol, AllowRecovery: true})
	if err != nil {
		return err
	}
	l.Reference = &Reference{}
	l.stream = s
	if s.lines != nil {
		s.recoveries += uint64(s.lines.book.Recoveries)
	}
	s.expired = false
	s.lastSnapshot = time.Time{}
	s.lines = l
	s.recent = make(map[packetKey]emitted)
	s.seen = [10][2]time.Time{}
	s.index = 0
	s.queuedBytes = 0
	clear(s.ring[:])
	return nil
}

// Поздняя копия B может прийти уже после таймера. Повтор той же линии
// не продлевает её живость. Разные тела одного ключа всегда фатальны.
func (s *Stream) accept(k packetKey, line byte, stamp uint64, raw []byte) (bool, error) {
	at, err := sendingTime(stamp)
	if err != nil {
		return false, err
	}
	age := s.now.Sub(at)
	late := age > s.cfg.MaxDelay || age < -s.cfg.MaxFuture
	if prior, ok := s.recent[k]; ok {
		if prior.digest != sha256.Sum256(raw) {
			return false, fmt.Errorf("разные данные поздней копии пакета %d", k.seq)
		}
		if !late && prior.lines&line == 0 {
			s.seen[k.feed][line-1] = s.received
			prior.lines |= line
			s.recent[k] = prior
		}
		return true, nil
	}
	if late {
		if p := s.lines.pending[k]; p != nil && bytes.Equal(p.raw, raw) {
			return true, nil
		}
		return false, fmt.Errorf("время FAST вне допуска: пакет %d, возраст %s", k.seq, age)
	}
	if p := s.lines.pending[k]; p == nil || p.lines&line == 0 {
		s.seen[k.feed][line-1] = s.received
	}
	return false, nil
}

func (s *Stream) remember(p *packet) {
	s.queuedBytes -= len(p.raw)
	delete(s.recent, s.ring[s.index])
	s.ring[s.index] = p.key
	s.index = (s.index + 1) % recentSize
	s.recent[p.key] = emitted{sha256.Sum256(p.raw), p.lines}
}

func (s *Stream) advance(now time.Time) error {
	if s.fatal != nil {
		return s.fatal
	}
	if now.IsZero() || now.Before(s.now) {
		return errors.New("время приёма FAST убывает")
	}
	s.now = now
	for _, ch := range streams {
		times := s.seen[ch.channel]
		if (!times[0].IsZero() || !times[1].IsZero()) && now.Sub(times[0]) >= s.cfg.Silence && now.Sub(times[1]) >= s.cfg.Silence {
			// Молчание обеих линий означает потерю контекста, включая ISF.
			// Один heartbeat после паузы не должен оживить старую книгу.
			deadline := times[0]
			if times[1].After(deadline) {
				deadline = times[1]
			}
			s.resetAt = deadline.Add(s.cfg.Silence)
			s.metrics.resets.Inc()
			s.metrics.finish(now, false)
			s.resets++
			return s.start()
		}
	}
	l := s.lines
	if l.Reference.Phase.State == verified {
		at := s.lastSnapshot
		if now.Sub(at) >= s.cfg.MaxSnapshotAge {
			l.Reference.Phase.State = waiting
			l.Reference.Phase.verifiedAt = time.Time{}
			s.metrics.expirations.Inc()
			s.expired = true
		}
	}
	for len(l.queue) > 0 && now.Sub(l.queue[0].received) >= s.cfg.Holdback {
		if err := l.emit(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Stream) trim() {
	r, ref := s.lines.book, s.lines.Reference
	// verify заполняет только последнее ещё не подтверждённое восстановление.
	if r.awaitingCheck {
		r.RecoveryHistory[0] = r.RecoveryHistory[len(r.RecoveryHistory)-1]
		r.RecoveryHistory = r.RecoveryHistory[:1]
	} else {
		r.RecoveryHistory = r.RecoveryHistory[:0]
	}
	ref.Phase.History = ref.Phase.History[:0]
	ref.Events = ref.Events[:0]
}

// Feed принимает одну датаграмму. Посторонние адреса не влияют на живость.
func (s *Stream) Feed(now time.Time, dst netip.AddrPort, raw []byte) error {
	return s.FeedReceived(now, now, dst, raw)
}

// FeedReceived разделяет часы обработки и приёма в очереди UDP.
// Ожидание в очереди не увеличивает срок жизни линии.
func (s *Stream) FeedReceived(now, received time.Time, dst netip.AddrPort, raw []byte) error {
	if err := s.advance(now); err != nil {
		s.fail(err)
		return err
	}
	if received.IsZero() || received.After(now) {
		s.fail(errors.New("неверное время приёма UDP"))
		return s.fatal
	}
	s.received = received
	if received.Before(s.resetAt) || now.Sub(received) >= s.cfg.Silence || !dst.Addr().Is4() {
		s.trim()
		return nil
	}
	s.frame++
	if err := s.lines.Feed(dst.Addr().As4(), dst.Port(), s.frame, raw); err != nil {
		s.fail(err)
		return err
	}
	s.trim()
	return nil
}

// Poll проверяет свежесть независимо от наличия трафика.
func (s *Stream) Poll(now time.Time) (StreamView, error) {
	v := StreamView{At: now.UTC(), Market: s.cfg.Market, Board: s.cfg.Board, Symbol: s.cfg.Symbol}
	if err := s.advance(now); err != nil {
		s.fail(err)
		v.State = "failed"
		return v, err
	}
	s.trim()
	l := s.lines
	ref, r := l.Reference, l.book
	if !s.metrics.since.IsZero() {
		since := s.metrics.since.UTC()
		v.RecoveringSince = &since
	}
	v.Resets, v.Recoveries, v.Pending = s.resets, s.recoveries+uint64(r.Recoveries), len(l.queue)
	complete := true
	for i, ch := range streams {
		t := s.seen[ch.channel]
		untilA, untilB := t[0].Add(s.cfg.Silence), t[1].Add(s.cfg.Silence)
		a, b := !t[0].IsZero() && now.Before(untilA), !t[1].IsZero() && now.Before(untilB)
		v.Channels[i] = Channel{Name: ch.name, A: a, B: b, Missing: l.stats(ch.channel).Missing, UntilA: untilA, UntilB: untilB}
		complete = complete && (a || b)
	}
	v.State = ref.Phase.State
	if v.State == "" {
		v.State = waiting
	}
	if !complete {
		if s.resets > 0 {
			v.State = "stale"
		} else {
			v.State = "starting"
		}
		return v, nil
	}
	if v.State != verified || ref.Phase.verifiedAt.IsZero() || r.awaitingCheck {
		if v.State == verified {
			v.State = waiting
		}
		if s.expired && v.State == waiting {
			v.State = "stale"
		}
		return v, nil
	}
	// Первый фрагмент W и ещё не разобранные сообщения статуса
	// могут запретить публикацию до конца окна перестановки.
	if r.assembling != nil && (r.start.SecurityStatus != 17 || r.start.TradingStatus != 100) {
		v.State = blocked
		return v, nil
	}
	// Внутри окна ещё может прийти вторая линия. В этот момент
	// публиковать прежнюю книгу рано, считать потерю окончательной тоже.
	var count, highest [10]uint32
	for _, packet := range l.queue {
		ch := packet.key.feed
		if !ch.cyclic() {
			count[ch]++
			highest[ch] = max(highest[ch], packet.key.seq)
		}
		m := &packet.msg
		if m.Template == SessionStatus || m.Symbol == r.Symbol && m.Board == r.Board && (m.Template == SecurityStatus || m.Snapshot && (m.SecurityStatus != 17 || m.TradingStatus != 100)) {
			v.State = waiting
			return v, nil
		}
	}
	for _, ch := range []feed{updates, statuses} {
		last := l.stats(ch).last
		if count[ch] > 0 && last != 0 && (highest[ch] <= last || highest[ch]-last != count[ch]) {
			v.State = "gap"
			return v, nil
		}
	}
	at, err := sendingTime(r.lastTime)
	if err != nil {
		s.fail(err)
		v.State = "failed"
		return v, err
	}
	if now.Sub(at) >= s.cfg.MaxSnapshotAge {
		v.State = "stale"
		return v, nil
	}
	s.expired = false
	// Работаем с копией: очередной W обязан независимо сверить все
	// накопленные обновления с неизменённой базой.
	orders := maps.Clone(r.current)
	seq := r.watermark
	for n := r.LastReport + 1; n <= r.LastReport+int64(len(r.pending)); n++ {
		e, ok := r.pending[n]
		if !ok || int64(e.Sequence) <= r.watermark || int64(e.Sequence) < seq {
			v.State = "gap"
			return v, nil
		}
		if err := orders.apply(e); err != nil {
			s.fail(err)
			v.State = "failed"
			return v, err
		}
		seq = int64(e.Sequence)
	}
	d := ref.atSnapshot
	bids, asks, err := depth(orders, d)
	if err != nil {
		v.State = "unavailable"
		return v, nil
	}
	if len(r.pending) > 0 {
		v.State = "tracking"
	}
	until := at.Add(s.cfg.MaxSnapshotAge)
	for _, ch := range v.Channels {
		deadline := ch.UntilA
		if ch.UntilB.After(deadline) {
			deadline = ch.UntilB
		}
		if deadline.Before(until) {
			until = deadline
		}
	}
	v.Book = &StreamBook{
		ValidUntil: until.UTC(),
		SnapshotAt: at, VerifiedAt: ref.Phase.verifiedAt,
		VerifiedReport: r.LastReport, Report: r.LastReport + int64(len(r.pending)),
		Tick: d.Tick, Lot: d.RoundLot, Divider: d.LotDivider,
		Currency: d.Currency, SettlementCurrency: d.SettlementCurrency, Bids: bids, Asks: asks,
	}
	return v, nil
}
