// Package plaza восстанавливает состояние одного клиентского кода по приватным
// таблицам CGate. Реплика относится к простым фьючерсам и опционам SPECTRA.
package plaza

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
)

// ErrPrimaryTransaction просит продолжать обработку того же соединения до
// commit или rollback основной реплики, не меняя время начала сверки.
var ErrPrimaryTransaction = errors.New("primary account transaction in progress")

type Stream string

const (
	FeeRate     Stream = "FORTS_FEERATE_REPL"
	Clearing    Stream = "FORTS_CLR_REPL"
	Participant Stream = "FORTS_PART_REPL"
	Profile     Stream = "FORTS_REFDATA_REPL"
	Book        Stream = "FORTS_USERORDERBOOK_REPL"
	Trades      Stream = "FORTS_TRADE_REPL"
	Positions   Stream = "FORTS_POS_REPL"
)

var streams = []Stream{Book, Trades, Positions}
var accountStreams = []Stream{Book, Trades, Positions, Participant}

// Row содержит выбранные поля таблиц, без логинов, комментариев и чужих клиентских кодов.
// Price — точное десятичное значение. В user_deal сохраняются только стороны своего раздела.
type Row struct {
	riskData       string
	settlement     string
	selectedClient bool
	directory      *directoryRow
	// Только для наблюдателя клиринга. Не входят в обычный JSON-журнал.
	seq            uint64
	exchangeMoment string
	eventType      int32
	eventName      string
	eventID        int64

	// Расширение живой строки POS. Формат записи версии 1 этих данных не содержит.
	openingKnown                  bool
	tradeOpening, calendarOpening int64

	rateExchange, rateClearing string
	funds                      *ParticipantMoney
	ID                         int64  `json:"id"`
	Rev                        int64  `json:"rev"`
	Removed                    bool   `json:"removed,omitempty"`
	Session                    int32  `json:"session,omitempty"`
	Instrument                 int32  `json:"instrument,omitempty"`
	Order                      int64  `json:"order,omitempty"`
	XStatus                    uint64 `json:"xstatus,omitempty"`
	ExtID                      int32  `json:"ext_id,omitempty"`
	Side                       int8   `json:"side,omitempty"`
	Price                      string `json:"price,omitempty"`
	Remaining                  int64  `json:"remaining,omitempty"`
	Action                     int8   `json:"action,omitempty"`
	Deal                       int64  `json:"deal,omitempty"`
	BuyOrder                   int64  `json:"buy_order,omitempty"`
	SellOrder                  int64  `json:"sell_order,omitempty"`
	Quantity                   int64  `json:"quantity,omitempty"`
	Publication                int8   `json:"publication,omitempty"`
	TradesRev                  int64  `json:"trades_rev,omitempty"`
	TradesLife                 int64  `json:"trades_life,omitempty"`
}

// Event — одно уведомление подписки. Потеря транспорта завершает поколение.
type Event struct {
	Stream Stream `json:"stream"`
	Kind   string `json:"kind"`
	Table  string `json:"table,omitempty"`
	Value  int64  `json:"value,omitempty"`
	Row    *Row   `json:"row,omitempty"`
	// ReceivedNS is the Unix nanosecond timestamp at the account callback.
	// Only the v2 envelope carries it on disk. Zero means unspecified.
	ReceivedNS int64 `json:"-"`
}

// PositionOpening returns the two source quantities even for intermediate
// rows. Missing fields or a deletion do not imply a zero opening.
func (r *Row) PositionOpening() (trade, calendar int64, ok bool) {
	if r == nil || r.Removed || !r.openingKnown {
		return 0, 0, false
	}
	return r.tradeOpening, r.calendarOpening, true
}

type table struct {
	fullReset bool
	removed   bool // The current table revision is a tombstone.
	rows      map[int64]Row
	rev       int64
	floor     int64
}

// Keep all live rows, plus the cursor even when its row was deleted.
func (t *table) retained(id, rev int64) bool {
	return rev >= t.floor && (rev == t.rev || t.rows[id].Rev == rev)
}

// An evicted version cannot be verified as an exact replay. Fail closed
// within the retained range. Rows below the clear floor are already obsolete.
func (s *streamState) unverifiable(name string, rev int64) bool {
	t := s.tables[name]
	return s.online && t != nil && rev >= t.floor && rev <= t.rev
}

type streamState struct {
	life    int64
	online  bool
	tx      bool
	pending []Event
	tables  map[string]*table
}

// A transactional reset takes effect only at commit. Check before Apply
// consumes the pending changes.
func (s *streamState) resetsOnlineTable(e Event) bool {
	if !s.online {
		return false
	}
	switch e.Kind {
	case "clear":
		return !s.tx && e.Value == math.MaxInt64
	case "commit":
		for _, change := range s.pending {
			if change.Kind == "clear" && change.Value == math.MaxInt64 {
				return true
			}
		}
	}
	return false
}

type Replica struct {
	positionsByLife map[int64]map[int64]Row
	fundsByLife     map[int64]fundsRevision
	replicaErr      error
	clearing        bool
	account         string
	states          map[Stream]*streamState
}

func NewReplica(account string) *Replica {
	r := &Replica{account: account, states: make(map[Stream]*streamState)}
	for _, s := range streams {
		r.reset(s, 0)
	}
	return r
}

// NewParticipantReplica наблюдает видимость раздела через отдельную подписку.
func NewParticipantReplica(account string) *Replica {
	r := NewReplica(account)
	r.reset(Participant, 0)
	r.reset(Profile, 0)
	return r
}

// ParticipantVisible требует подтверждённую строку в завершённой транзакции после ONLINE.
func (r *Replica) ParticipantVisible() bool {
	if r.replicaErr != nil {
		return false
	}
	for _, source := range []struct {
		stream Stream
		table  string
	}{{Participant, "part"}, {Profile, "user"}} {
		s := r.states[source.stream]
		if s != nil && s.online && s.life > 0 && !s.tx && len(s.rows(source.table)) > 0 {
			return true
		}
	}
	return false
}

func (r *Replica) reset(s Stream, life int64) {
	r.states[s] = &streamState{life: life, tables: make(map[string]*table)}
}

func observedTable(s Stream, name string, clearing bool) bool {
	if clearing && s == Clearing {
		return name == "fut_pos" || name == "money_clearing" || name == "sys_events"
	}
	if clearing && s == Participant && name == "sys_events" {
		return true
	}
	return validTable(s, name)
}

func validTable(s Stream, name string) bool {
	switch s {
	case riskInfo, riskReference, riskMonitor:
		return riskLayout(s)[name] != ""
	case settlementIndex:
		return name == "user" || name == "fut_settlement_account"
	case positionIndex:
		return name == "info" || name == "position_sa" || name == "position"
	case directory:
		return name == "fut_sess_contents" || name == "fut_vcb"
	case FeeRate:
		return name == "futures_rate"
	case Profile:
		return name == "user"
	case Participant:
		return name == "part"
	case Book:
		return name == "orders" || name == "info"
	case Trades:
		return name == "orders_log" || name == "user_deal" || name == "sys_events"
	case Positions:
		return name == "position"
	}
	return false
}

// Apply принимает события последовательно. После ошибки вызывающий прекращает чтение
// и открывает подписки с полным снимком. Пока транзакция открыта, срез недоступен.
func (r *Replica) Apply(e Event) error {
	return r.applyEvent(e, nil)
}

// Reference streams validate the entire transaction before retiring versions
// that no longer belong to the committed table.
func (r *Replica) applyEvent(e Event, retire func(string, int64)) error {
	if r.replicaErr != nil {
		return r.replicaErr
	}
	s, ok := r.states[e.Stream]
	if !ok {
		return fmt.Errorf("unknown stream %q", e.Stream)
	}
	switch e.Kind {
	case "life":
		if e.Value <= 0 {
			return fmt.Errorf("invalid life %d", e.Value)
		}
		r.reset(e.Stream, e.Value)
	case "close":
		r.reset(e.Stream, 0)
	case "online":
		if s.tx || s.life == 0 {
			return fmt.Errorf("%s: premature ONLINE", e.Stream)
		}
		s.online = true
	case "begin":
		if s.tx {
			return fmt.Errorf("%s: nested transaction", e.Stream)
		}
		s.tx = true
	case "commit", "rollback":
		if !s.tx {
			return fmt.Errorf("%s: %s outside transaction", e.Stream, e.Kind)
		}
		if e.Kind == "commit" {
			if e.Stream == Positions {
				if err := r.checkPositions(s); err != nil {
					r.replicaErr = err
					return err
				}
			}
			if e.Stream == Participant {
				if err := r.checkFunds(s); err != nil {
					r.replicaErr = err
					return err
				}
			}
			for _, change := range s.pending {
				s.apply(change, retire)
			}
		}
		s.pending = nil
		s.tx = false
	case "row", "clear":
		if !observedTable(e.Stream, e.Table, r.clearing) {
			return fmt.Errorf("%s: unknown table %q", e.Stream, e.Table)
		}
		if e.Kind == "row" {
			if !s.tx || e.Row == nil || e.Row.Rev <= 0 {
				return fmt.Errorf("%s: invalid data or transaction", e.Table)
			}
			row := *e.Row
			if row.directory != nil {
				copy := *row.directory
				row.directory = &copy
			}
			if row.funds != nil {
				funds := *row.funds
				row.funds = &funds
			}
			e.Row = &row
		} else if e.Table == "orders_log" && e.Value == math.MaxInt64 && s.online {
			return fmt.Errorf("order log revision reset; reopen all snapshots")
		} else if e.Value < 0 {
			return fmt.Errorf("%s: negative clear revision", e.Table)
		}
		if s.tx {
			s.pending = append(s.pending, e)
		} else {
			s.apply(e, nil)
		}
	default:
		return fmt.Errorf("unknown event %q", e.Kind)
	}
	return nil
}

func (s *streamState) apply(e Event, retire func(string, int64)) {
	t := s.tables[e.Table]
	if t == nil {
		t = &table{rows: make(map[int64]Row)}
		s.tables[e.Table] = t
	}
	if e.Kind == "clear" {
		if e.Value == math.MaxInt64 {
			clear(t.rows)
			t.fullReset = true
			t.removed = false
			t.rev = 0
			t.floor = 0
			return
		}
		t.floor = max(t.floor, e.Value)
		maps.DeleteFunc(t.rows, func(_ int64, row Row) bool { return row.Rev < e.Value })
		return
	}
	row := *e.Row
	if row.Rev <= t.rev || row.Rev < t.floor {
		// A later revision may already have won within this transaction.
		if retire != nil && s.online && !t.retained(row.ID, row.Rev) {
			retire(e.Table, row.Rev)
		}
		return
	}
	if retire != nil && s.online {
		if t.removed {
			retire(e.Table, t.rev)
		}
		if old, ok := t.rows[row.ID]; ok {
			retire(e.Table, old.Rev)
		}
	}
	t.removed = row.Removed
	t.rev = row.Rev
	if row.Removed {
		delete(t.rows, row.ID)
	} else {
		t.rows[row.ID] = row
	}
}

type Cursor struct {
	Life      int64
	Online    bool
	Revisions map[string]int64
}

func (s *streamState) cursor() Cursor {
	c := Cursor{Life: s.life, Online: s.online, Revisions: make(map[string]int64, len(s.tables))}
	for name, t := range s.tables {
		c.Revisions[name] = t.rev
	}
	return c
}

type Snapshot struct {
	complete           bool
	Account            string
	Cursors            map[Stream]Cursor
	TradesRev          int64
	LatestEventSession int32
	OrderLog           []Row
	Orders             []Row
	Deals              []Row
	Positions          []Row
}

// PositionQuantities различает начало торгового и календарного дня.
type PositionQuantities struct {
	Session         int32 `json:"sess_id"`
	Instrument      int32 `json:"isin_id"`
	Life            int64 `json:"life"`
	Revision        int64 `json:"repl_rev"`
	Current         int64 `json:"xpos"`
	TradeOpening    int64 `json:"xopen_qty"`
	CalendarOpening int64 `json:"xday_open_qty"`
}

// ExplicitPosition требует единственную явную строку в согласованном срезе.
// Старый журнал, отсутствие строки и недоступность полей не подтверждают ноль.
func (s Snapshot) ExplicitPosition(instrument int32) (PositionQuantities, error) {
	cursor := s.Cursors[Positions]
	if !s.complete || s.LatestEventSession <= 0 || !cursor.Online || cursor.Life <= 0 || instrument <= 0 {
		return PositionQuantities{}, fmt.Errorf("incomplete position snapshot")
	}
	var out PositionQuantities
	for _, r := range s.Positions {
		if r.Instrument != instrument || r.Removed {
			continue
		}
		if out.Revision != 0 || !r.openingKnown || r.Rev <= 0 || r.Session != 0 && r.Session != s.LatestEventSession {
			return PositionQuantities{}, fmt.Errorf("ambiguous or incomplete opening position")
		}
		out = PositionQuantities{Session: s.LatestEventSession, Instrument: instrument, Life: cursor.Life, Revision: r.Rev, Current: r.Quantity, TradeOpening: r.tradeOpening, CalendarOpening: r.calendarOpening}
	}
	if out.Revision == 0 {
		return PositionQuantities{}, fmt.Errorf("missing position row")
	}
	return out, nil
}

// Complete сообщает, что Replica приняла границу публикации и транзакции всех
// подписок. Десериализованный JSON сам по себе такого подтверждения не несёт.
func (s Snapshot) Complete() bool { return s.complete }

func (s *streamState) rows(name string) []Row {
	t := s.tables[name]
	if t == nil {
		return nil
	}
	return ordered(t.rows)
}
func ordered(rows map[int64]Row) []Row {
	result := slices.Collect(maps.Values(rows))
	slices.SortFunc(result, func(a, b Row) int {
		if byRevision := cmp.Compare(a.Rev, b.Rev); byRevision != 0 {
			return byRevision
		}
		return cmp.Compare(a.Order, b.Order)
	})
	return result
}

// OrderPublicationInProgress — единственная строка info со статусом 0
// на текущей жизни FORTS_TRADE_REPL. До следующей публикации orders
// несогласован, снимок нельзя использовать для операций.
const OrderPublicationInProgress = "order publication in progress"

// EmptyVisibility означает, что потоки синхронизированы, но собственных строк нет.
const EmptyVisibility = "no private rows corroborate the selected account"

// Snapshot совмещает опубликованный снимок orders с более поздними orders_log
// только в том же номере жизни. Причина ожидания возвращается отдельно.
func (r *Replica) Snapshot() (Snapshot, string) {
	if r.replicaErr != nil {
		return Snapshot{}, r.replicaErr.Error()
	}
	out := Snapshot{Account: r.account, Cursors: make(map[Stream]Cursor)}
	// PART has its own cursor. Its readiness is checked by ParticipantFunds
	// independently of the three streams required for an order snapshot.
	for _, name := range accountStreams {
		s := r.states[name]
		if s == nil {
			continue
		}
		out.Cursors[name] = s.cursor()
	}
	for _, name := range streams {
		s := r.states[name]
		if !s.online || s.tx {
			return out, fmt.Sprintf("waiting for %s ONLINE / commit", name)
		}
	}
	book, trade := r.states[Book], r.states[Trades]
	info := book.rows("info")
	if len(info) == 1 && info[0].Publication == 0 && info[0].TradesLife == trade.life && trade.life > 0 && info[0].TradesRev >= 0 {
		return out, OrderPublicationInProgress
	}
	if len(info) != 1 || info[0].Publication != 1 {
		return out, "waiting for completed order publication"
	}
	boundary := info[0]
	if boundary.TradesLife != trade.life || boundary.TradesRev < 0 {
		return out, "order publication and trade stream cursors disagree"
	}
	if t := trade.tables["orders_log"]; t != nil && t.floor > 0 && boundary.TradesRev < t.floor-1 {
		return out, "order log was cleared past snapshot cursor"
	}
	journal := trade.rows("orders_log")
	deals := trade.rows("user_deal")
	positions := r.states[Positions].rows("position")
	orders := book.rows("orders")
	active := make(map[int64]Row)
	for _, row := range orders {
		if row.Order <= 0 || row.Remaining <= 0 {
			return out, "invalid active order in snapshot"
		}
		active[row.Order] = row
	}
	for _, row := range journal {
		if row.Rev <= boundary.TradesRev {
			continue
		}
		if row.Order <= 0 || row.Action < 0 || row.Action > 3 || row.Remaining < 0 {
			return out, "invalid order log entry"
		}
		if row.Action == 0 || row.Remaining == 0 {
			delete(active, row.Order)
		} else {
			active[row.Order] = row
		}
	}
	out.TradesRev = boundary.TradesRev
	out.Orders = ordered(active)
	out.OrderLog = journal
	out.Deals = deals
	out.Positions = positions
	if events := trade.rows("sys_events"); len(events) > 0 {
		out.LatestEventSession = events[len(events)-1].Session
	}
	if len(journal)+len(deals)+len(positions)+len(orders) == 0 {
		return out, EmptyVisibility
	}
	out.complete = true
	return out, ""
}

// Проверяем подтверждённые версии до отбрасывания дубликатов таблицей.
// Повторная подписка в пределах одной жизни не меняет смысл строки.
// Пропуски ревизий допустимы, в том числе из-за фильтрации чужих счетов.
func (r *Replica) checkPositions(s *streamState) error {
	for _, e := range s.pending {
		if e.Kind != "row" || e.Table != "position" || e.Row == nil {
			continue
		}
		row := *e.Row
		byID := r.positionsByLife[s.life]
		last, seen := byID[row.ID]
		if row.Removed && !seen {
			continue
		}
		if s.life <= 0 {
			return fmt.Errorf("position: missing replication life")
		}
		if seen && (row.Rev < last.Rev || row.Rev == last.Rev && row != last) {
			return fmt.Errorf("position: conflicting or regressed revision")
		}
		if byID == nil {
			if r.positionsByLife == nil {
				r.positionsByLife = make(map[int64]map[int64]Row)
			}
			byID = make(map[int64]Row)
			r.positionsByLife[s.life] = byID
		}
		byID[row.ID] = row
	}
	return nil
}

// VisiblePositions возвращает все явные остатки клиентского кода на одной
// границе POS. Сортировка по инструменту делает результат воспроизводимым.
// Отсутствие строки не доказывает ноль, покрытие других разделов неизвестно.
func (s Snapshot) VisiblePositions() ([]PositionQuantities, error) {
	c := s.Cursors[Positions]
	if !s.complete || s.Account == "" || s.LatestEventSession <= 0 || !c.Online || c.Life <= 0 || len(s.Positions) == 0 {
		return nil, errors.New("no explicit position set")
	}
	out := make([]PositionQuantities, 0, len(s.Positions))
	for _, r := range s.Positions {
		if r.Instrument <= 0 || r.Removed || !r.openingKnown || r.Rev <= 0 || r.Session != 0 && r.Session != s.LatestEventSession {
			return nil, errors.New("incomplete position set")
		}
		out = append(out, PositionQuantities{Session: s.LatestEventSession, Instrument: r.Instrument, Life: c.Life, Revision: r.Rev, Current: r.Quantity, TradeOpening: r.tradeOpening, CalendarOpening: r.calendarOpening})
	}
	slices.SortFunc(out, func(a, b PositionQuantities) int { return cmp.Compare(a.Instrument, b.Instrument) })
	for i := 1; i < len(out); i++ {
		if out[i-1].Instrument == out[i].Instrument {
			return nil, errors.New("duplicate position instrument")
		}
	}
	return out, nil
}
