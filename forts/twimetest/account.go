// Package twimetest содержит локальный TCP-имитатор шлюза SPECTRA.
package twimetest

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// AccountGateway хранит независимый журнал постановок и адресных отмен. Шлюз
// остаётся в процессе стенда, пока управляемое ядро перезапускается. Модель
// одного раздела принимает дневные лимитные заявки.
type AccountGateway struct {
	*Gateway
	account      string
	instrument   int32
	life         int64
	mu           sync.Mutex
	active       map[int64]plaza.Row
	working      map[int64]WorkingOrder
	links        map[int32]int64
	cancels      map[uint64]WorkingOrder
	used         map[uint64]bool
	permits      map[uint64]orderPermit
	rows         []plaza.Row
	rejectCreate bool
	loseAck      bool
	loseReplace  bool
	fillOne      bool
	deals        []plaza.Row
	position     plaza.Row
}

const AccountSession int32 = 6543
const AccountLife int64 = 20

func NewAccountGateway(t testing.TB, account string, instrument int32) *AccountGateway {
	t.Helper()
	a, err := listenAccount(t, account, instrument, AccountLife, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	return a
}

// NewAccountPipe runs the account model on one in-memory TWIME connection.
func NewAccountPipe(t testing.TB, account string, instrument int32) (*AccountGateway, net.Conn) {
	t.Helper()
	if len(account) != twime.AccountLen || instrument <= 0 {
		t.Fatal("invalid simulator account or instrument")
	}
	g := initGateway(t, nil)
	a := initAccount(g, account, instrument, AccountLife, false)
	return a, g.startPipe()
}

// AccountSimulator — управление локальным счётом из процесса стенда.
// Команды клиента проходят через обычное TCP-соединение.
type AccountSimulator interface {
	Addr() string
	WriteCapture(io.Writer) error
	RequireOrderPermit(uint64, int64, time.Time) bool
	LoseNextCreateAck()
	Close() error
}

// MarketAccountSimulator дополняет независимый счёт условием публичного рынка.
type MarketAccountSimulator interface {
	AccountSimulator
	RequireOrderPermitWithMarket(uint64, int64, time.Time, func() bool) bool
}

// ListenAccountGateway открывает только loopback. Состояние живёт до Close.
func ListenAccountGateway(account string, instrument int32) (AccountSimulator, error) {
	return ListenAccountGeneration(account, instrument, AccountLife)
}

// ListenAccountGeneration задаёт номер жизни репликации для одного запуска модели.
func ListenAccountGeneration(account string, instrument int32, life int64) (AccountSimulator, error) {
	return ListenMarketAccountGeneration(account, instrument, life)
}

// ListenMarketAccountGeneration открывает тот же шлюз для сценариев с проверкой
// публичного рынка в момент принятия приказа.
func ListenMarketAccountGeneration(account string, instrument int32, life int64) (MarketAccountSimulator, error) {
	return listenMarketAccount(account, instrument, life, false)
}

// ListenPartialFillAccountGeneration исполняет один лот первой принятой заявки
// объёмом от двух лотов. Сделка и позиция сохраняются до остановки модели.
func ListenPartialFillAccountGeneration(account string, instrument int32, life int64) (MarketAccountSimulator, error) {
	return listenMarketAccount(account, instrument, life, true)
}

func listenMarketAccount(account string, instrument int32, life int64, fillOne bool) (MarketAccountSimulator, error) {
	a, err := listenAccount(nil, account, instrument, life, fillOne)
	if err != nil {
		return nil, err
	}
	return a, nil
}

func listenAccount(t testing.TB, account string, instrument int32, life int64, fillOne bool) (*AccountGateway, error) {
	if len(account) != 7 || instrument <= 0 || life <= 0 {
		return nil, errors.New("invalid simulator account or instrument")
	}
	g, err := newGateway(t)
	if err != nil {
		return nil, err
	}
	a := initAccount(g, account, instrument, life, fillOne)
	go g.acceptLoop()
	return a, nil
}

func initAccount(g *Gateway, account string, instrument int32, life int64, fillOne bool) *AccountGateway {
	a := &AccountGateway{Gateway: g, account: account, instrument: instrument, life: life, active: make(map[int64]plaza.Row), used: make(map[uint64]bool), permits: make(map[uint64]orderPermit)}
	a.fillOne = fillOne
	a.position = plaza.Row{ID: 1, Rev: 1, Instrument: instrument}
	g.periodic = true
	a.SetScript(a.handle)
	return a
}

// LoseNextCreateAck сохраняет следующую принятую постановку в журнале,
// удерживает подтверждение и разрывает соединение.
func (a *AccountGateway) LoseNextCreateAck() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.loseAck = true
}

// LoseNextReplaceAck обрывает связь после фиксации замены на счёте.
func (a *AccountGateway) LoseNextReplaceAck() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.loseReplace = true
}

// RejectNextCreate отвечает на одну корректную постановку ненумерованным
// отказом, сохраняя исходные позиции и журнал операций раздела.
func (a *AccountGateway) RejectNextCreate() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.rejectCreate = true
}

func (a *AccountGateway) handle(g *Gateway, f twime.Frame) bool {
	if !twime.IsTradingTemplate(f.Template()) {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	id := ClOrdID(f)
	reject := func() bool {
		g.Push(twime.BusinessMessageReject{ClOrdID: id, Timestamp: twime.TimestampOf(time.Now()), OrdRejReason: 1})
		return true
	}
	if a.used[id] || id == 0 || id == twime.NullUint64 {
		return reject()
	}
	a.used[id] = true
	b := f.Body
	switch f.Template() {
	case twime.TemplateNewOrderSingle:
		if len(b) < twime.BlockLengthNewOrderSingle || string(b[40:47]) != a.account || int32(binary.LittleEndian.Uint32(b[24:28])) != a.instrument || twime.TimeInForce(b[37]) != twime.TimeInForceDay {
			return reject()
		}
		price := int64(binary.LittleEndian.Uint64(b[16:24]))
		qty := binary.LittleEndian.Uint32(b[32:36])
		side := twime.Side(b[38])
		if price <= 0 || qty == 0 || qty == twime.NullUint32 || side != twime.SideBuy && side != twime.SideSell {
			return reject()
		}
		if a.rejectCreate {
			a.rejectCreate = false
			return reject()
		}
		if p, ok := a.permits[id]; ok {
			delete(a.permits, id)
			if p.revision != int64(len(a.rows)) || (p.marketCurrent != nil && !p.marketCurrent()) || !time.Now().Before(p.expires) {
				g.Push(twime.BusinessMessageReject{ClOrdID: id, Timestamp: twime.TimestampOf(time.Now()), OrdRejReason: AdmissionReject})
				return true
			}
		}
		link := int32(binary.LittleEndian.Uint32(b[28:32]))
		orderID := int64(len(a.rows) + 1)
		r := plaza.Row{Session: AccountSession, Instrument: a.instrument, Order: orderID, ExtID: link, Price: decimal.New(price, -5).String(), Side: int8(side), Remaining: int64(qty), Action: 1}
		a.active[orderID] = r
		a.appendRow(r)
		ack := twime.NewOrderSingleResponse{ClOrdID: id, Timestamp: twime.TimestampOf(time.Now()), ExpireDate: binary.LittleEndian.Uint64(b[8:16]), OrderID: orderID, Flags: twime.FlagDay, Price: price, SecurityID: a.instrument, OrderQty: qty, TradingSessionID: AccountSession, ClOrdLinkID: link, Side: side, ComplianceID: twime.ComplianceID(b[36])}
		publish := g.Push
		if a.loseAck {
			publish = g.Record
		}
		a.acceptWorking(ack)
		publish(ack)
		if a.fillOne && qty >= 2 {
			a.fillOne = false
			execution := a.execute(r, ack, 1)
			publish(execution)
		}
		if a.loseAck {
			a.loseAck = false
			g.Drop()
		}
	case twime.TemplateOrderReplaceRequest:
		if len(b) < twime.BlockLengthOrderReplaceRequest || string(b[39:46]) != a.account ||
			int32(binary.LittleEndian.Uint32(b[32:36])) != a.instrument {
			return reject()
		}
		prev := int64(binary.LittleEndian.Uint64(b[8:16]))
		price := int64(binary.LittleEndian.Uint64(b[16:24]))
		link := int32(binary.LittleEndian.Uint32(b[28:32]))
		old, active := a.active[prev]
		w, valid := a.workingLocked(prev)
		if _, used := a.links[link]; used || !active || !valid || old.ExtID != w.Link || old.Remaining != w.Remaining || price <= 0 || link <= 0 || uint64(link) != id {
			return reject()
		}
		filled := w.Quantity - w.Remaining
		qty, ok := replacementLeaves(twime.ReplaceMode(b[37]), binary.LittleEndian.Uint32(b[24:28]), uint32(w.Remaining), filled)
		if !ok {
			return reject()
		}
		p, allowed := a.permits[id]
		delete(a.permits, id)
		if !allowed || p.revision != int64(len(a.rows)) || (p.marketCurrent != nil && !p.marketCurrent()) || !time.Now().Before(p.expires) {
			g.Push(twime.BusinessMessageReject{ClOrdID: id, Timestamp: twime.TimestampOf(time.Now()), OrdRejReason: AdmissionReject})
			return true
		}
		canceled := a.cancelOrder(id, old)
		var ack twime.Marshaler = canceled
		if qty > 0 {
			next := old
			next.Order, next.ExtID, next.Price = int64(len(a.rows)+1), link, decimal.New(price, -5).String()
			next.Action, next.Remaining = 1, int64(qty)
			a.appendRow(next)
			a.active[next.Order] = next
			a.acceptWorking(twime.NewOrderSingleResponse{ClOrdID: id, OrderID: next.Order, Price: price, SecurityID: a.instrument,
				OrderQty: qty, TradingSessionID: AccountSession, ClOrdLinkID: link, Side: twime.Side(next.Side)})
			successor := a.working[next.Order]
			successor.Quantity += filled
			a.working[next.Order] = successor
			ack = twime.OrderReplaceResponse{ClOrdID: id, Timestamp: canceled.Timestamp, OrderID: next.Order, PrevOrderID: prev,
				Flags: twime.FlagReplace, Price: price, OrderQty: qty, TradingSessionID: AccountSession, ClOrdLinkID: link, ComplianceID: twime.ComplianceID(b[36])}
		}
		if a.loseReplace {
			a.loseReplace = false
			g.Record(ack)
			g.Drop()
		} else {
			g.Push(ack)
		}
	case twime.TemplateOrderCancelRequest:
		if len(b) < twime.BlockLengthOrderCancelRequest || string(b[21:28]) != a.account || int32(binary.LittleEndian.Uint32(b[16:20])) != a.instrument {
			return reject()
		}
		orderID := int64(binary.LittleEndian.Uint64(b[8:16]))
		r, ok := a.active[orderID]
		if !ok {
			return reject()
		}
		if expected, checked := a.cancels[id]; checked {
			delete(a.cancels, id)
			current, valid := a.workingLocked(orderID)
			if !valid || current != expected || r.Remaining != expected.Remaining || r.ExtID != expected.Link {
				return reject()
			}
		}
		g.Push(a.cancelOrder(id, r))
	default:
		return reject()
	}
	return true
}

func (a *AccountGateway) cancelOrder(id uint64, r plaza.Row) twime.OrderCancelResponse {
	delete(a.working, r.Order)
	delete(a.active, r.Order)
	qty := uint32(r.Remaining)
	r.Action, r.Remaining = 0, 0
	a.appendRow(r)
	return twime.OrderCancelResponse{ClOrdID: id, Timestamp: twime.TimestampOf(time.Now()), OrderID: r.Order,
		Flags: twime.FlagCancel, OrderQty: qty, ClOrdLinkID: r.ExtID, TradingSessionID: AccountSession}
}

// FillRemaining моделирует исполнение между запросами клиента. Снимок
// сохраняет предыдущие сделки, включая вход перед адресным выходом.
func (a *AccountGateway) FillRemaining(expected WorkingOrder) bool {
	return a.fill(expected, expected.Remaining, false, false)
}

// FillOne оставляет как минимум один контракт для последующей отмены.
func (a *AccountGateway) FillOne(expected WorkingOrder) bool {
	return expected.Remaining > 1 && a.fill(expected, 1, false, false)
}

// RecordEqualFillsAfterDrop записывает два частичных исполнения и повтор
// первого только в историю TWIME. В Plaza остаются ровно две сделки.
func (a *AccountGateway) RecordEqualFillsAfterDrop(expected WorkingOrder) bool {
	return expected.Remaining == 3 && a.fill(expected, 1, true, false)
}

// PublishFill отправляет отчёт по открытому соединению и сохраняет его для Recovery.
func (a *AccountGateway) PublishFill(expected WorkingOrder) bool {
	return a.fill(expected, expected.Remaining, false, true)
}

// PublishPartialFill executes part of a working order and publishes the 7019.
func (a *AccountGateway) PublishPartialFill(expected WorkingOrder, qty int64) bool {
	return qty > 0 && qty < expected.Remaining && a.fill(expected, qty, false, true)
}

func (a *AccountGateway) fill(expected WorkingOrder, qty int64, repeatFirst, publish bool) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	current, ok := a.workingLocked(expected.OrderID)
	row, active := a.active[expected.OrderID]
	if !ok || !active || qty <= 0 || qty > current.Remaining || current != expected || row.Remaining != current.Remaining || row.ExtID != current.Link || a.fillOne {
		return false
	}
	// A successor inherits the chain's fills even when its OrderID changes.
	// Only a new cycle must pass the single-contract round-trip checks.
	continuation := publish && current.Quantity > current.Remaining
	if n := len(a.deals); n > 0 && !continuation {
		last := a.deals[n-1]
		if repeatFirst || !publish && n != 1 || len(a.active) != 1 || last.Quantity != 1 || current.Quantity != 1 || qty != 1 {
			return false
		}
		if n%2 == 1 {
			if a.position.Quantity != 1 || last.BuyOrder <= 0 || last.BuyOrder == row.Order || current.Side != "sell" {
				return false
			}
		} else if a.position.Quantity != 0 || last.SellOrder <= 0 || last.SellOrder == row.Order || current.Side != "buy" {
			return false
		}
	}
	price, err := decimal.NewFromString(row.Price)
	if err != nil {
		return false
	}
	// workingLocked подтвердил совпадение ClientID и положительной ссылки.
	ack := twime.NewOrderSingleResponse{ClOrdID: uint64(row.ExtID), Price: price.Shift(5).IntPart(), Side: twime.Side(row.Side), Flags: twime.FlagDay}
	first := a.execute(row, ack, uint32(qty))
	if publish {
		a.Push(first)
	} else {
		a.Record(first)
	}
	if repeatFirst {
		a.Record(a.execute(a.active[row.Order], ack, 1))
		a.Record(first)
	}
	return true
}

// Вызывается под блокировкой счёта. Номера ревизий независимы для каждой таблицы.
func (a *AccountGateway) execute(order plaza.Row, ack twime.NewOrderSingleResponse, qty uint32) twime.ExecutionSingleReport {
	order.Action = 2
	order.Remaining -= int64(qty)
	if order.Remaining == 0 {
		delete(a.active, order.Order)
		delete(a.working, order.Order)
	} else {
		a.active[order.Order] = order
		w := a.working[order.Order]
		w.Remaining = order.Remaining
		a.working[order.Order] = w
	}
	a.appendRow(order)
	id := int64(len(a.deals)) + 1
	deal := plaza.Row{ID: id, Rev: id, Deal: id, Session: order.Session, Instrument: order.Instrument, Price: order.Price, Quantity: int64(qty)}
	if ack.Side == twime.SideBuy {
		deal.BuyOrder = order.Order
		a.position.Quantity += int64(qty)
	} else {
		deal.SellOrder = order.Order
		a.position.Quantity -= int64(qty)
	}
	a.deals = append(a.deals, deal)
	a.position.Rev++
	return twime.ExecutionSingleReport{
		ClOrdID: ack.ClOrdID, Timestamp: twime.TimestampOf(time.Now()), OrderID: order.Order, TrdMatchID: deal.Deal,
		Flags: ack.Flags, LastPx: ack.Price, LastQty: qty, OrderQty: uint32(order.Remaining),
		TradingSessionID: order.Session, ClOrdLinkID: order.ExtID, SecurityID: order.Instrument, Side: ack.Side,
	}
}

func (a *AccountGateway) appendRow(r plaza.Row) {
	r.ID = int64(len(a.rows) + 1)
	r.Rev = r.ID
	a.rows = append(a.rows, r)
}

// AdmissionReject — локальный код отказа модели до изменения счёта.
const AdmissionReject int32 = -65001

type orderPermit struct {
	revision      int64
	expires       time.Time
	marketCurrent func() bool
}

// RequireOrderPermit связывает одно условие с известным ClOrdID до запроса TWIME.
// Запоздавший кадр сохраняет то же условие и после тайм-аута HTTP-клиента.
func (a *AccountGateway) RequireOrderPermit(id uint64, revision int64, expires time.Time) bool {
	return a.RequireOrderPermitWithMarket(id, revision, expires, nil)
}

// RequireOrderPermitWithMarket повторно проверяет публичное окно в момент решения
// по кадру TWIME под блокировкой счёта. marketCurrent читает только источник
// рынка и не должен обращаться к этому же шлюзу. nil оставляет модельный рынок.
func (a *AccountGateway) RequireOrderPermitWithMarket(id uint64, revision int64, expires time.Time, marketCurrent func() bool) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, exists := a.permits[id]; exists || a.used[id] || id == 0 || revision < 0 || expires.IsZero() {
		return false
	}
	a.permits[id] = orderPermit{revision: revision, expires: expires, marketCurrent: marketCurrent}
	return true
}

// WriteCapture сериализует три потока в формате plaza.Replay из состояния
// шлюза. Снимок согласован на одной ревизии с журналом.
func (a *AccountGateway) WriteCapture(w io.Writer) error {
	enc := json.NewEncoder(w)
	if err := enc.Encode(plaza.RecordHeader{Version: 1, Account: a.account}); err != nil {
		return err
	}
	if err := a.writeEvents(func(e plaza.Event) error { return enc.Encode(e) }); err != nil {
		return err
	}
	return enc.Encode(plaza.Event{Kind: "end"})
}

func (a *AccountGateway) writeEvents(emit func(plaza.Event) error) error {
	a.mu.Lock()
	rows := append([]plaza.Row(nil), a.rows...)
	deals, position := append([]plaza.Row(nil), a.deals...), a.position
	a.mu.Unlock()
	for _, s := range []plaza.Stream{plaza.Book, plaza.Trades, plaza.Positions} {
		events := []plaza.Event{{Stream: s, Kind: "life", Value: a.life}, {Stream: s, Kind: "begin"}}
		row := func(table string, r plaza.Row) {
			events = append(events, plaza.Event{Stream: s, Kind: "row", Table: table, Row: &r})
		}
		switch s {
		case plaza.Book:
			row("info", plaza.Row{ID: 1, Rev: 1, Publication: 1, TradesLife: a.life, TradesRev: 0})
		case plaza.Trades:
			row("sys_events", plaza.Row{ID: 1, Rev: 1, Session: AccountSession})
			for _, r := range rows {
				row("orders_log", r)
			}
			for _, deal := range deals {
				row("user_deal", deal)
			}
		case plaza.Positions:
			row("position", position)
		}
		events = append(events, plaza.Event{Stream: s, Kind: "commit"}, plaza.Event{Stream: s, Kind: "online"})
		for _, e := range events {
			if err := emit(e); err != nil {
				return err
			}
		}
	}
	return nil
}

// RecordSessionReady добавляет служебное сообщение до входа клиента.
// Нужен для проверки пересечения хвоста из пяти сообщений с полной историей.
func (a *AccountGateway) RecordSessionReady(id int64) {
	a.Record(twime.SystemEvent{Timestamp: twime.TimestampOf(time.Now()), EventID: id, TradingSessionID: AccountSession, TradSesEvent: twime.TradSesEventSessionDataReady})
}
