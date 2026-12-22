package twimetest

import (
	"strconv"

	"github.com/shopspring/decimal"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// WorkingOrder — состояние модели по событиям TWIME. Не требует чтения
// репликации, не является реализацией запроса активных заявок биржи.
type WorkingOrder struct {
	Life, OrderID             int64
	Account                   string
	Instrument, Session, Link int32
	ClientID, Side, Price     string
	Quantity, Remaining       int64
}

// Учитываем и сохранённый без доставки ACK. Повтор ссылки за всё время
// жизни счёта исключает адресную отмену через этот маршрут.
func (a *AccountGateway) acceptWorking(ack twime.NewOrderSingleResponse) {
	if a.working == nil {
		a.working = make(map[int64]WorkingOrder)
		a.links = make(map[int32]int64)
	}
	if _, seen := a.links[ack.ClOrdLinkID]; seen {
		a.links[ack.ClOrdLinkID] = 0
	} else {
		a.links[ack.ClOrdLinkID] = ack.OrderID
	}
	side := "buy"
	if ack.Side == twime.SideSell {
		side = "sell"
	}
	a.working[ack.OrderID] = WorkingOrder{Life: a.life, Account: a.account, OrderID: ack.OrderID, Instrument: ack.SecurityID, Session: ack.TradingSessionID, Link: ack.ClOrdLinkID, ClientID: strconv.FormatUint(ack.ClOrdID, 10), Side: side, Price: decimal.New(ack.Price, -5).String(), Quantity: int64(ack.OrderQty), Remaining: int64(ack.OrderQty)}
}

func (a *AccountGateway) workingLocked(id int64) (WorkingOrder, bool) {
	w, ok := a.working[id]
	return w, ok && id > 0 && w.Link > 0 && a.links[w.Link] == id && strconv.FormatInt(int64(w.Link), 10) == w.ClientID && w.Remaining > 0
}

func (a *AccountGateway) Working(id int64) (WorkingOrder, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.workingLocked(id)
}

// RequireCancelPermit связывает одноразовый номер команды с точным
// состоянием отправленной заявки. В handle условие проверяется повторно.
func (a *AccountGateway) RequireCancelPermit(id uint64, expected WorkingOrder) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	current, ok := a.workingLocked(expected.OrderID)
	if !ok || expected != current || id == 0 || a.used[id] {
		return false
	}
	if a.cancels == nil {
		a.cancels = make(map[uint64]WorkingOrder)
	}
	if _, exists := a.cancels[id]; exists {
		return false
	}
	a.cancels[id] = expected
	return true
}

// RetireSender проверяет весь диапазон отправителя, включая заявки
// с потерянным подтверждением и неоднозначной ссылкой. Вызывающий
// сериализует выдачу новых разрешений и смену входа на шлюзе.
func (a *AccountGateway) RetireSender(owner int32) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, row := range a.active {
		if row.ExtID>>16 == owner && row.Remaining > 0 {
			return false
		}
	}
	// После тайм-аута HTTP кадр TWIME мог ещё не попасть в handle.
	// Простое удаление разрешения оставило бы путь без проверки ревизии.
	for id := range a.permits {
		if id>>16 == uint64(owner) {
			a.used[id] = true
			delete(a.permits, id)
		}
	}
	return true
}
