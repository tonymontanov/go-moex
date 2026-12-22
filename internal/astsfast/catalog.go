package astsfast

import (
	"errors"
	"fmt"

	"github.com/shopspring/decimal"
)

// Instrument — параметры одного Symbol в одном режиме из полного цикла IDF.
type Instrument struct {
	Rule
	Currency, SettlementCurrency string
	Tick                         decimal.Decimal
	Sequence                     uint32
	SendingTime                  uint64 `json:",string"`
}

// Event отражает ровно одно сообщение ISF. Статус рынка и статус бумаги
// относятся к разным сущностям, даже когда передаются в одном потоке.
type Event struct {
	Sequence    uint32
	SendingTime uint64 `json:",string"`
	Template    uint32
	Board       string
	Period      string `json:",omitempty"`
	Code        int64
	Auction     *int64 `json:",omitempty"`
}

type Reference struct {
	Phase                                 Phase
	atSnapshot, atFirst                   *Instrument
	CheckedPrices, PricesBeforeDefinition uint64
	SnapshotStatuses                      map[int64]uint64
	Definitions, Statuses                 LineStats
	CompleteCycles                        int
	Latest                                *Instrument
	Events                                []Event
	active                                bool
	total, received                       int64
	candidate                             *Instrument
}

func (r *Reference) feed(channel feed, m Message, book *Review) error {
	if channel == statuses {
		if m.Template == Heartbeat {
			return nil
		}
		e := Event{Sequence: m.Sequence, SendingTime: m.SendingTime, Template: m.Template, Board: m.Board, Code: m.TradingStatus}
		if m.Template == SecurityStatus {
			if m.Board != book.Board || m.Symbol != book.Symbol {
				return nil
			}
			e.Period, e.Code = m.Period, m.SecurityStatus
			if m.Auction >= 0 {
				e.Auction = &m.Auction
			}
		}
		if len(r.Events) >= maxEntries {
			return errors.New("превышен лимит событий ISF")
		}
		r.Events = append(r.Events, e)
		return nil
	}

	if m.Sequence == 1 {
		if r.active && r.received != 0 {
			return errors.New("новый цикл IDF до завершения предыдущего")
		}
		r.active = true
		r.total, r.received = 0, 0
		r.candidate = nil
	}
	if !r.active && r.CompleteCycles > 0 && m.Template == SecurityDefinition {
		return errors.New("лишнее определение после конца цикла IDF")
	}
	if !r.active || m.Template == Heartbeat {
		return nil
	}
	d := m.Definition
	if r.total == 0 {
		r.total = d.Total
	}
	if d.Total != r.total {
		return errors.New("изменилось число инструментов внутри цикла IDF")
	}
	r.received++
	if m.Symbol == book.Symbol {
		for _, rule := range d.Rules {
			if rule.Board != book.Board {
				continue
			}
			if r.candidate != nil {
				return errors.New("неоднозначный режим инструмента в IDF")
			}
			if !rule.RoundLot.IsPositive() || rule.LotDivider <= 0 || !d.Tick.IsPositive() || d.Currency == "" || d.SettlementCurrency == "" {
				return errors.New("неполные параметры инструмента в IDF")
			}
			r.candidate = &Instrument{Rule: rule, Currency: d.Currency, SettlementCurrency: d.SettlementCurrency, Tick: d.Tick, Sequence: m.Sequence, SendingTime: m.SendingTime}
		}
	}
	if r.received == r.total {
		if r.candidate == nil {
			return fmt.Errorf("в полном цикле IDF нет %s/%s", book.Board, book.Symbol)
		}
		r.Latest = r.candidate
		r.CompleteCycles++
		r.active = false
	}
	return nil
}

func (r *Reference) finish() error {
	if r.Definitions.Missing != 0 || r.Statuses.Missing != 0 {
		return fmt.Errorf("пропуск справочных данных: IDF %d, ISF %d", r.Definitions.FirstMissing, r.Statuses.FirstMissing)
	}
	if r.CompleteCycles == 0 {
		return errors.New("нет полного цикла IDF")
	}
	if r.Statuses.last == 0 {
		return errors.New("нет потока ISF")
	}
	return nil
}

func (r *Reference) CompletePair() bool {
	return r.Definitions.Both > 0 && r.Statuses.Both > 0 && r.Definitions.Missing == 0 && r.Statuses.Missing == 0
}

// Проверка цены проводится по последнему полностью полученному справочнику.
// Удаление не обязано содержать цену. Присланный позднее шаг не применяется
// к прошлому, даже если следующий цикл содержит ту же запись.
func (r *Reference) checkPrices(m Message, book *Review) error {
	for _, e := range m.Entries {
		if e.Board != book.Board || e.Symbol != book.Symbol || e.Action == 2 || (e.Kind != "0" && e.Kind != "1") {
			continue
		}
		if r.Latest == nil {
			r.PricesBeforeDefinition++
			continue
		}
		if !e.Price.IsPositive() || !e.Price.Mod(r.Latest.Tick).IsZero() {
			return fmt.Errorf("пакет %d: цена %s не кратна шагу %s", m.Sequence, e.Price, r.Latest.Tick)
		}
		r.CheckedPrices++
	}
	return nil
}
