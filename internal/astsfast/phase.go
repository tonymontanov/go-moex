package astsfast

import (
	"errors"
	"fmt"
	"time"
)

// Transition фиксирует момент, когда событие стало известно при разборе
// записи. Для снимка это конец сборки. Его собственное время — начало W.
type Transition struct {
	At           time.Time `json:"at"`
	Kind         string    `json:"kind"`
	State        string    `json:"state"`
	Sequence     uint32    `json:"sequence"`
	FirstMissing uint32    `json:"first_missing,omitempty"`
	Code         int64     `json:"code,omitempty"`
	Period       string    `json:"period,omitempty"`
	Report       int64     `json:"report,omitempty"`
}

const (
	blocked  = "blocked"
	waiting  = "waiting"
	baseline = "baseline"
	verified = "verified"
)

// Phase описывает доказанность архивного среза, а не торговый допуск.
// Алгоритм получает только сообщения, прошедшие объединение A/B.
type Phase struct {
	State                       string `json:"state"`
	verifiedAt                  time.Time
	History                     []Transition `json:"history"`
	securityKnown, normal       bool
	disconnected, closed, ended bool
	changed                     uint64
	gapThrough                  int64
}

func sendingTime(raw uint64) (time.Time, error) {
	stamp := fmt.Sprintf("%018d", raw)
	return time.Parse("060102150405.000000", stamp[:12]+"."+stamp[12:])
}

func (p *Phase) record(m Message, kind, state string, code int64, period string, report int64) error {
	if len(p.History) >= maxEntries {
		return errors.New("превышен лимит переходов ASTS")
	}
	at, err := sendingTime(m.SendingTime)
	if err != nil {
		return err
	}
	p.State = state
	p.History = append(p.History, Transition{At: at, Kind: kind, State: state, Sequence: m.Sequence, Code: code, Period: period, Report: report})
	return nil
}

func (p *Phase) ready(d *Instrument) bool {
	return !p.closed && !p.ended && !p.disconnected && p.securityKnown && p.normal && d != nil && d.Status == 17 && d.Period == "N"
}

func (p *Phase) invalidate(m Message, d *Instrument, kind string, code int64, period string) error {
	// При равенстве времени завершения снимка и события между
	// потоками нет доказанного порядка.
	if !p.verifiedAt.IsZero() {
		at, err := sendingTime(m.SendingTime)
		if err != nil {
			return err
		}
		if at.Equal(p.verifiedAt) {
			p.verifiedAt = time.Time{}
		}
	}
	p.changed = m.SendingTime
	state := blocked
	if p.ready(d) {
		state = waiting
	}
	return p.record(m, kind, state, code, period, 0)
}

func sameTerms(a, b *Instrument) bool {
	return a != nil && b != nil && a.Board == b.Board && a.Period == b.Period && a.Status == b.Status &&
		a.Tick.Equal(b.Tick) && a.RoundLot.Equal(b.RoundLot) && a.LotDivider == b.LotDivider &&
		a.Currency == b.Currency && a.SettlementCurrency == b.SettlementCurrency
}

// События h относятся к рынку, f — к паре режим/инструмент. После
// разрыва связи начало сессии само по себе связь не восстанавливает.
func (p *Phase) status(m Message, d *Instrument) error {
	if m.Template == SecurityStatus {
		p.securityKnown = true
		p.normal = m.SecurityStatus == 17 && m.Period == "N" && m.Auction <= 0
		return p.invalidate(m, d, "security", m.SecurityStatus, m.Period)
	}
	switch m.TradingStatus {
	case 100, 102:
		p.disconnected = false
	case 101:
		p.disconnected = true
	case 103:
		*p = Phase{State: blocked}
		return errors.New("перезапуск торговой системы ASTS: требуется новый разбор с пустым состоянием")
	case 105, 107, 111, 113:
		p.closed = false
	case 106, 108, 112, 114:
		p.closed = true
	case 109:
		p.ended = true
	default:
		p.State, p.verifiedAt = blocked, time.Time{}
		return fmt.Errorf("неподдержанный статус рынка ASTS %d", m.TradingStatus)
	}
	return p.invalidate(m, d, "market", m.TradingStatus, "")
}

func (p *Phase) snapshot(m Message, r *Review, ref *Reference, matched bool) error {
	// Подтверждение относится к последнему полному W. Более поздний
	// разрыв запрещает считать поток сверенным, но не меняет прошлый W.
	p.verifiedAt = time.Time{}
	// Равенство времени между потоками не доказывает предшествования.
	// Переход внутри фрагментов тоже требует следующего целого W.
	if r.lastTime <= p.changed || !p.ready(ref.atSnapshot) || !sameTerms(ref.atSnapshot, ref.Latest) || r.watermark < p.gapThrough {
		return nil
	}
	if r.lastStatus != 17 || r.lastConnection != 100 {
		p.changed = m.SendingTime
		return p.record(m, "snapshot", blocked, r.lastStatus, "", r.LastReport)
	}
	state := baseline
	if p.State == verified || (p.State == baseline && matched) {
		state = verified
	}
	if r.awaitingCheck {
		state = baseline
	}
	if state == verified {
		at, err := sendingTime(m.SendingTime)
		if err != nil {
			return err
		}
		p.verifiedAt = at
	}
	if p.State == state {
		return nil
	}
	return p.record(m, "snapshot", state, r.lastStatus, "", r.LastReport)
}
