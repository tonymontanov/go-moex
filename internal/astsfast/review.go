package astsfast

import (
	"errors"
	"fmt"
	"slices"
)

const maxEntries = 250000

type book map[string]Entry

func equal(a, b Entry) bool {
	return a.Session == b.Session && a.Kind == b.Kind && a.Status == b.Status && a.Price.Equal(b.Price) && a.Quantity.Equal(b.Quantity)
}

func (b book) apply(e Entry) error {
	if e.Kind == "J" && e.ID == "" && e.Action == 0 {
		clear(b)
		return nil
	}
	if (e.Kind != "0" && e.Kind != "1") || e.ID == "" {
		return fmt.Errorf("тип %q или идентификатор %q", e.Kind, e.ID)
	}
	old, exists := b[e.ID]
	switch e.Action {
	case 0:
		if exists || len(b) >= maxEntries {
			return errors.New("повтор заявки или превышен лимит книги")
		}
	case 1, 2:
		if !exists || old.Kind != e.Kind {
			return errors.New("неизвестная заявка или смена стороны")
		}
		if e.Action == 2 {
			delete(b, e.ID)
			return nil
		}
	default:
		return fmt.Errorf("неизвестное действие %d", e.Action)
	}
	if !e.Price.IsPositive() || !e.Quantity.IsPositive() {
		return errors.New("нет цены или количества")
	}
	b[e.ID] = e
	return nil
}

// Recovery связывает пропуск инструмента с базой и первой успешной
// сверкой после неё. Время дано по первому фрагменту соответствующего W.
type Recovery struct {
	Previous, Missing, Base int64
	BaseTime                uint64 `json:",string"`
	Confirmed               int64  `json:",omitempty"`
	ConfirmedTime           uint64 `json:",string,omitempty"`
}

// Review сравнивает только подтверждённые границы двух полных снимков.
// Обновления вне интервала остаются за пределами доказанной последовательности.
type Review struct {
	RecoveryHistory            []Recovery `json:",omitempty"`
	lastTime                   uint64
	lastStatus, lastConnection int64
	// Без явного выбора восстановления пропуск RptSeq всегда завершает проверку.
	AllowRecovery                                       bool `json:"-"`
	Recoveries                                          int
	SkippedReports                                      int64
	FirstLostReport                                     int64
	RecoveredAt                                         int64
	awaitingCheck                                       bool
	gaps                                                []gap
	Board, Symbol                                       string
	Snapshots, Matched, Applied, Duplicates, Incomplete int
	FirstReport, LastReport                             int64
	Orders                                              int
	pending                                             map[int64]Entry
	current, assembling                                 book
	start                                               Message
	watermark                                           int64
	next                                                uint32
	empty                                               bool
}

func (r *Review) Feed(m Message) error {
	if !m.Snapshot {
		for _, e := range m.Entries {
			if e.Board != r.Board || e.Symbol != r.Symbol {
				continue
			}
			if e.Report <= 0 {
				return errors.New("нет RptSeq обновления")
			}
			if r.current != nil && e.Report <= r.LastReport {
				return fmt.Errorf("позднее обновление %d после снимка %d", e.Report, r.LastReport)
			}
			if r.pending == nil {
				r.pending = make(map[int64]Entry)
			}
			if prev, ok := r.pending[e.Report]; ok {
				if !equal(prev, e) || prev.ID != e.ID || prev.Action != e.Action || prev.Sequence != e.Sequence {
					return fmt.Errorf("разные обновления %d", e.Report)
				}
				r.Duplicates++
				continue
			}
			if len(r.pending) >= maxEntries {
				return errors.New("превышен лимит обновлений между снимками")
			}
			r.pending[e.Report] = e
		}
		return nil
	}
	wasAssembling := r.assembling != nil
	if wasAssembling && (m.First || m.Sequence != r.next || m.Board != r.Board || m.Symbol != r.Symbol || m.Report != r.start.Report || m.Watermark != r.start.Watermark || m.TradingStatus != r.start.TradingStatus || m.SecurityStatus != r.start.SecurityStatus) {
		r.Incomplete++
		r.assembling = nil
	}
	if m.Board != r.Board || m.Symbol != r.Symbol {
		return nil
	}
	if m.First {
		r.assembling = make(book)
		r.start = m
		r.empty = false
	}
	if r.assembling == nil {
		// Продолжение целевого W без начала также лишает доверия прежнюю фазу.
		if !wasAssembling {
			r.Incomplete++
		}
		return nil
	}
	if len(m.Entries) == 0 || m.Watermark < 0 {
		return errors.New("снимок без записей или номера потока")
	}
	r.next = m.Sequence + 1
	for _, e := range m.Entries {
		if r.empty || (e.Kind == "J" && len(r.assembling) != 0) {
			return errors.New("маркер пустой книги вместе с заявками")
		}
		r.empty = e.Kind == "J"
		e.Action = 0
		if err := r.assembling.apply(e); err != nil {
			return fmt.Errorf("снимок %d: %w", m.Sequence, err)
		}
	}
	if !m.Last {
		return nil
	}
	return r.compare(m.Report)
}

type gap struct{ first, last int64 }

func (r *Review) noteGap(first, last uint32) error {
	if !r.AllowRecovery {
		return nil
	}
	if len(r.gaps) >= maxEntries {
		return errors.New("превышен лимит разрывов до снимка")
	}
	r.gaps = append(r.gaps, gap{int64(first), int64(last)})
	return nil
}

// Для каждой дыры в RptSeq нужен разрыв между пакетами соседних записей
// инструмента. Один пропуск потока не оправдывает произвольные дыры.
// Обходим только реально принятые номера, даже если RptSeq снимка огромен.
func (r *Review) canRecover(report int64) bool {
	if !r.AllowRecovery || len(r.gaps) == 0 {
		return false
	}
	numbers := make([]int64, 0, len(r.pending)+1)
	for n := range r.pending {
		if n <= report {
			numbers = append(numbers, n)
		}
	}
	slices.Sort(numbers)
	numbers = append(numbers, report+1)
	previous, lo := r.LastReport, r.watermark
	gaps := r.gaps
	for _, n := range numbers {
		next := r.start.Watermark + 1
		if n <= report {
			next = int64(r.pending[n].Sequence)
			if next <= r.watermark || next < lo || next > r.start.Watermark {
				return false
			}
		}
		if n > previous+1 {
			for len(gaps) > 0 && gaps[0].last <= lo {
				gaps = gaps[1:]
			}
			if len(gaps) == 0 || gaps[0].first <= lo || gaps[0].first >= next {
				return false
			}
		}
		previous, lo = n, next
	}
	return true
}

func (r *Review) compare(report int64) error {
	if r.current == nil {
		r.FirstReport = report
		for n := range r.pending {
			if n <= report {
				delete(r.pending, n)
			}
		}
	} else {
		if r.start.Watermark < r.watermark {
			return errors.New("сброс номера потока")
		}
		if report < r.LastReport {
			return fmt.Errorf("сброс RptSeq %d → %d", r.LastReport, report)
		}
		var missing int64
		for n := r.LastReport + 1; n <= report; n++ {
			if _, ok := r.pending[n]; !ok {
				missing = n
				break
			}
		}
		if missing != 0 {
			if !r.canRecover(report) {
				return fmt.Errorf("пропуск RptSeq %d между снимками %d и %d", missing, r.LastReport, report)
			}
			if r.Recoveries == 0 {
				r.FirstLostReport = missing
			}
			if len(r.RecoveryHistory) >= maxEntries {
				return errors.New("превышен лимит восстановлений ASTS")
			}
			r.RecoveryHistory = append(r.RecoveryHistory, Recovery{Previous: r.LastReport, Missing: missing, Base: report, BaseTime: r.start.SendingTime})
			r.Recoveries++
			r.SkippedReports += report - r.LastReport
			r.RecoveredAt = report
			r.awaitingCheck = true
			for n := range r.pending {
				if n <= report {
					delete(r.pending, n)
				}
			}
		} else if err := r.verify(report); err != nil {
			return err
		}
	}
	for len(r.gaps) > 0 && r.gaps[0].last <= r.start.Watermark {
		r.gaps = r.gaps[1:]
	}
	r.current = r.assembling
	r.assembling = nil
	r.Snapshots++
	r.lastTime, r.lastStatus, r.lastConnection = r.start.SendingTime, r.start.SecurityStatus, r.start.TradingStatus
	r.LastReport = report
	r.watermark = r.start.Watermark
	r.Orders = len(r.current)
	return nil
}

func (r *Review) verify(report int64) error {
	previous := r.watermark
	for n := r.LastReport + 1; n <= report; n++ {
		e := r.pending[n]
		seq := int64(e.Sequence)
		if seq <= r.watermark || seq < previous || seq > r.start.Watermark {
			return fmt.Errorf("RptSeq %d: пакет %d вне границ %d–%d", n, e.Sequence, r.watermark, r.start.Watermark)
		}
		previous = seq
		if err := r.current.apply(e); err != nil {
			return fmt.Errorf("RptSeq %d, заявка %s: %w", n, e.ID, err)
		}
		delete(r.pending, n)
		r.Applied++
	}
	if len(r.current) != len(r.assembling) {
		return fmt.Errorf("RptSeq %d: получено %d заявок, в снимке %d", report, len(r.current), len(r.assembling))
	}
	for id, e := range r.assembling {
		if actual, ok := r.current[id]; !ok || !equal(actual, e) {
			return fmt.Errorf("RptSeq %d: расхождение заявки %s, расчёт %v, снимок %v", report, id, actual, e)
		}
	}
	if report > r.LastReport {
		r.Matched++
		if r.awaitingCheck {
			event := &r.RecoveryHistory[len(r.RecoveryHistory)-1]
			event.Confirmed, event.ConfirmedTime = report, r.start.SendingTime
		}
		r.awaitingCheck = false
	}
	return nil
}

func (r *Review) Finish() error {
	if r.awaitingCheck {
		return errors.New("после восстановления нужен следующий снимок с изменениями")
	}
	if r.assembling != nil {
		r.Incomplete++
		r.assembling = nil
	}
	if r.Matched == 0 {
		return errors.New("нужны два полных снимка с обновлениями между ними")
	}
	// Последний участок нельзя подтвердить по снимку, но уже известную
	// потерю в нём нельзя скрывать за успешной предыдущей сверкой.
	for n := r.LastReport + 1; n <= r.LastReport+int64(len(r.pending)); n++ {
		if _, ok := r.pending[n]; !ok {
			return fmt.Errorf("пропуск RptSeq %d после последнего полного снимка %d", n, r.LastReport)
		}
	}
	return nil
}

func (r *Review) Tail() int { return len(r.pending) }
