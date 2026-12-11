package astsfast

import (
	"errors"
	"fmt"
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

// Review сравнивает только подтверждённые границы двух полных снимков.
// Обновления вне интервала остаются за пределами доказанной последовательности.
type Review struct {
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
	if r.assembling != nil && (m.First || m.Sequence != r.next || m.Board != r.Board || m.Symbol != r.Symbol || m.Report != r.start.Report || m.Watermark != r.start.Watermark) {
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
		for n := r.LastReport + 1; n <= report; n++ {
			e, ok := r.pending[n]
			if !ok {
				return fmt.Errorf("пропуск RptSeq %d между снимками %d и %d", n, r.LastReport, report)
			}
			if int64(e.Sequence) <= r.watermark || int64(e.Sequence) > r.start.Watermark {
				return fmt.Errorf("RptSeq %d: пакет %d вне границ %d–%d", n, e.Sequence, r.watermark, r.start.Watermark)
			}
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
		}
	}
	r.current = r.assembling
	r.assembling = nil
	r.Snapshots++
	r.LastReport = report
	r.watermark = r.start.Watermark
	r.Orders = len(r.current)
	return nil
}
func (r *Review) Finish() error {
	if r.assembling != nil {
		r.Incomplete++
		r.assembling = nil
	}
	if r.Matched == 0 {
		return errors.New("нужны два полных снимка с обновлениями между ними")
	}
	return nil
}
func (r *Review) Tail() int { return len(r.pending) }
