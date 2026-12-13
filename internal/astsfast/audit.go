package astsfast

import "errors"

type instrumentKey struct{ board, symbol string }
type cursor struct {
	report int64
	packet uint32
}

// ReportGap — скачок RptSeq между двумя полученными обновлениями одного
// инструмента. Совпадение с сетевой дырой не раскрывает содержимое пакета.
type ReportGap struct {
	Board, Symbol              string
	Previous, Next             int64
	PreviousPacket, NextPacket uint32
	LastMissingPacket          uint32 `json:",omitempty"`
}

// ReportAudit проверяет только внутренние интервалы обновлений OLR,
// без предположений о начале записи или последнем номере инструмента.
type ReportAudit struct {
	Instruments, Unscoped, NonIncreasing, Gaps, WithPacketLoss int
	Examples                                                   []ReportGap `json:",omitempty"`
	seen                                                       map[instrumentKey]cursor
	lastMissing                                                uint32
}

func (a *ReportAudit) observe(m Message) error {
	if a.seen == nil {
		a.seen = make(map[instrumentKey]cursor)
	}
	for _, e := range m.Entries {
		if e.Report <= 0 || e.Symbol == "" || e.Board == "" {
			a.Unscoped++
			continue
		}
		key := instrumentKey{e.Board, e.Symbol}
		prev, ok := a.seen[key]
		switch {
		case !ok:
			if len(a.seen) >= maxEntries {
				return errors.New("превышен лимит инструментов OLR")
			}
			a.Instruments++
		case e.Report <= prev.report:
			a.NonIncreasing++
		case e.Report > prev.report+1:
			gap := ReportGap{Board: e.Board, Symbol: e.Symbol, Previous: prev.report, Next: e.Report, PreviousPacket: prev.packet, NextPacket: m.Sequence}
			a.Gaps++
			if a.lastMissing > prev.packet && a.lastMissing < m.Sequence {
				a.WithPacketLoss++
				gap.LastMissingPacket = a.lastMissing
			}
			if len(a.Examples) < 16 {
				a.Examples = append(a.Examples, gap)
			}
		}
		a.seen[key] = cursor{e.Report, m.Sequence}
	}
	return nil
}
