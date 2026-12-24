package plaza

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// ClearingProof содержит только метаданные подтверждённых строк и событий.
// Номера ревизий сравнимы только внутри одной таблицы и одного поколения.
type ClearingProof struct {
	Account          string        `json:"account"`
	Date             string        `json:"clearing_date"`
	ClearingSession  int32         `json:"clearing_session"`
	PartSession      int32         `json:"part_session"`
	ClearingLife     int64         `json:"clearing_life"`
	PartLife         int64         `json:"part_life"`
	ClearingRevision int64         `json:"money_clearing_revision"`
	PartRevision     int64         `json:"part_revision"`
	MoneyMoment      string        `json:"date_money_clearing"`
	PartMoment       string        `json:"part_moment"`
	Started          ClearingEvent `json:"clearing_started"`
	ClearingReady    ClearingEvent `json:"clearing_data_ready"`
	PartReady        ClearingEvent `json:"session_data_ready"`
}

type ClearingEvent struct {
	ID   int64  `json:"event_id"`
	Time string `json:"server_time"`
}

// ClearingDiagnostics различает строки старта из снимка, между ONLINE
// и в живом потоке. Первые две группы не участвуют в доказательстве.
type ClearingDiagnostics struct {
	PartOnline, CLROnline                                              bool
	SnapshotStarts, BetweenStarts, LiveStarts                          uint64
	StartInvalidID, StartWrongName, StartWrongSession, StartWrongDate  uint64
	CLREvents, CLRType3, InvalidID, WrongName, WrongSession, WrongDate uint64
	PARTType1                                                          uint64
	Started, CLRReady, MoneyCaptured, PARTReady                        bool
}

func (o *ClearingObservation) Diagnostics() ClearingDiagnostics {
	d := o.diagnostics
	d.PartOnline, d.CLROnline = o.replica.states[Participant].online, o.replica.states[Clearing].online
	d.Started = o.start.seq != 0
	d.CLRReady = o.clrReady.seq != 0
	d.MoneyCaptured = o.money.seq != 0
	d.PARTReady = o.partReady.seq != 0
	return d
}

type ClearingObservation struct {
	early                             [2]uint64
	diagnostics                       ClearingDiagnostics
	replica                           *Replica
	date                              string
	closing, opening                  int32
	seq, lastCLRMarker                uint64
	committed                         map[Stream]uint64
	start, clrReady, partReady, money Row
	part                              FundsSnapshot
	failure                           error
}

// Only PART and CLR need the extended sys_events layout for clearing.
// In particular, TRADE on the same connection uses just sess_id.
func clearingStream(name Stream) bool {
	return name == Participant || name == Clearing
}

func NewClearingObservation(account, date string, closing, opening int32) (*ClearingObservation, error) {
	if len(account) != 7 || closing <= 0 || opening < 0 {
		return nil, fmt.Errorf("invalid account or expected session")
	}
	if _, err := time.Parse(time.DateOnly, date); err != nil {
		return nil, fmt.Errorf("invalid clearing date")
	}
	r := &Replica{clearing: true, account: account, states: make(map[Stream]*streamState)}
	r.reset(Clearing, 0)
	r.reset(Participant, 0)
	return &ClearingObservation{replica: r, date: date, closing: closing, opening: opening, committed: make(map[Stream]uint64)}, nil
}

// Apply наблюдает только события, реально доставленные после ONLINE обеих
// подписок. У снимка и истории до ONLINE нет доказательства непрерывности.
func (o *ClearingObservation) Apply(e Event) error {
	if o.failure != nil {
		return o.failure
	}
	o.failure = o.apply(e)
	return o.failure
}

func (o *ClearingObservation) apply(e Event) error {
	s := o.replica.states[e.Stream]
	if s == nil {
		return fmt.Errorf("unexpected clearing stream")
	}
	if e.Kind == "close" || e.Kind == "life" && s.life != 0 || e.Kind == "clear" && e.Value == math.MaxInt64 && s.online {
		return fmt.Errorf("%s: discontinuity during clearing observation", e.Stream)
	}
	if e.Kind == "row" && e.Row != nil && o.replica.states[Clearing].online && o.replica.states[Participant].online {
		o.seq++
		row := *e.Row
		row.seq = o.seq
		e.Row = &row
	}
	if err := o.replica.Apply(e); err != nil {
		return err
	}
	if e.Stream == Participant {
		switch e.Kind {
		case "row":
			if e.Table == "sys_events" && e.Row.eventType == 5 && !e.Row.Removed && e.Row.seq == 0 {
				if s.online || o.replica.states[Clearing].online {
					o.early[1]++
				} else {
					o.early[0]++
				}
			}
		case "commit":
			o.diagnostics.SnapshotStarts += o.early[0]
			o.diagnostics.BetweenStarts += o.early[1]
			o.early = [2]uint64{}
		case "rollback":
			o.early = [2]uint64{}
		}
	}
	if e.Kind != "commit" {
		return nil
	}
	prev := o.committed[e.Stream]
	o.committed[e.Stream] = o.seq
	for _, event := range s.rows("sys_events") {
		if event.seq <= prev {
			continue
		}
		if e.Stream == Clearing {
			o.diagnostics.CLREvents++
		}
		// Соседний клиринг либо другой переход сессии разрывает цепочку.
		// Встреченный до начала целевого клиринга архив не участвует.
		switch {
		case e.Stream == Participant && event.eventType == 5:
			d := &o.diagnostics
			d.LiveStarts++
			if event.eventID <= 0 {
				d.StartInvalidID++
			}
			if event.eventName != "clearing_started" {
				d.StartWrongName++
			}
			if event.Session != o.closing {
				d.StartWrongSession++
			}
			if !o.onDate(event) {
				d.StartWrongDate++
			}
			if o.start.seq != 0 || o.partReady.seq != 0 {
				return fmt.Errorf("another clearing started during observation")
			}
			if o.matches(event, "clearing_started", o.closing) {
				o.start = event
			}
		case e.Stream == Participant && event.eventType == 1:
			o.diagnostics.PARTType1++
			if o.start.seq == 0 {
				continue
			}
			if event.Session <= 0 || o.opening > 0 && event.Session != o.opening ||
				!o.matches(event, "session_data_ready", event.Session) || o.partReady.seq != 0 {
				return fmt.Errorf("unexpected PART session readiness")
			}
			funds, ok := o.replica.ParticipantFunds()
			if !ok || funds.Moment > event.exchangeMoment {
				return fmt.Errorf("PART funds unavailable at session readiness")
			}
			o.partReady, o.part = event, funds
		case e.Stream == Clearing && event.eventType == 3:
			d := &o.diagnostics
			d.CLRType3++
			if event.eventID <= 0 {
				d.InvalidID++
			}
			if event.eventName != "clearing_data_ready" {
				d.WrongName++
			}
			if event.Session != o.closing {
				d.WrongSession++
			}
			if !o.onDate(event) {
				d.WrongDate++
			}
			previousMarker := o.lastCLRMarker
			o.lastCLRMarker = event.seq
			if o.clrReady.seq != 0 {
				return fmt.Errorf("ambiguous clearing readiness")
			}
			if !o.matches(event, "clearing_data_ready", o.closing) {
				continue
			}
			// Закрытый снимок на барьере CLR; более поздние строки не подтверждают его.
			for _, row := range s.rows("money_clearing") {
				if row.seq <= previousMarker || row.seq > event.seq || !o.onDate(row) || row.exchangeMoment > event.exchangeMoment {
					continue
				}
				if o.money.seq != 0 {
					return fmt.Errorf("ambiguous clearing money rows")
				}
				o.money = row
			}
			o.clrReady = event
		}
	}
	return nil
}

func (o *ClearingObservation) onDate(r Row) bool {
	return strings.HasPrefix(r.exchangeMoment, o.date+"T")
}
func (o *ClearingObservation) matches(r Row, message string, session int32) bool {
	return r.eventID > 0 && r.eventName == message && r.Session == session && o.onDate(r)
}

// Status объясняет ожидание без публикации сумм и клиентских строк.
func (o *ClearingObservation) Status() string {
	switch {
	case o.failure != nil:
		return "observation failed"
	case !o.replica.states[Clearing].online || !o.replica.states[Participant].online:
		return "waiting for CLR and PART ONLINE"
	case o.start.seq == 0:
		return "waiting for PART clearing_started"
	case o.clrReady.seq == 0:
		return "waiting for CLR clearing_data_ready"
	case o.money.seq == 0:
		return "matching live money_clearing row absent at CLR readiness"
	case o.partReady.seq == 0:
		return "waiting for PART session_data_ready"
	default:
		return "validating publication times and transaction boundaries"
	}
}

// Proof связывает время формирования строки CLR с началом клиринга и двумя
// публикациями. Порядок доставки между разными подписками не задаёт причинность.
func (o *ClearingObservation) Proof() (ClearingProof, bool) {
	if o.failure != nil || o.start.seq == 0 || o.money.seq == 0 || o.clrReady.seq == 0 || o.partReady.seq == 0 ||
		o.replica.states[Clearing].tx || o.replica.states[Participant].tx ||
		o.start.eventID == o.clrReady.eventID || o.start.eventID == o.partReady.eventID || o.clrReady.eventID == o.partReady.eventID ||
		o.start.exchangeMoment > o.money.exchangeMoment || o.money.exchangeMoment > o.partReady.exchangeMoment {
		return ClearingProof{}, false
	}
	event := func(r Row) ClearingEvent { return ClearingEvent{r.eventID, r.exchangeMoment} }
	return ClearingProof{Account: o.replica.account, Date: o.date, ClearingSession: o.closing, PartSession: o.partReady.Session,
		ClearingLife: o.replica.states[Clearing].life, PartLife: o.part.Life, ClearingRevision: o.money.Rev, PartRevision: o.part.Revision,
		MoneyMoment: o.money.exchangeMoment, PartMoment: o.part.Moment, Started: event(o.start), ClearingReady: event(o.clrReady), PartReady: event(o.partReady)}, true
}
