package twime

import (
	"errors"
	"io"
	"sync"

	"github.com/tonymontanov/go-moex/internal/sbe"
)

// Journal записывает только сверенные обезличенные строки. Ошибка журнала
// делает протокол непригодным для сдачи, но не превращает уже отправленную
// команду в отказ и не мешает обработке ответа биржи.
type Journal struct {
	guarded   bool
	mu        sync.Mutex
	dst       io.Writer
	stats     JournalStats
	err       error
	establish uint64
}

type JournalStats struct {
	Sent, Received, ClientBeats, Established, ClientEnds, ServerEnds, Rejections uint64
}

func NewJournal(dst io.Writer) *Journal { return &Journal{dst: dst} }

var ErrJournalBlocked = errors.New("twime: journal failure before transport write")

// NewGuardedJournal запрещает новые заявки и замены, если запись попытки
// не удалась. Служебный обмен и отмены остаются доступны.
func NewGuardedJournal(dst io.Writer) *Journal { return &Journal{dst: dst, guarded: true} }

func (j *Journal) blocks(msgs []Marshaler) bool {
	if !j.guarded || j.err == nil {
		return false
	}
	for _, m := range msgs {
		switch id := m.Template(); id {
		case TemplateOrderCancelRequest, TemplateOrderIcebergCancelRequest, TemplateOrderMassCancelRequest, TemplateOrderMassCancelByBFLimitRequest:
		default:
			if IsTradingTemplate(id) {
				return true
			}
		}
	}
	return false
}

func (j *Journal) Status() (JournalStats, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.stats, j.err
}

func (j *Journal) line(f Frame, m Marshaler, client bool) {
	if j.err != nil {
		return
	}
	line, err := CertificationLine(f, m)
	if err != nil {
		j.err = err
		return
	}
	if j.dst == nil {
		j.err = errors.New("twime: missing journal writer")
		return
	}
	n, err := io.WriteString(j.dst, line+"\n")
	if err != nil || n != len(line)+1 {
		j.err = errors.New("twime: incomplete journal write")
		return
	}
	if client {
		j.stats.Sent++
		if f.Template() == TemplateEstablish {
			j.establish = m.(Establish).Timestamp
		}
		if f.Template() == TemplateSequence && m.(Sequence).NextSeqNo == NullUint64 {
			j.stats.ClientBeats++
		}
		if f.Template() == TemplateTerminate && m.(Terminate).Code == TerminationFinished {
			j.stats.ClientEnds++
		}
	} else {
		j.stats.Received++
		switch f.Template() {
		case TemplateEstablishmentAck:
			ack := m.(EstablishmentAck)
			if j.establish == 0 || ack.RequestTimestamp != j.establish || ack.NextSeqNo == 0 || ack.NextSeqNo == NullUint64 {
				j.err = errors.New("twime: unmatched establishment acknowledgement")
				return
			}
			j.establish = 0
			j.stats.Established++
		case TemplateTerminate:
			if m.(Terminate).Code == TerminationFinished {
				j.stats.ServerEnds++
			}
		case TemplateSessionReject, TemplateFloodReject, TemplateEstablishmentReject, TemplateBusinessMessageReject:
			j.stats.Rejections++
		}
	}
}

// Вызывается под mu для закодированной пачки перед отправкой.
func (j *Journal) sent(b []byte, msgs []Marshaler) {
	for _, m := range msgs {
		h, err := sbe.DecodeHeader(b)
		end := sbe.HeaderSize + int(h.BlockLength)
		if err != nil || end > len(b) {
			j.err = errors.New("twime: malformed journal batch")
			return
		}
		j.line(Frame{Header: h, Body: b[sbe.HeaderSize:end]}, m, true)
		b = b[end:]
	}
	if len(b) != 0 {
		j.err = errors.New("twime: trailing journal data")
	}
}

func (j *Journal) received(f Frame) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return
	}
	m, err := journalMessage(f)
	if err != nil {
		j.err = err
		return
	}
	j.line(f, m, false)
}

func journalMessage(f Frame) (Marshaler, error) {
	switch f.Template() {
	case TemplateEstablishmentAck:
		return f.EstablishmentAck()
	case TemplateEstablishmentReject:
		return f.EstablishmentReject()
	case TemplateSequence:
		return f.Sequence()
	case TemplateTerminate:
		return f.Terminate()
	case TemplateRetransmission:
		return f.Retransmission()
	case TemplateFloodReject:
		return f.FloodReject()
	case TemplateSessionReject:
		return f.SessionReject()
	case TemplateBusinessMessageReject:
		return f.BusinessMessageReject()
	case TemplateNewOrderSingleResponse:
		return f.NewOrderSingleResponse()
	case TemplateNewOrderIcebergResponse:
		return f.NewOrderIcebergResponse()
	case TemplateOrderCancelResponse:
		return f.OrderCancelResponse()
	case TemplateOrderReplaceResponse:
		return f.OrderReplaceResponse()
	case TemplateOrderMassCancelResponse:
		return f.OrderMassCancelResponse()
	case TemplateExecutionSingleReport:
		return f.ExecutionSingleReport()
	case TemplateExecutionMultilegReport:
		return f.ExecutionMultilegReport()
	case TemplateEmptyBook:
		return f.EmptyBook()
	case TemplateSystemEvent:
		return f.SystemEvent()
	}
	return nil, errors.New("twime: unrecognized journal frame")
}

// Guarded сообщает, блокируется ли постановка при ошибке записи попытки.
// Состояние самого журнала возвращает Status.
func (j *Journal) Guarded() bool { return j != nil && j.guarded }
