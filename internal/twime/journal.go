package twime

import (
	"errors"
	"io"
	"sync"

	"github.com/tonymontanov/go-moex/internal/sbe"
)

const journalCapacity = 4096

// Journal serializes attempts and replies in admission order. Only the
// consumer touches dst. The head remains occupied during a slow Write.
type Journal struct {
	guarded bool
	dst     io.Writer

	mu         sync.Mutex
	progress   *sync.Cond
	ring       []journalEvent
	head, tail uint64
	run        func()
	stats      JournalStats
	failure    error // admission or persistence failed, stop accepting events
	incomplete error // an attempt did not complete, keep collecting evidence
	establish  uint64
}

// A slot owns its bytes. Neither the session buffers nor a caller's
// Marshaler (which could contain pointers) may escape to the consumer.
type journalEvent struct {
	header sbe.MessageHeader
	body   [MaxBlockLength]byte
	client bool
}

// JournalStats separates admitted attempts, complete lines and whole
// frames accepted by Write. None of these proves exchange acceptance.
type JournalStats struct {
	Sent, Received, ClientBeats, Established, ClientEnds, ServerEnds, Rejections uint64
	Enqueued, EnqueuedReceived, Transmitted                                      uint64
	Aborted, TransportErrors, Dropped                                            uint64
}

// ErrJournalBlocked means no part of the batch reached the socket.
var ErrJournalBlocked = errors.New("twime: journal failure before transport write")

var (
	errJournalFull      = errors.New("twime: journal capacity exceeded")
	errJournalFrame     = errors.New("twime: invalid journal frame")
	errJournalAborted   = errors.New("twime: attempt aborted before transport write")
	errJournalTransport = errors.New("twime: incomplete transport write")
)

// NewJournal creates a best-effort journal. Check Status after the session.
func NewJournal(dst io.Writer) *Journal { return newJournal(dst, false, journalCapacity) }

// NewGuardedJournal refuses new orders and replacements when a batch
// cannot be admitted or a previous journal failure is already known.
func NewGuardedJournal(dst io.Writer) *Journal { return newJournal(dst, true, journalCapacity) }

func newJournal(dst io.Writer, guarded bool, capacity int) *Journal {
	j := &Journal{dst: dst, guarded: guarded, ring: make([]journalEvent, capacity)}
	j.progress = sync.NewCond(&j.mu)
	j.run = j.drain
	if dst == nil {
		j.failure = errors.New("twime: missing journal writer")
	}
	return j
}

// Guarded reports whether admission failures block new exposure.
func (j *Journal) Guarded() bool { return j != nil && j.guarded }

// Status waits for all events admitted before the call. Stop the session
// before inspecting or closing dst. A blocked writer can block Status.
func (j *Journal) Status() (JournalStats, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for target := j.tail; j.head < target; {
		j.progress.Wait()
	}
	return j.statusLocked()
}

// Snapshot reads counters and any known error without waiting for I/O.
func (j *Journal) Snapshot() (JournalStats, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.statusLocked()
}

func (j *Journal) statusLocked() (JournalStats, error) {
	if j.failure != nil {
		return j.stats, j.failure
	}
	return j.stats, j.incomplete
}

func (j *Journal) reserve(n int) bool {
	if j.failure == nil && uint64(n) > uint64(len(j.ring))-(j.tail-j.head) {
		j.failure = errJournalFull
	}
	if j.failure != nil {
		j.stats.Dropped += uint64(n)
		return false
	}
	return true
}

// Publish a whole batch under mu. A single consumer exits when idle, so
// callers do not need a separate Close or a permanent worker goroutine.
func (j *Journal) publish(n int) {
	start := j.tail == j.head
	j.tail += uint64(n)
	if start {
		go j.run()
	}
}

func (j *Journal) received(done <-chan struct{}, f Frame) {
	j.mu.Lock()
	defer j.mu.Unlock()
	// A buffered read can finish after the socket has closed. Check
	// under the barrier lock so Done followed by Status fences the sink.
	select {
	case <-done:
		return
	default:
	}
	if !j.reserve(1) {
		return
	}
	if len(f.Body) > MaxBlockLength || len(f.Body) != int(f.Header.BlockLength) {
		j.failure = errJournalFrame
		j.stats.Dropped++
		return
	}
	slot := &j.ring[j.tail%uint64(len(j.ring))]
	slot.header, slot.client = f.Header, false
	copy(slot.body[:], f.Body)
	j.stats.EnqueuedReceived++
	j.publish(1)
}

// sent registers attempts before the final context and permit checks.
// Admission is all-or-nothing, including mixed cancel/new batches.
func (j *Journal) sent(b []byte, msgs []Marshaler) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.reserve(len(msgs)) {
		for i, m := range msgs {
			h, err := sbe.DecodeHeader(b)
			end := sbe.HeaderSize + int(h.BlockLength)
			if err != nil || end > len(b) || h.BlockLength > MaxBlockLength || h.TemplateID != m.Template() {
				j.failure = errJournalFrame
				break
			}
			slot := &j.ring[(j.tail+uint64(i))%uint64(len(j.ring))]
			slot.header, slot.client = h, true
			copy(slot.body[:], b[sbe.HeaderSize:end])
			b = b[end:]
		}
		if len(b) != 0 {
			j.failure = errJournalFrame
		}
		if j.failure == nil {
			j.stats.Enqueued += uint64(len(msgs))
			j.publish(len(msgs))
			return nil
		}
		j.stats.Dropped += uint64(len(msgs))
	}
	if j.guarded {
		for _, m := range msgs {
			switch id := m.Template(); id {
			case TemplateOrderCancelRequest, TemplateOrderIcebergCancelRequest, TemplateOrderMassCancelRequest, TemplateOrderMassCancelByBFLimitRequest:
			default:
				if IsTradingTemplate(id) {
					return ErrJournalBlocked
				}
			}
		}
	}
	return nil
}

func (j *Journal) aborted(n int) {
	j.mu.Lock()
	j.stats.Aborted += uint64(n)
	j.incomplete = errJournalAborted
	j.mu.Unlock()
}

func (j *Journal) transmitted(b []byte, count, n int, err error) {
	if err != nil {
		count = 0
		for n > 0 && len(b) != 0 {
			h, e := sbe.DecodeHeader(b)
			end := sbe.HeaderSize + int(h.BlockLength)
			if e != nil || end > n || end > len(b) {
				break
			}
			count++
			n -= end
			b = b[end:]
		}
	}
	j.mu.Lock()
	j.stats.Transmitted += uint64(count)
	if err != nil {
		j.stats.TransportErrors++
		j.incomplete = errJournalTransport
	}
	j.mu.Unlock()
}

func (j *Journal) drain() {
	j.mu.Lock()
	defer j.mu.Unlock()
	for j.head < j.tail {
		slot := &j.ring[j.head%uint64(len(j.ring))]
		j.mu.Unlock()
		m, err := slot.write(j.dst)
		clear(slot.body[:])
		j.mu.Lock()
		if m != nil {
			// A writer can accept the entire line and report an error.
			// Count that line and still stop the journal on the error.
			if validation := j.record(slot.client, m); err == nil {
				err = validation
			}
			j.head++
		}
		if err != nil {
			// Never append behind a torn line. Wake every barrier even on
			// failure and account for all queued events that cannot drain.
			j.failure = err
			j.stats.Dropped += j.tail - j.head
			j.head = j.tail
		}
		j.progress.Broadcast()
	}
}

func (e *journalEvent) write(dst io.Writer) (Marshaler, error) {
	f := Frame{Header: e.header, Body: e.body[:e.header.BlockLength]}
	var m Marshaler
	var err error
	if e.client {
		m, err = e.request()
	} else {
		m, err = journalMessage(f)
	}
	if err != nil {
		return nil, err
	}
	line, err := CertificationLine(f, m)
	if err != nil {
		return nil, err
	}
	n, err := io.WriteString(dst, line+"\n")
	if n != len(line)+1 {
		return nil, errors.New("twime: incomplete journal write")
	}
	if err != nil {
		return m, errors.New("twime: journal writer failed after complete line")
	}
	return m, nil
}

func (j *Journal) record(client bool, m Marshaler) error {
	if client {
		j.stats.Sent++
		switch msg := m.(type) {
		case Establish:
			j.establish = msg.Timestamp
		case Sequence:
			if msg.NextSeqNo == NullUint64 {
				j.stats.ClientBeats++
			}
		case Terminate:
			if msg.Code == TerminationFinished {
				j.stats.ClientEnds++
			}
		}
		return nil
	}
	j.stats.Received++
	switch msg := m.(type) {
	case EstablishmentAck:
		if j.establish == 0 || msg.RequestTimestamp != j.establish || msg.NextSeqNo == 0 || msg.NextSeqNo == NullUint64 {
			return errors.New("twime: unmatched establishment acknowledgement")
		}
		j.establish = 0
		j.stats.Established++
	case Terminate:
		if msg.Code == TerminationFinished {
			j.stats.ServerEnds++
		}
	case SessionReject, FloodReject, EstablishmentReject, BusinessMessageReject:
		j.stats.Rejections++
	}
	return nil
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
