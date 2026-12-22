package twime

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"

	"github.com/tonymontanov/go-moex/internal/sbe"
)

// History covers exactly [First, Next). ServerNext is pinned at login.
// ConfirmedNext is the caller's checkpoint, zero for an independent read.
// Reading history never confirms application or settles an absent request.
type History struct {
	replies                   []Reply
	unknown                   bool
	singles                   []ExecutionSingleReport
	cancels                   []OrderCancelResponse
	replacements              []OrderReplaceResponse
	unsupported               bool
	ServerNext, ConfirmedNext uint64
	First, Next               uint64
	SystemEvents              int
	Hashes                    [][sha256.Size]byte
}

// ReadHistory reads the entire history or the certification tail. Only
// certification may discover the server position (expected = 0).
func ReadHistory(ctx context.Context, cfg Config, expected uint64, tail bool) (History, error) {
	return readHistory(ctx, cfg, expected, 0, tail)
}

// ReadHistoryFrom reconciles a verified application boundary against an
// independently observed server position. An empty interval is valid here.
func ReadHistoryFrom(ctx context.Context, cfg Config, serverNext, confirmedNext uint64) (History, error) {
	if confirmedNext == 0 || serverNext == NullUint64 || confirmedNext > serverNext {
		return History{}, ErrRecovery
	}
	return readHistory(ctx, cfg, serverNext, confirmedNext, false)
}

func readHistory(ctx context.Context, cfg Config, expected, confirmed uint64, tail bool) (History, error) {
	var empty History
	if cfg.Journal == nil || cfg.Credentials == "" || cfg.NextSeqNo != 0 || cfg.PreviousServerNext != 0 || cfg.Dialer == nil || cfg.Handler != nil || cfg.Apply != nil || cfg.OnApplication != nil {
		return empty, errors.New("missing isolated TWIME configuration")
	}
	before, err := cfg.Journal.Status()
	if err != nil {
		return empty, err
	}
	var mu sync.Mutex
	var out History
	var bad bool
	cfg.historyOnly = true
	cfg.Handler = func(f Frame) {
		mu.Lock()
		defer mu.Unlock()
		if !f.Retransmitted || out.First == 0 || f.SeqNo != out.First+uint64(len(out.Hashes)) || f.SeqNo >= out.Next {
			bad = true
			return
		}
		raw := sbe.AppendHeader(nil, f.Header)
		out.Hashes = append(out.Hashes, sha256.Sum256(append(raw, f.Body...)))
		var a Application
		if err := f.decodeApplication(&a); err != nil {
			bad = true
			return
		}
		var message any
		switch a.TemplateID {
		case TemplateNewOrderSingleResponse:
			message = a.NewOrder
		case TemplateOrderMassCancelResponse:
			message = a.MassCancel
		case TemplateOrderCancelResponse:
			message = a.Cancel
			out.cancels = append(out.cancels, a.Cancel)
		case TemplateOrderReplaceResponse:
			message = a.Replace
			out.replacements = append(out.replacements, a.Replace)
		case TemplateExecutionSingleReport:
			message = a.Execution
			out.singles = append(out.singles, a.Execution)
		case TemplateExecutionMultilegReport:
			out.unsupported = true
			return
		case TemplateSystemEvent:
			message = a.SystemEvent
			out.SystemEvents++
		case TemplateEmptyBook:
			message = a.EmptyBook
		default:
			out.unknown = true
			return
		}
		out.replies = append(out.replies, Reply{f.SeqNo, message})
	}
	s, err := Dial(ctx, cfg)
	if err != nil {
		return empty, err
	}
	defer s.Close()
	stop := context.AfterFunc(ctx, func() { _ = s.Close() })
	defer stop()
	serverNext := s.InitialNextSeqNo()
	r := replayRange{first: max(1, confirmed), next: serverNext}
	if tail && serverNext >= 6 {
		r.first = serverNext - 5
	}
	emptyRange := confirmed != 0 && confirmed == serverNext
	if expected != 0 && serverNext != expected || tail && serverNext < 6 ||
		!emptyRange && r.validate(serverNext, s.cfg.MaxRecoverMessages) != nil {
		return empty, errors.Join(ErrRecovery, s.Terminate(ctx))
	}
	if _, err = cfg.Journal.Status(); err != nil {
		return empty, err
	}
	if !tail {
		if err = s.Send(ctx, Sequence{NextSeqNo: NullUint64}); err != nil {
			return empty, err
		}
	}
	mu.Lock()
	out.ServerNext, out.ConfirmedNext = serverNext, confirmed
	out.First, out.Next = r.first, r.next
	out.Hashes = make([][sha256.Size]byte, 0, r.next-r.first)
	out.replies = make([]Reply, 0, r.next-r.first)
	mu.Unlock()
	if !emptyRange {
		if err = s.replay(r); err != nil {
			return empty, err
		}
		select {
		case <-s.Recovered():
		case <-ctx.Done():
			return empty, ctx.Err()
		}
	}
	if err = s.Terminate(ctx); err != nil {
		return empty, err
	}
	after, err := cfg.Journal.Status()
	if err != nil {
		return empty, err
	}
	mu.Lock()
	defer mu.Unlock()
	_, finalServerNext, active := s.SequenceState()
	if s.Err() != nil || bad || active || finalServerNext != serverNext || uint64(len(out.Hashes)) != r.next-r.first ||
		after.Established != before.Established+1 || after.ServerEnds != before.ServerEnds+1 || after.ClientEnds != before.ClientEnds+1 || after.Rejections != before.Rejections || !tail && after.ClientBeats == before.ClientBeats {
		return empty, ErrRecovery
	}
	return out, nil
}

// SingleExecutions не предоставляет изменяемую ссылку на историю.
func (h History) SingleExecutions() ([]ExecutionSingleReport, bool) {
	return append([]ExecutionSingleReport(nil), h.singles...), !h.unsupported
}

// Replacements возвращает копию ответов в исходном порядке Recovery.
func (h History) Replacements() []OrderReplaceResponse {
	return append([]OrderReplaceResponse(nil), h.replacements...)
}

// Cancels возвращает копию ответов в исходном порядке Recovery.
func (h History) Cancels() []OrderCancelResponse {
	return append([]OrderCancelResponse(nil), h.cancels...)
}

// Reply сохраняет порядок нумерованных ответов обоих каналов.
// Message содержит декодированное значение без ссылок на рабочий буфер.
type Reply struct {
	Seq     uint64
	Message any
}

// Replies returns owned numbered replies, including lifecycle events.
// A complete range cannot rule out a lost, unnumbered rejection.
func (h History) Replies() ([]Reply, bool) {
	return append([]Reply(nil), h.replies...), !h.unsupported && !h.unknown
}
