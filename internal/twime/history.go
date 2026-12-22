package twime

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"

	"github.com/tonymontanov/go-moex/internal/sbe"
)

// History содержит отпечатки исходных SBE-сообщений в порядке выдачи.
// Потребитель сравнивает пересечение каналов, не применяя повторы к заявкам.
type History struct {
	replies      []Reply
	unknown      bool
	singles      []ExecutionSingleReport
	cancels      []OrderCancelResponse
	replacements []OrderReplaceResponse
	unsupported  bool
	First, Next  uint64
	SystemEvents int
	Hashes       [][sha256.Size]byte
}

// ReadHistory использует выделенную сессию без торгового обработчика.
// expected=0 разрешён для самостоятельного измерения курсора в t1-cert.
func ReadHistory(ctx context.Context, cfg Config, expected uint64, tail bool) (History, error) {
	var empty History
	if cfg.Journal == nil || cfg.Credentials == "" || cfg.NextSeqNo != 0 || cfg.Dialer == nil || cfg.Handler != nil || cfg.Apply != nil || cfg.OnApplication != nil {
		return empty, errors.New("missing isolated TWIME configuration")
	}
	before, err := cfg.Journal.Status()
	if err != nil {
		return empty, err
	}
	var mu sync.Mutex
	var out History
	var bad bool
	cfg.Handler = func(f Frame) {
		mu.Lock()
		defer mu.Unlock()
		if !f.Retransmitted || out.First == 0 || f.SeqNo != out.First+uint64(len(out.Hashes)) || f.SeqNo >= out.Next {
			bad = true
			return
		}
		raw := sbe.AppendHeader(nil, f.Header)
		out.Hashes = append(out.Hashes, sha256.Sum256(append(raw, f.Body...)))
		switch f.Template() {
		case TemplateNewOrderSingleResponse:
			r, e := f.NewOrderSingleResponse()
			if e != nil {
				bad = true
				return
			}
			out.replies = append(out.replies, Reply{f.SeqNo, r})
		case TemplateOrderCancelResponse:
			r, e := f.OrderCancelResponse()
			if e != nil {
				bad = true
				return
			}
			out.replies = append(out.replies, Reply{f.SeqNo, r})
			out.cancels = append(out.cancels, r)
		case TemplateOrderReplaceResponse:
			r, e := f.OrderReplaceResponse()
			if e != nil {
				bad = true
				return
			}
			out.replies = append(out.replies, Reply{f.SeqNo, r})
			out.replacements = append(out.replacements, r)
		case TemplateExecutionSingleReport:
			r, e := f.ExecutionSingleReport()
			if e != nil {
				bad = true
				return
			}
			out.replies = append(out.replies, Reply{f.SeqNo, r})
			out.singles = append(out.singles, r)
		case TemplateExecutionMultilegReport:
			out.unsupported = true
		case TemplateSystemEvent:
			out.SystemEvents++
		case TemplateEmptyBook:
		default:
			out.unknown = true
		}
	}
	s, err := Dial(ctx, cfg)
	if err != nil {
		return empty, err
	}
	defer s.Close()
	stop := context.AfterFunc(ctx, func() { _ = s.Close() })
	defer stop()
	next := s.InitialNextSeqNo()
	first := uint64(1)
	if tail && next >= 6 {
		first = next - 5
	}
	if next <= 1 || next == NullUint64 || expected != 0 && next != expected || tail && next < 6 || next-first > DefaultMaxRecoverMessages {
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
	out.First, out.Next = first, next
	mu.Unlock()
	if err = s.Replay(first, uint32(next-first)); err != nil {
		return empty, err
	}
	select {
	case <-s.Recovered():
	case <-ctx.Done():
		return empty, ctx.Err()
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
	if s.Err() != nil || bad || s.NextSeqNo() != next || uint64(len(out.Hashes)) != next-first ||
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

func (h History) Replies() ([]Reply, bool) {
	return append([]Reply(nil), h.replies...), !h.unsupported && !h.unknown
}
