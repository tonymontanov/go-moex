package twime

import (
	"io"
	"net"
	"testing"
	"time"
)

type discardConn struct{ net.Conn }

func (discardConn) SetWriteDeadline(time.Time) error { return nil }

func (discardConn) Write(b []byte) (int, error) { return len(b), nil }

// Use a synthetic pacer clock so admission never waits for a new window.
func sendSession(conn net.Conn, j *Journal) *Session {
	var now time.Time
	return &Session{
		writeMu: make(sessionLock, 1), recMu: make(sessionLock, 1),
		cfg: Config{Journal: j}, conn: conn, met: newMetrics(nil),
		wbuf: make([]byte, 0, 4096), closing: make(chan struct{}), done: make(chan struct{}), recovered: closedCh,
		pacer: NewPacer(1, func() time.Time {
			now = now.Add(time.Second)
			return now
		}),
	}
}

// Measure only admission and submission. Drain each burst outside the timer.
// Use -cpu=1 to avoid charging concurrent worker allocations to the sender.
func BenchmarkTWIMETrySend(b *testing.B) {
	for _, name := range []string{"Plain", "Guarded", "Managed"} {
		b.Run(name, func(b *testing.B) {
			var j *Journal
			if name == "Guarded" {
				j = NewGuardedJournal(io.Discard)
			}
			s := sendSession(discardConn{}, j)
			if name == "Managed" {
				budget, err := NewLoginBudget("TEST", 2, 1)
				if err != nil {
					b.Fatal(err)
				}
				budget.pacer.now = s.pacer.now
				s.pacer = budget.pacer
			}
			msg := NewOrderSingle{ClOrdID: 1, SecurityID: 1, OrderQty: 1, Side: SideBuy}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; {
				end := min(i+256, b.N)
				for ; i < end; i++ {
					if err := s.TrySend(msg); err != nil {
						b.Fatal(err)
					}
				}
				if j != nil {
					b.StopTimer()
					if stats, err := j.Status(); err != nil || stats.Sent != uint64(i) {
						b.Fatal(stats, err)
					}
					b.StartTimer()
				}
			}
		})
	}
}

// Exercise the complete receive path after framing, without socket timing.
func BenchmarkTWIMEDispatch(b *testing.B) {
	s := sendSession(discardConn{}, nil)
	s.nextSeq.Store(1)
	s.cfg.Handler = func(f Frame) {
		if _, err := f.ExecutionSingleReport(); err != nil {
			b.Fatal(err)
		}
	}
	var f Frame
	f.Header.TemplateID = TemplateExecutionSingleReport
	f.Body = make([]byte, BlockLengthExecutionSingleReport)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !s.dispatch(f) {
			b.Fatal(s.Err())
		}
	}
}

func TestApplicationZeroAlloc(t *testing.T) {
	s := sendSession(discardConn{}, nil)
	s.nextSeq.Store(1)
	s.cfg.Apply = func(Application) error { return nil }
	var f Frame
	f.Header.TemplateID = TemplateExecutionSingleReport
	f.Body = make([]byte, BlockLengthExecutionSingleReport)
	allocs := testing.AllocsPerRun(200, func() {
		if !s.dispatch(f) {
			t.Fatal(s.Err())
		}
	})
	if allocs != 0 || s.Progress().Applied != 201 {
		t.Fatal(allocs, s.Progress())
	}
}

func BenchmarkTWIMEApply(b *testing.B) {
	s := sendSession(discardConn{}, nil)
	s.nextSeq.Store(1)
	s.cfg.Apply = func(Application) error { return nil }
	var f Frame
	f.Header.TemplateID = TemplateExecutionSingleReport
	f.Body = make([]byte, BlockLengthExecutionSingleReport)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !s.dispatch(f) {
			b.Fatal(s.Err())
		}
	}
}
