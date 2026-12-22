package twime

import (
	"io"
	"net"
	"testing"
	"time"
)

type discardConn struct{ net.Conn }

func (discardConn) Write(b []byte) (int, error) { return len(b), nil }

// Use a synthetic pacer clock so admission never waits for a new window.
func sendSession(conn net.Conn, j *Journal) *Session {
	var now time.Time
	return &Session{
		cfg: Config{Journal: j}, conn: conn, met: newMetrics(nil),
		wbuf: make([]byte, 0, 4096), done: make(chan struct{}), recovered: closedCh,
		pacer: NewPacer(1, func() time.Time {
			now = now.Add(time.Second)
			return now
		}),
	}
}

// Measure only admission and submission. Drain each burst outside the timer.
// Use -cpu=1 to avoid charging concurrent worker allocations to the sender.
func BenchmarkTWIMETrySend(b *testing.B) {
	for _, name := range []string{"Plain", "Guarded"} {
		b.Run(name, func(b *testing.B) {
			var j *Journal
			if name == "Guarded" {
				j = NewGuardedJournal(io.Discard)
			}
			s := sendSession(discardConn{}, j)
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
