package astsfast

import (
	"time"

	"github.com/tonymontanov/go-moex/internal/moexmet"
)

// Счётчики создаются один раз на наблюдателя и переживают сброс книги.
// Значения меток берутся только из проверенного профиля и перечня каналов.
type streamMetrics struct {
	packets                             [10][2]moexmet.Counter
	gaps, missing                       [10]moexmet.Counter
	resets, failures, expirations       moexmet.Counter
	recovered, aborted, recoverySeconds moexmet.Counter
	since                               time.Time
}

func (m *streamMetrics) init(c StreamConfig) {
	f := c.Metrics
	if f == nil {
		f = moexmet.Noop()
	}
	counter := func(name string, labels ...string) moexmet.Counter {
		return f.Counter("moex_asts_fast_"+name+"_total", append([]string{"market", c.Market}, labels...)...)
	}
	for _, ch := range streams {
		for j, line := range []string{"A", "B"} {
			m.packets[ch.channel][j] = counter("packets", "channel", ch.name, "line", line)
		}
		m.gaps[ch.channel] = counter("gaps", "channel", ch.name)
		m.missing[ch.channel] = counter("missing", "channel", ch.name)
	}
	m.resets = counter("resets")
	m.failures = counter("failures")
	m.expirations = counter("expirations")
	m.recovered = counter("recoveries")
	m.aborted = counter("recovery_aborts")
	m.recoverySeconds = counter("recovery_seconds")
}

func (m *streamMetrics) gap(channel feed, count uint32, now time.Time) {
	m.gaps[channel].Inc()
	m.missing[channel].Add(float64(count))
	if channel == updates && m.since.IsZero() {
		m.since = now
	}
}

// Один интервал охватывает все разрывы OLR до первой новой сверки.
// Получение одной только базы ещё не завершает восстановление.
func (m *streamMetrics) finish(now time.Time, success bool) {
	if m.since.IsZero() {
		return
	}
	if success {
		m.recovered.Inc()
		m.recoverySeconds.Add(now.Sub(m.since).Seconds())
	} else {
		m.aborted.Inc()
	}
	m.since = time.Time{}
}

// Abort завершает обработку при внешней ошибке приёмника.
func (s *Stream) Abort(err error) {
	if err != nil {
		s.fail(err)
	}
}

func (s *Stream) fail(err error) {
	if s.fatal == nil {
		s.metrics.failures.Inc()
		s.metrics.finish(s.now, false)
		s.fatal = err
	}
}
