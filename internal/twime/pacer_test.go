package twime

import (
	"math"
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }
func newFakeClock() *fakeClock               { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }
func mustReserve(t *testing.T, p *Pacer, n int) time.Duration {
	t.Helper()
	w, err := p.Reserve(n)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestPacerSlidingWindow(t *testing.T) {
	clk := newFakeClock()
	p := NewPacer(3, clk.now)
	for i := 0; i < 3; i++ {
		if w := mustReserve(t, p, 1); w != 0 {
			t.Fatalf("send %d: wait %v", i, w)
		}
		clk.advance(100 * time.Millisecond)
	}
	// 3 in flight at t=300ms; the oldest (t=0) expires at t=1s.
	if w := mustReserve(t, p, 1); w != 700*time.Millisecond {
		t.Fatalf("wait = %v, want 700ms", w)
	}
	clk.advance(700 * time.Millisecond)
	if w := mustReserve(t, p, 1); w != 0 {
		t.Fatalf("after expiry wait = %v", w)
	}
	// Now stamps at 100, 200, 1000. Two slots need the two oldest gone:
	// t=200ms+1s = 1200ms, now is 1000ms → 200ms.
	if w := mustReserve(t, p, 2); w != 200*time.Millisecond {
		t.Fatalf("batch wait = %v, want 200ms", w)
	}
	if p.InFlight() != 3 {
		t.Fatalf("in flight %d", p.InFlight())
	}
	if p.Waits() != 2 {
		t.Fatalf("waits %d", p.Waits())
	}
}

func TestPacerNeverExceedsLimitInAnyWindow(t *testing.T) {
	clk := newFakeClock()
	const limit = 30
	p := NewPacer(limit, clk.now)
	var sent []time.Time
	for i := 0; i < 500; i++ {
		w, err := p.Reserve(1 + i%3)
		if err != nil {
			t.Fatal(err)
		}
		if w > 0 {
			clk.advance(w)
			continue
		}
		for j := 0; j < 1+i%3; j++ {
			sent = append(sent, clk.now())
		}
		clk.advance(7 * time.Millisecond)
	}
	for i := range sent {
		cnt := 0
		for j := i; j < len(sent) && sent[j].Sub(sent[i]) < time.Second; j++ {
			cnt++
		}
		if cnt > limit {
			t.Fatalf("window starting at %v holds %d sends", sent[i], cnt)
		}
	}
	if len(sent) < 400 {
		t.Fatalf("throughput too low: %d sends", len(sent))
	}
}

func TestPacerPenalty(t *testing.T) {
	clk := newFakeClock()
	p := NewPacer(30, clk.now)
	p.Penalize(250 * time.Millisecond)
	if w := mustReserve(t, p, 1); w != 250*time.Millisecond {
		t.Fatalf("wait = %v", w)
	}
	if p.Penalty() != 250*time.Millisecond {
		t.Fatalf("penalty = %v", p.Penalty())
	}
	p.Penalize(100 * time.Millisecond) // shorter penalty must not shrink the pause
	if p.Penalty() != 250*time.Millisecond {
		t.Fatalf("penalty shrank to %v", p.Penalty())
	}
	clk.advance(250 * time.Millisecond)
	if w := mustReserve(t, p, 1); w != 0 {
		t.Fatalf("after penalty wait = %v", w)
	}
	if p.Penalty() != 0 {
		t.Fatal("penalty should be over")
	}
}

func TestPacerBatchTooLarge(t *testing.T) {
	p := NewPacer(30, nil)
	if _, err := p.Reserve(31); err != ErrBatchTooLarge {
		t.Fatalf("err = %v", err)
	}
	if w := mustReserve(t, p, 30); w != 0 {
		t.Fatalf("full batch wait = %v", w)
	}
}

func TestIsTradingTemplate(t *testing.T) {
	for _, id := range []uint16{TemplateNewOrderSingle, TemplateOrderCancelRequest, TemplateOrderReplaceRequest,
		TemplateOrderMassCancelRequest, TemplateNewOrderIcebergX, TemplateOrderMassCancelByBFLimitRequest} {
		if !IsTradingTemplate(id) {
			t.Errorf("%d should count", id)
		}
	}
	for _, id := range []uint16{TemplateSequence, TemplateRetransmitRequest, TemplateTerminate, TemplateNewOrderSingleResponse} {
		if IsTradingTemplate(id) {
			t.Errorf("%d should not count", id)
		}
	}
}

func TestPacerRefundAcrossWrap(t *testing.T) {
	clk := newFakeClock()
	p := NewPacer(4, clk.now)
	charge := func(n int) uint64 {
		t.Helper()
		r, err := p.reserve(tradingBatch{regular: n}, false)
		if err != nil || r.wait != 0 {
			t.Fatal(r, err)
		}
		return r.ticket
	}
	stale := charge(2)
	clk.advance(time.Second)
	charge(1)
	clk.advance(100 * time.Millisecond)
	middle := charge(2) // slots 3 and 0
	clk.advance(100 * time.Millisecond)
	charge(1)
	p.refund(stale)
	if p.InFlight() != 4 {
		t.Fatal("expired ticket released a reused slot")
	}
	p.refund(middle)
	if p.InFlight() != 2 {
		t.Fatal("refund lost a neighboring reservation")
	}
	charge(2)
	clk.advance(900 * time.Millisecond)
	if p.InFlight() != 3 {
		t.Fatal("refund changed the expiry of a neighboring reservation")
	}
	clk.advance(100 * time.Millisecond)
	if p.InFlight() != 0 {
		t.Fatal("expired reservations still charged")
	}
}

func testBudget(t *testing.T, rate, reserve int) (*LoginBudget, *fakeClock) {
	t.Helper()
	b, err := NewLoginBudget("TEST", rate, reserve)
	if err != nil {
		t.Fatal(err)
	}
	clk := newFakeClock()
	b.pacer.now = clk.now
	return b, clk
}

func TestPacerTradingRateBounds(t *testing.T) {
	cfg := Config{TradingRate: maxTradingRate}.withDefaults()
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	b, _ := testBudget(t, maxTradingRate, 0)
	if b.pacer.Limit() != maxTradingRate {
		t.Fatal(b.pacer.Limit())
	}
	cfg.TradingRate++
	if err := cfg.validate(); err != ErrTradingRateOutOfRange {
		t.Fatalf("session accepted excessive rate or returned wrong error: %v", err)
	}
	if _, err := NewLoginBudget("TEST", cfg.TradingRate, 0); err != ErrTradingRateOutOfRange {
		t.Fatalf("budget accepted excessive rate or returned wrong error: %v", err)
	}
}

func TestPacerCancelBoundaries(t *testing.T) {
	for _, reserve := range []int{-1, 4} {
		if _, err := NewLoginBudget("TEST", 3, reserve); err == nil {
			t.Fatalf("accepted reserve %d", reserve)
		}
	}
	for reserve := 0; reserve <= 3; reserve++ {
		b, _ := testBudget(t, 3, reserve)
		if w, err := b.Check(3-reserve, reserve); err != nil || w != 0 {
			t.Fatal(reserve, w, err)
		}
		if _, err := b.Check(4-reserve, 0); err != ErrBatchTooLarge {
			t.Fatal("regular limit", reserve, err)
		}
		if _, err := b.Check(3-reserve, reserve+1); err != ErrBatchTooLarge {
			t.Fatal("total limit", reserve, err)
		}
		if w, err := b.Check(0, 3); err != nil || w != 0 || b.pacer.InFlight() != 0 {
			t.Fatal("cancel capacity or probe charged", reserve, w, err)
		}
	}
	b, _ := testBudget(t, 0, 1)
	if b.pacer.Limit() != DefaultTradingRate {
		t.Fatal(b.pacer.Limit())
	}
	for _, bad := range []tradingBatch{{-1, 0}, {0, -1}, {1, math.MaxInt}} {
		if _, err := b.Check(bad.regular, bad.cancels); err == nil {
			t.Fatal("accepted invalid counts", bad)
		}
	}
}

func TestPacerCancelWindow(t *testing.T) {
	b, clk := testBudget(t, 4, 2)
	p := b.pacer
	charge := func(regular, cancels int) reservation {
		t.Helper()
		r, err := p.reserve(tradingBatch{regular, cancels}, false)
		if err != nil || r.wait != 0 {
			t.Fatal(r, err)
		}
		return r
	}
	check := func(regular, cancels int, want time.Duration) {
		t.Helper()
		if w, err := b.Check(regular, cancels); err != nil || w != want {
			t.Fatalf("check(%d,%d) = %v, %v, want %v", regular, cancels, w, err, want)
		}
	}
	charge(0, 1)
	clk.advance(100 * time.Millisecond)
	mixed := charge(1, 1)
	clk.advance(100 * time.Millisecond)
	charge(1, 0)
	check(0, 1, 800*time.Millisecond)
	check(1, 0, 900*time.Millisecond)
	check(2, 1, time.Second)
	p.refund(mixed.ticket)
	check(1, 1, 0)
	check(2, 0, time.Second)
	charge(1, 1)
	p.Penalize(950 * time.Millisecond)
	check(0, 1, 950*time.Millisecond)
	check(1, 0, time.Second)
	check(0, 0, 0)
	clk.advance(time.Second - time.Nanosecond)
	check(1, 0, time.Nanosecond)
	check(0, 1, 0)
	clk.advance(time.Nanosecond)
	check(2, 2, 0)
	if p.Waits() != 0 || p.InFlight() != 0 {
		t.Fatal("probe changed accounting", p.Waits(), p.InFlight())
	}
}

func TestPacerConcurrentCancelReserve(t *testing.T) {
	b, _ := testBudget(t, 12, 4)
	const attempts = 64
	results := make(chan reservation, attempts)
	for i := range attempts {
		go func() {
			batch := tradingBatch{regular: 1}
			if i%3 == 0 {
				batch = tradingBatch{cancels: 1}
			}
			if _, err := b.Check(batch.regular, batch.cancels); err != nil {
				t.Error(err)
			}
			r, err := b.pacer.reserve(batch, false)
			if err != nil {
				t.Error(err)
			}
			results <- r
		}()
	}
	var used tradingBatch
	for range attempts {
		r := <-results
		if r.wait == 0 {
			used.regular += r.batch.regular
			used.cancels += r.batch.cancels
		} else if r.wait != time.Second || r.ticket != 0 {
			t.Error("unexpected refusal", r)
		}
	}
	if used.total() != 12 || used.regular > 8 || b.pacer.InFlight() != 12 {
		t.Fatal(used, b.pacer.InFlight())
	}
}

func TestPacerCancelProbeZeroAlloc(t *testing.T) {
	b, _ := testBudget(t, 2, 1)
	if w := mustReserve(t, b.pacer, 1); w != 0 {
		t.Fatal(w)
	}
	allocs := testing.AllocsPerRun(200, func() {
		if w, err := b.Check(1, 0); w != time.Second || err != nil {
			t.Fatal(w, err)
		}
		if w, err := b.Check(0, 1); w != 0 || err != nil {
			t.Fatal(w, err)
		}
	})
	if allocs != 0 {
		t.Fatal(allocs)
	}
}

func TestPacerConfirmPreservesOrder(t *testing.T) {
	b, clk := testBudget(t, 3, 1)
	p := b.pacer
	a, err := p.reserve(tradingBatch{regular: 1}, false)
	if err != nil || a.ticket == 0 {
		t.Fatal(a, err)
	}
	clk.advance(100 * time.Millisecond)
	later, err := p.reserve(tradingBatch{regular: 1, cancels: 1}, false)
	if err != nil || later.ticket == 0 {
		t.Fatal(later, err)
	}
	clk.advance(100 * time.Millisecond)
	if err := p.confirm(&a); err != nil {
		t.Fatal(err)
	}
	// The first ticket is now the last to expire, after both later slots.
	clk.advance(900 * time.Millisecond)
	if w, err := b.Check(2, 0); w != 100*time.Millisecond || err != nil || p.InFlight() != 1 {
		t.Fatal(w, err, p.InFlight())
	}
	p.refund(later.ticket)
	if w, err := b.Check(1, 1); w != 0 || err != nil || p.InFlight() != 1 {
		t.Fatal(w, err, p.InFlight())
	}
}

func TestPacerStaleConfirmationKeepsWaiter(t *testing.T) {
	clk := newFakeClock()
	p := NewPacer(1, clk.now)
	order := tradingBatch{regular: 1}
	stale, err := p.reserve(order, false)
	if err != nil || stale.ticket == 0 {
		t.Fatal(stale, err)
	}
	clk.advance(time.Second)
	current, err := p.reserve(order, false)
	if err != nil || current.ticket == 0 {
		t.Fatal(current, err)
	}
	waiter, err := p.reserve(tradingBatch{cancels: 1}, true)
	if err != nil || waiter.wait != time.Second || waiter.refunded == nil {
		t.Fatal(waiter, err)
	}
	staleTicket := stale.ticket
	if err := p.confirm(&stale); err == nil {
		t.Fatal("expired ticket took a reused slot")
	}
	p.refund(staleTicket)
	select {
	case <-waiter.refunded:
		t.Fatal("stale ticket signaled capacity still in use")
	default:
	}
	p.refund(current.ticket)
	select {
	case <-waiter.refunded:
	default:
		t.Fatal("current ticket did not wake the waiter")
	}
}
