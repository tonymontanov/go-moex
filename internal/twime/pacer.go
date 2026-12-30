/*
FILE: internal/twime/pacer.go

DESCRIPTION:
Client-side limiter for the TWIME trading-message budget (spec §3.7):
a login is allowed N trading messages (NewOrderSingle, OrderCancelRequest,
OrderReplaceRequest, OrderMassCancelRequest and their iceberg variants)
per one-second interval, N = 30 x performance units of the login. The
gateway counts per fixed second; a message over budget is answered with
FloodReject(5007) carrying PenaltyRemain (microseconds during which
everything else is rejected too), and a sustained 2x overrun ends the
session with Terminate(TooFastClient). Heartbeats and retransmit requests
have their own limits and are not counted here.

The pacer keeps a sliding one-second window of send timestamps. A
sliding window never admits more than N sends in ANY one-second span, so
it satisfies every fixed-second alignment the gateway might use — the
client cannot know the server's second boundaries. A FloodReject from the
server pauses the pacer for PenaltyRemain regardless of local state.

Batching (pipelining several messages into one TCP write) does not
discount the count: Reserve(n) charges n slots.
*/
package twime

import (
	"context"
	"errors"
	"sync"
	"time"
)

// DefaultTradingRate — messages per second of the smallest login (one
// performance unit).
const DefaultTradingRate = 30

// maxTradingRate bounds the preallocated window to one million stamps
// per pacer. This is an SDK memory limit, independent of the login quota.
const maxTradingRate = 1_000_000

// ErrBatchTooLarge means the batch cannot fit even in an empty window.
var ErrBatchTooLarge = errors.New("twime: batch exceeds the per-second trading budget")

// LoginBudget shares capacity and FloodReject penalties across connections.
// The gateway owns one instance per login, independent of session lifetime.
type LoginBudget struct {
	login string
	pacer *Pacer
}

type loginBudgetKey struct{}

// NewLoginBudget creates a gateway-managed trading budget.
func NewLoginBudget(login string, limit, cancelReserve int) (*LoginBudget, error) {
	if login == "" || len(login) > CredentialsLen {
		return nil, errors.New("twime: invalid budget login")
	}
	if limit <= 0 {
		limit = DefaultTradingRate
	}
	if cancelReserve < 0 || cancelReserve > limit {
		return nil, errors.New("twime: cancel reserve outside trading budget")
	}
	p := NewPacer(limit, nil)
	if p == nil {
		return nil, ErrTradingRateOutOfRange
	}
	p.managed = true
	p.regularLimit -= cancelReserve
	return &LoginBudget{login: login, pacer: p}, nil
}

// Bind attaches this budget to one connection attempt. Use the same budget
// on every reconnect. Dial rejects a different login or rate before dialing.
func (b *LoginBudget) Bind(ctx context.Context) context.Context {
	return context.WithValue(ctx, loginBudgetKey{}, b)
}

// Check reports the delay for a batch without reserving slots, waiting for
// capacity or consuming a permit. Regular includes new orders and replaces.
// Zero delay and nil error indicate availability at this instant only.
// An error means the counts are invalid or the batch can never fit.
func (b *LoginBudget) Check(regular, cancels int) (time.Duration, error) {
	if b == nil || b.pacer == nil {
		return 0, errors.New("twime: uninitialized trading budget")
	}
	p := b.pacer
	batch := tradingBatch{regular: regular, cancels: cancels}
	if err := p.validate(batch); err != nil {
		return 0, err
	}
	if batch.total() == 0 {
		return 0, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.waitLocked(batch, p.now()), nil
}

type tradingBatch struct {
	regular, cancels int
}

func (b tradingBatch) total() int { return b.regular + b.cancels }

type pacerStamp struct {
	cancel bool
	at     time.Time
	ticket uint64
}

type reservation struct {
	batch    tradingBatch
	ticket   uint64
	wait     time.Duration
	refunded <-chan struct{}
	canWait  bool // only Send, before journal admission or a one-shot grant
}

// Pacer — sliding-window limiter. Safe for concurrent use.
type Pacer struct {
	mu           sync.Mutex
	managed      bool // gateway-owned, never sleep for capacity
	limit        int
	regularLimit int // maximum non-cancels in the same window
	regular      int // live non-cancel stamps
	window       time.Duration
	stamps       []pacerStamp // ring buffer, len == limit
	nextTicket   uint64
	refunded     chan struct{}
	head         int // index of the oldest live stamp
	n            int // live stamps
	penaltyUntil time.Time
	now          func() time.Time
	waits        uint64 // Reserve calls that had to wait (for metrics)
}

// NewPacer — limit trading messages per second. now may be nil
// (time.Now). Returns nil if limit exceeds maxTradingRate.
func NewPacer(limit int, now func() time.Time) *Pacer {
	if limit > maxTradingRate {
		return nil
	}
	if limit <= 0 {
		limit = DefaultTradingRate
	}
	if now == nil {
		now = time.Now
	}
	return &Pacer{limit: limit, regularLimit: limit, window: time.Second, stamps: make([]pacerStamp, limit), now: now}
}

// Limit — configured budget per second.
func (p *Pacer) Limit() int { return p.limit }

// evict drops stamps older than the window at time t.
func (p *Pacer) evict(t time.Time) {
	cutoff := t.Add(-p.window)
	for p.n > 0 && !p.stamps[p.head].at.After(cutoff) {
		if !p.stamps[p.head].cancel {
			p.regular--
		}
		p.head = (p.head + 1) % p.limit
		p.n--
	}
}

// Reserve charges n regular slots at the current time and returns 0, or charges
// nothing and returns how long the caller must wait before retrying. The
// caller loops: for w := p.Reserve(n); w > 0; w = p.Reserve(n) { sleep(w) }.
func (p *Pacer) Reserve(n int) (time.Duration, error) {
	if n <= 0 {
		return 0, nil
	}
	r, err := p.reserve(tradingBatch{regular: n}, false)
	return r.wait, err
}

func (p *Pacer) validate(b tradingBatch) error {
	if b.regular < 0 || b.cancels < 0 {
		return errors.New("twime: negative trading message count")
	}
	// Check before adding the counts so an overflowing sum cannot fit.
	if b.regular > p.regularLimit || b.cancels > p.limit-b.regular {
		return ErrBatchTooLarge
	}
	return nil
}

// Both constraints must hold in the same sliding window. A cancel uses
// total capacity only. The oldest slot may itself be a cancel, so freeing
// enough total slots need not free enough regular slots.
func (p *Pacer) waitLocked(b tradingBatch, now time.Time) time.Duration {
	p.evict(now)
	// Find the shortest prefix whose expiry satisfies both quotas.
	expire := p.n + b.total() - p.limit
	if k := p.regular + b.regular - p.regularLimit; k > 0 && p.regularLimit < p.limit {
		for i := 0; i < p.n; i++ {
			if p.stamps[(p.head+i)%p.limit].cancel {
				continue
			}
			k--
			if k == 0 {
				expire = max(expire, i+1)
				break
			}
		}
	}
	until := p.penaltyUntil
	if expire > 0 {
		at := p.stamps[(p.head+expire-1)%p.limit].at.Add(p.window)
		if at.After(until) {
			until = at
		}
	}
	if until.After(now) {
		return until.Sub(now)
	}
	return 0
}

// Each batch has its own ticket, even when two senders read the same
// clock value. Only a blocked Send needs a refund notification.
func (p *Pacer) reserve(b tradingBatch, canWait bool) (reservation, error) {
	if err := p.validate(b); err != nil {
		return reservation{}, err
	}
	if b.total() == 0 {
		return reservation{}, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if wait := p.waitLocked(b, now); wait > 0 {
		return p.blockedLocked(wait, canWait), nil
	}
	p.nextTicket++
	r := reservation{batch: b, ticket: p.nextTicket, canWait: canWait}
	p.addLocked(r, now)
	return r, nil
}

func (p *Pacer) blockedLocked(wait time.Duration, canWait bool) reservation {
	p.waits++
	if canWait && p.refunded == nil {
		p.refunded = make(chan struct{})
	}
	return reservation{wait: wait, refunded: p.refunded, canWait: canWait}
}

func (p *Pacer) addLocked(r reservation, now time.Time) {
	for i := 0; i < r.batch.total(); i++ {
		p.stamps[(p.head+p.n)%p.limit] = pacerStamp{at: now, ticket: r.ticket, cancel: i >= r.batch.regular}
		p.n++
	}
	p.regular += r.batch.regular
}

// confirm anchors the window to the write decision. A queued ticket may
// have expired or a FloodReject may have arrived since reservation.
// On refusal replace the spent ticket with the delay and, for a Send
// that can still retry, subscribe to refunds before releasing mu.
func (p *Pacer) confirm(r *reservation) error {
	if r.ticket == 0 {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	// The common case is a contiguous batch at the tail. All of its
	// stamps expire together, so either the whole ticket is live or none.
	if !now.Before(p.penaltyUntil) && p.n > 0 && p.stamps[(p.head+p.n-1)%p.limit].ticket == r.ticket {
		for i := 0; i < r.batch.total(); i++ {
			p.stamps[(p.head+p.n-1-i)%p.limit].at = now
		}
		return nil
	}
	// Exclude our own charge before checking both penalty and capacity.
	// An expired ticket's slots may already belong to another sender.
	removed := p.removeLocked(r.ticket)
	if wait := p.waitLocked(r.batch, now); wait > 0 {
		if removed {
			p.notifyRefundLocked()
		}
		// A live reservation can wait out a new penalty. If another
		// sender reused the slot, report the stale reservation instead.
		*r = p.blockedLocked(wait, r.canWait && removed)
		return &BudgetError{Wait: wait}
	}
	p.addLocked(*r, now)
	return nil
}

// refund runs only on a local refusal. Never release a later reservation
// that reused an expired ticket's slots.
func (p *Pacer) refund(ticket uint64) {
	if ticket == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.removeLocked(ticket) {
		p.notifyRefundLocked()
	}
}

func (p *Pacer) notifyRefundLocked() {
	if p.refunded != nil {
		close(p.refunded)
		p.refunded = nil
	}
}

func (p *Pacer) removeLocked(ticket uint64) bool {
	kept := 0
	for i := 0; i < p.n; i++ {
		stamp := p.stamps[(p.head+i)%p.limit]
		if stamp.ticket == ticket {
			if !stamp.cancel {
				p.regular--
			}
			continue
		}
		if kept != i {
			p.stamps[(p.head+kept)%p.limit] = stamp
		}
		kept++
	}
	removed := kept != p.n
	p.n = kept
	return removed
}

// Penalize pauses admission for d from now (FloodReject.PenaltyRemain).
func (p *Pacer) Penalize(d time.Duration) {
	if d <= 0 {
		return
	}
	p.mu.Lock()
	until := p.now().Add(d)
	if until.After(p.penaltyUntil) {
		p.penaltyUntil = until
	}
	p.mu.Unlock()
}

// Penalty — remaining server-imposed pause, 0 if none.
func (p *Pacer) Penalty() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if d := p.penaltyUntil.Sub(p.now()); d > 0 {
		return d
	}
	return 0
}

// InFlight — sends charged within the last second.
func (p *Pacer) InFlight() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.evict(p.now())
	return p.n
}

// Waits — number of Reserve calls that could not be admitted immediately.
func (p *Pacer) Waits() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.waits
}

// IsTradingTemplate — message counted against the trading budget: every
// client-to-server application message (6000..6999).
func IsTradingTemplate(id uint16) bool { return id >= 6000 && id < 7000 }

// The journal and the pacer recognize the same explicit cancellation set.
// Unknown trading templates always consume regular capacity.
func isCancelTemplate(id uint16) bool {
	switch id {
	case TemplateOrderCancelRequest, TemplateOrderIcebergCancelRequest, TemplateOrderMassCancelRequest, TemplateOrderMassCancelByBFLimitRequest:
		return true
	}
	return false
}
