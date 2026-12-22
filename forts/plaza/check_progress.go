package plaza

import (
	"context"
	"sync/atomic"
)

// CheckProgress хранит этап независимой сверки без данных заявок и счёта.
// Старший байт — этап, младший — четыре пары битов по порядку
// Book, Trades, Positions, Participant. 0 — нет life, 1 — не ONLINE,
// 2 — ждём границы транзакции, 3 — ONLINE вне транзакции.
type CheckProgress struct{ code atomic.Uint32 }
type progressKey struct{}

func WithCheckProgress(ctx context.Context) (context.Context, *CheckProgress) {
	p := new(CheckProgress)
	return context.WithValue(ctx, progressKey{}, p), p
}

func (p *CheckProgress) Code() uint32 { return p.code.Load() }

const (
	checkOpening uint32 = iota + 1
	checkPolling
	checkFunds
	checkSnapshot
	checkComparing
	checkPrimary
	checkClosing
)

func (p *CheckProgress) mark(phase uint32, r *Replica) {
	if p == nil {
		return
	}
	code := phase << 8
	for i, name := range [...]Stream{Book, Trades, Positions, Participant} {
		s := r.states[name]
		if s == nil || s.life <= 0 {
			continue
		}
		v := uint32(1)
		if s.tx {
			v = 2
		} else if s.online {
			v = 3
		}
		code |= v << (2 * i)
	}
	if p.code.Load() != code {
		p.code.Store(code)
	}
}
