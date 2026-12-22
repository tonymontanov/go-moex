package twimetest

import (
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/plaza"
)

func TestRetireSenderFencesDelayedOrder(t *testing.T) {
	a := &AccountGateway{
		active:  map[int64]plaza.Row{1: {ExtID: 65537, Remaining: 1}, 2: {ExtID: 131073, Remaining: 2}},
		permits: make(map[uint64]orderPermit), used: make(map[uint64]bool),
	}
	const old, next = 65538, 196609
	permit := func(id uint64) bool { return a.RequireOrderPermit(id, 0, time.Now().Add(time.Minute)) }
	if !permit(old) || !permit(next) {
		t.Fatal("initial permits")
	}
	if a.RetireSender(1) || a.used[old] || len(a.permits) != 2 {
		t.Fatal("failed transfer changed permissions")
	}
	delete(a.active, 1)
	if !a.RetireSender(1) || !a.used[old] || permit(old) {
		t.Fatal("late request not fenced")
	}
	if _, ok := a.permits[next]; !ok || a.used[next] || len(a.permits) != 1 {
		t.Fatal("unrelated permit changed")
	}
}
