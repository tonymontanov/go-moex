package main

import (
	"encoding/binary"
	"github.com/tonymontanov/go-moex/internal/simba"
	"testing"
)

func TestQuoteNeedsCompleteTransaction(t *testing.T) {
	for _, tc := range []struct {
		tid          uint16
		size, offset int
	}{{15, 50, 24}, {16, 74, 48}} {
		p := append(replayWire(11, 102, 7, tc.tid), make([]byte, tc.size)...)
		binary.LittleEndian.PutUint16(p[4:], uint16(len(p)))
		binary.LittleEndian.PutUint16(p[28:], uint16(tc.size))
		if transactionEnd(p) {
			t.Fatal("нет EndOfTransaction")
		}
		binary.LittleEndian.PutUint64(p[36+tc.offset:], mdFlagEndOfTransaction)
		if !transactionEnd(p) {
			t.Fatal("не распознан конец", tc.tid)
		}
		p[6] &= ^byte(simba.FlagLastFragment)
		if transactionEnd(p) {
			t.Fatal("не последний фрагмент")
		}
	}
}
