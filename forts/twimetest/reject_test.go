package twimetest

import (
	"bytes"
	"testing"

	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestSessionRejectsNeverEnterRecovery(t *testing.T) {
	g := &Gateway{nextSeq: 1, log: make(map[uint64][]byte)}
	if g.Record(twime.EmptyBook{}) != 1 {
		t.Fatal("missing initial sequence")
	}
	for _, m := range []twime.Marshaler{twime.FloodReject{}, twime.SessionReject{}, twime.BusinessMessageReject{}} {
		if g.Push(m) != 0 || g.Record(m) != 0 || g.NextSeq() != 2 || len(g.log) != 1 {
			t.Fatalf("session template %d advanced recovery", m.Template())
		}
	}
	if g.Push(twime.EmptyBook{}) != 2 || g.NextSeq() != 3 || len(g.log) != 2 {
		t.Fatal("application sequence gap")
	}
}

func TestRetransmitRequiresCompleteHistory(t *testing.T) {
	g := &Gateway{nextSeq: 1, log: make(map[uint64][]byte)}
	g.Record(twime.EmptyBook{})
	g.Record(twime.OrderCancelResponse{ClOrdID: 42})
	request := twime.RetransmitRequest{Timestamp: 123, FromSeqNo: 1, Count: 2}
	expected := twime.Retransmission{RequestTimestamp: 123, NextSeqNo: 1, Count: 2}.Append(nil)
	expected = append(expected, g.log[1]...)
	expected = append(expected, g.log[2]...)
	if !bytes.Equal(g.retransmit(request), expected) {
		t.Fatal("header or content mismatch")
	}
	for _, invalid := range []twime.RetransmitRequest{
		{FromSeqNo: 0, Count: 1}, {FromSeqNo: 1, Count: 0}, {FromSeqNo: 2, Count: 2}, {FromSeqNo: ^uint64(0), Count: 2},
	} {
		if g.retransmit(invalid) != nil {
			t.Fatal("invalid replay range")
		}
	}
	delete(g.log, 2)
	if g.retransmit(request) != nil {
		t.Fatal("incomplete replay")
	}
}
