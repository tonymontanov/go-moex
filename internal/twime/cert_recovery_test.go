package twime_test

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// 3-1 и 3-2. Отдельная сессия имитатора с заранее заданной историей.
func TestCertificationRecovery(t *testing.T) {
	g := twimetest.New(t)
	var history []twime.Marshaler
	for i := 1; i <= 5; i++ {
		m := twime.ExecutionSingleReport{ClOrdID: 101, OrderID: 201, TrdMatchID: int64(300 + i),
			Timestamp: twime.TimestampOf(time.Date(2026, 12, 15, 12, 0, i, 0, time.UTC)),
			LastQty:   1, OrderQty: uint32(5 - i), LastPx: 100000, SecurityID: 305203, TradingSessionID: 6543, Side: twime.SideBuy}
		history = append(history, m)
		g.Record(m)
	}
	var wire certWire
	s, l := dialTest(t, g, twime.Config{Dialer: wire.dial, KeepaliveInterval: time.Minute})
	g.Expect(twime.TemplateEstablish, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	next := s.NextSeqNo()
	if next != 6 {
		t.Fatal("incorrect history size")
	}
	if err := s.Send(ctx, twime.Sequence{NextSeqNo: twime.NullUint64}); err != nil {
		t.Fatal(err)
	}
	beat, err := g.Expect(twime.TemplateSequence, time.Second).Sequence()
	if err != nil || beat.NextSeqNo != twime.NullUint64 {
		t.Fatal("client heartbeat")
	}
	for _, q := range []struct {
		from  uint64
		count uint32
	}{{0, 1}, {1, 0}, {1, 6}, {6, 1}, {twime.NullUint64, 2}} {
		if !errors.Is(s.Replay(q.from, q.count), twime.ErrRecovery) {
			t.Fatal("invalid replay range accepted")
		}
	}
	if err := s.Replay(1, uint32(next-1)); err != nil {
		t.Fatal(err)
	}
	req := g.Expect(twime.TemplateRetransmitRequest, time.Second)
	if binary.LittleEndian.Uint64(req.Body[8:]) != 1 || binary.LittleEndian.Uint32(req.Body[16:]) != 5 {
		t.Fatal("wrong replay request")
	}
	for i, m := range history {
		f := l.next(t, time.Second)
		if !f.Retransmitted || f.SeqNo != uint64(i+1) {
			t.Fatal("wrong replay sequence")
		}
		if _, err := twime.CertificationLine(f, m); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-s.Recovered():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if s.Err() != nil || s.NextSeqNo() != next {
		t.Fatal("live cursor changed")
	}
	if err := s.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	wire.verify(t, history)
}
