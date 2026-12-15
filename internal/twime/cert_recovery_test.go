package twime_test

import (
	"bytes"
	"context"
	"os"
	"slices"

	"encoding/binary"
	"errors"
	"github.com/shopspring/decimal"
	"github.com/tonymontanov/go-moex/forts/plaza"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// 3-1 и 3-2. Отдельная сессия имитатора после записи пяти исполнений.
func TestCertificationRecovery(t *testing.T) {
	g := twimetest.New(t)
	var source certWire
	live, journal := dialTest(t, g, source.config(twime.Config{KeepaliveInterval: time.Minute}))
	g.Expect(twime.TemplateEstablish, time.Second)
	var original, replay []twime.Frame
	var history []twime.Marshaler
	for i := 1; i <= 5; i++ {
		m := twime.ExecutionSingleReport{ClOrdID: 101, OrderID: 201, TrdMatchID: int64(300 + i),
			Timestamp: twime.TimestampOf(time.Date(2026, 12, 15, 12, 0, i, 0, time.UTC)),
			LastQty:   1, OrderQty: uint32(5 - i), LastPx: 100000, SecurityID: 305203, TradingSessionID: 6543, Side: twime.SideBuy}
		history = append(history, m)
		g.Push(m)
		original = append(original, journal.next(t, time.Second))
	}
	if err := live.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateTerminate, time.Second)
	source.verify(t, history)
	var wire certWire
	s, l := dialTest(t, g, wire.config(twime.Config{KeepaliveInterval: time.Minute}))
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
		replay = append(replay, f)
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
	file, err := os.Open("testdata/recovery.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	snap, err := plaza.Replay(file, "TEST001")
	if err != nil {
		t.Fatal(err)
	}
	if !matchesRecovery(original, replay, snap.Deals) {
		t.Fatal("Recovery не совпал с исходной сессией или Plaza")
	}
	t.Run("пропуск", func(t *testing.T) {
		if matchesRecovery(original, replay[:4], snap.Deals) || matchesRecovery(original, replay, snap.Deals[:4]) {
			t.Fatal("пропуск принят")
		}
	})
	t.Run("дубль", func(t *testing.T) {
		dup := slices.Clone(replay)
		dup[2].Body = dup[1].Body
		deals := slices.Clone(snap.Deals)
		deals[2] = deals[1]
		if matchesRecovery(original, dup, snap.Deals) || matchesRecovery(original, replay, deals) {
			t.Fatal("дубль принят")
		}
	})
	t.Run("изменение", func(t *testing.T) {
		changed := slices.Clone(replay)
		m, err := changed[2].ExecutionSingleReport()
		if err != nil {
			t.Fatal(err)
		}
		m.LastPx++
		f, err := twime.NewReader(bytes.NewReader(m.Append(nil))).ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		changed[2].Body = f.Body
		deals := slices.Clone(snap.Deals)
		deals[2].Price = "1.00001"
		if matchesRecovery(original, changed, deals) || matchesRecovery(original, replay, deals) {
			t.Fatal("изменение принято")
		}
	})
}

// Один клиент, одна покупка в одной сессии. Порядок репликации Plaza
// независим от SeqNo, поэтому сопоставляем исполнения по номеру сделки.
func matchesRecovery(original, replay []twime.Frame, deals []plaza.Row) bool {
	if len(original) == 0 || len(original) != len(replay) || len(deals) != len(original) {
		return false
	}
	pending := make(map[int64]plaza.Row)
	for _, d := range deals {
		if _, ok := pending[d.Deal]; ok {
			return false
		}
		pending[d.Deal] = d
	}
	for i, f := range replay {
		o := original[i]
		if o.Retransmitted || !f.Retransmitted || o.SeqNo != uint64(i+1) || f.SeqNo != o.SeqNo || o.Header != f.Header || !bytes.Equal(o.Body, f.Body) {
			return false
		}
		m, err := f.ExecutionSingleReport()
		if err != nil {
			return false
		}
		d, ok := pending[m.TrdMatchID]
		px, err := decimal.NewFromString(d.Price)
		if !ok || err != nil || !px.Equal(decimal.New(m.LastPx, -5)) || d.Session != m.TradingSessionID || d.Instrument != m.SecurityID || m.Side != twime.SideBuy || d.BuyOrder != m.OrderID || d.SellOrder != 0 || d.Quantity != int64(m.LastQty) {
			return false
		}
		delete(pending, m.TrdMatchID)
	}
	return len(pending) == 0
}
