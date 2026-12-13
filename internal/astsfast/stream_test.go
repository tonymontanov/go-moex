package astsfast

import (
	"net/netip"
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

func testStream(t *testing.T) (*Stream, time.Time) {
	t.Helper()
	now, _ := sendingTime(phaseClock)
	s, err := NewStream(StreamConfig{Market: "currency", Board: "CETS", Symbol: "GLDRUB_TOM", Holdback: 10 * time.Millisecond, Silence: time.Second, MaxSnapshotAge: 3 * time.Second, MaxDelay: 200 * time.Millisecond, MaxFuture: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	return s, now
}

func logical(t *testing.T, name, leg string) netip.AddrPort {
	t.Helper()
	dst, err := Destination("currency", name, leg)
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

func TestTimedWindowAndCopies(t *testing.T) {
	s, at := testStream(t)
	a, b := logical(t, "OLR", "A"), logical(t, "OLR", "B")
	msg := heartbeat(3, phaseClock)
	if err := s.Feed(at, a, msg); err != nil {
		t.Fatal(err)
	}
	if err := s.Feed(at, b, msg); err != nil {
		t.Fatal(err)
	}
	if v, err := s.Poll(at); err != nil || v.Pending != 1 || !v.Channels[0].A || !v.Channels[0].B {
		t.Fatal(v, err)
	}
	if v, err := s.Poll(at.Add(s.cfg.Holdback)); err != nil || v.Pending != 0 || s.lines.Updates.Both != 1 {
		t.Fatal(v, err)
	}
	if err := s.Feed(at.Add(time.Second/2), b, msg); err != nil {
		t.Fatal(err)
	}
	// Точная копия не продлевает срок жизни.
	if v, err := s.Poll(at.Add(time.Second)); err != nil || v.State != "stale" || v.Resets != 1 || v.Channels[0].B {
		t.Fatal(v, err)
	}
	s, at = testStream(t)
	if err := s.Feed(at, a, msg); err != nil {
		t.Fatal(err)
	}
	if err := s.Feed(at.Add(20*time.Millisecond), b, msg); err != nil {
		t.Fatal(err)
	}
	if v, err := s.Poll(at.Add(20 * time.Millisecond)); err != nil || !v.Channels[0].B || v.Pending != 0 {
		t.Fatal(v, err)
	}
	if err := s.Feed(at.Add(25*time.Millisecond), b, heartbeat(3, phaseClock+1)); err == nil {
		t.Fatal("не замечено противоречие")
	}
	if v, err := s.Poll(at.Add(time.Second)); err == nil || v.State != "failed" || v.Book != nil {
		t.Fatal(v, err)
	}
}

func TestBurstRetainsReorderTime(t *testing.T) {
	s, at := testStream(t)
	dst := logical(t, "OLR", "A")
	for i := uint32(2); i < 400; i++ {
		if err := s.Feed(at, dst, heartbeat(i, phaseClock+uint64(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Feed(at.Add(time.Millisecond), logical(t, "OLR", "B"), heartbeat(1, phaseClock)); err != nil {
		t.Fatal(err)
	}
	if v, err := s.Poll(at.Add(11 * time.Millisecond)); err != nil || v.Pending != 0 || s.lines.Heartbeats != 399 || s.lines.Updates.Missing != 0 {
		t.Fatal(v, err)
	}
}

func TestStreamClock(t *testing.T) {
	for _, delta := range []time.Duration{-time.Second, time.Second} {
		s, at := testStream(t)
		if err := s.Feed(at.Add(delta), logical(t, "ISF", "B"), heartbeat(2, phaseClock)); err == nil {
			t.Fatal("приняты недостоверные часы")
		}
	}
	s, at := testStream(t)
	if _, err := s.Poll(at); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Poll(at.Add(-time.Nanosecond)); err == nil {
		t.Fatal("убывание часов приёма")
	}
}

func streamWithBook(t *testing.T) (*Stream, time.Time) {
	s, at := testStream(t)
	s.lastSnapshot = at
	for _, ch := range streams {
		s.seen[ch.channel][0] = at
	}
	ref := s.lines.Reference
	ref.Latest = &Instrument{Rule: Rule{Board: "CETS", Period: "N", Status: 17, RoundLot: decimal.NewFromInt(1), LotDivider: 1}, Tick: decimal.NewFromInt(1)}
	ref.atSnapshot = ref.Latest
	ref.Phase = Phase{State: verified, verifiedAt: at, normal: true, securityKnown: true}
	bid, ask := row(1, "a", 0, 10), row(2, "b", 0, 11)
	bid.Status, ask.Status = "O", "O"
	ask.Kind, ask.Price = "1", decimal.NewFromInt(101)
	r := s.lines.book
	r.LastReport, r.watermark, r.lastTime = 2, 102, phaseClock
	r.current = book{"a": bid, "b": ask}
	return s, at
}

func TestStreamIncrementAndInvalidation(t *testing.T) {
	s, now := streamWithBook(t)
	r := s.lines.book
	changed := row(3, "a", 1, 7)
	changed.Status = "O"
	if err := r.Feed(Message{Entries: []Entry{changed}}); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		v, err := s.Poll(now.Add(time.Duration(i)))
		if err != nil || v.State != "tracking" || v.Book == nil || v.Book.Report != 3 || v.Book.VerifiedReport != 2 || v.Book.Bids[0].Quantity.String() != "7" || r.current["a"].Quantity.String() != "10" {
			t.Fatal(v, err)
		}
	}
	r.assembling = book{}
	r.start = Message{SecurityStatus: 18, TradingStatus: 100}
	if v, err := s.Poll(now.Add(time.Millisecond)); err != nil || v.State != blocked || v.Book != nil {
		t.Fatal(v, err)
	}
	r.assembling = nil
	delete(r.pending, 3)
	r.pending[4] = row(4, "a", 1, 5)
	if v, err := s.Poll(now.Add(time.Millisecond)); err != nil || v.State != "gap" || v.Book != nil {
		t.Fatal(v, err)
	}
}

func TestStreamSilenceAndExpiry(t *testing.T) {
	s, now := streamWithBook(t)
	for _, ch := range streams {
		s.seen[ch.channel][1] = now.Add(time.Second / 2)
	}
	if v, err := s.Poll(now.Add(time.Second)); err != nil || v.Channels[0].A || !v.Channels[0].B || v.Book == nil {
		t.Fatal(v, err)
	}
	if v, err := s.Poll(now.Add(2 * time.Second)); err != nil || v.State != "stale" || v.Book != nil || v.Resets != 1 {
		t.Fatal(v, err)
	}
	for _, ch := range streams {
		if err := s.Feed(now.Add(2*time.Second), logical(t, ch.name, "A"), heartbeat(9, phaseClock+2000000)); err != nil {
			t.Fatal(err)
		}
	}
	if v, err := s.Poll(now.Add(2100 * time.Millisecond)); err != nil || v.Book != nil || s.lines.Reference.Latest != nil {
		t.Fatal(v, err)
	}
	s, now = streamWithBook(t)
	s.cfg.Silence = time.Minute
	if v, err := s.Poll(now.Add(3 * time.Second)); err != nil || v.Book != nil || v.State != "stale" {
		t.Fatal(v, err)
	}
	if v, err := s.Poll(now.Add(4 * time.Second)); err != nil || v.Book != nil || v.Resets != 0 {
		t.Fatal(v, err)
	}
}

func TestUnresolvedGapHidesBook(t *testing.T) {
	for _, name := range []string{"OLR", "ISF"} {
		t.Run(name, func(t *testing.T) {
			s, at := streamWithBook(t)
			a, b := logical(t, name, "A"), logical(t, name, "B")
			if err := s.Feed(at, a, heartbeat(1, phaseClock)); err != nil {
				t.Fatal(err)
			}
			at = at.Add(s.cfg.Holdback)
			if err := s.Feed(at, a, heartbeat(3, phaseClock+2)); err != nil {
				t.Fatal(err)
			}
			if v, err := s.Poll(at); err != nil || v.State != "gap" || v.Book != nil {
				t.Fatal(v, err)
			}
			if err := s.Feed(at, b, heartbeat(2, phaseClock+1)); err != nil {
				t.Fatal(err)
			}
			if v, err := s.Poll(at.Add(s.cfg.Holdback)); err != nil || v.State != verified || v.Book == nil {
				t.Fatal(v, err)
			}
		})
	}
}

func TestQueueDoesNotRefreshLine(t *testing.T) {
	s, at := testStream(t)
	dst := logical(t, "OLR", "B")
	if err := s.FeedReceived(at.Add(150*time.Millisecond), at, dst, heartbeat(1, phaseClock)); err != nil {
		t.Fatal(err)
	}
	v, err := s.Poll(at.Add(150 * time.Millisecond))
	if err != nil || v.Pending != 0 || !v.Channels[0].UntilB.Equal(at.Add(time.Second)) {
		t.Fatal(v, err)
	}
	v, err = s.Poll(at.Add(time.Second))
	if err != nil || v.State != "stale" || v.Resets != 1 || v.Channels[0].B {
		t.Fatal(v, err)
	}
	if err := s.FeedReceived(v.At, v.At.Add(-time.Millisecond), dst, heartbeat(2, phaseClock+999000)); err != nil {
		t.Fatal(err)
	}
	v, err = s.Poll(v.At)
	if err != nil || v.Channels[0].B || v.Pending != 0 {
		t.Fatal(v, err)
	}
}

func TestFirstPacketAfterSilence(t *testing.T) {
	s, at := testStream(t)
	dst := logical(t, "ISF", "B")
	if err := s.Feed(at, dst, heartbeat(1, phaseClock)); err != nil {
		t.Fatal(err)
	}
	received := at.Add(1100 * time.Millisecond)
	now := received.Add(time.Millisecond)
	if err := s.FeedReceived(now, received, dst, heartbeat(2, phaseClock+1100000)); err != nil {
		t.Fatal(err)
	}
	if v, err := s.Poll(now); err != nil || v.Resets != 1 || !v.Channels[3].B || v.Pending != 1 {
		t.Fatal(v, err)
	}
}

func TestBookExpiresBetweenPolls(t *testing.T) {
	s, at := streamWithBook(t)
	s.seen[updates][0] = at.Add(-time.Second + time.Millisecond)
	v, err := s.Poll(at)
	if err != nil || v.Book == nil || !v.Book.ValidUntil.Equal(at.Add(time.Millisecond)) {
		t.Fatal(v, err)
	}
}

func TestOrphanSnapshotFragmentInvalidatesVerifiedBook(t *testing.T) {
	s, at := streamWithBook(t)
	l := s.lines
	l.stats(snapshots).last = 10
	m := Message{Sequence: 12, SendingTime: phaseClock, Template: CurrencySnapshot, Snapshot: true, Symbol: l.book.Symbol, Board: l.book.Board, First: false, Last: true, SecurityStatus: 18, TradingStatus: 100, Report: 3, Watermark: 104, Entries: []Entry{row(3, "a", 0, 10)}}
	l.queue = append(l.queue, &packet{key: packetKey{feed: snapshots, seq: 12, stamp: phaseClock}, msg: m, lines: 1, received: at})
	v, err := s.Poll(at.Add(20 * time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if l.stats(snapshots).Missing != 1 {
		t.Fatal("не воспроизведён пропуск OLS")
	}
	if v.Book != nil {
		t.Errorf("после потери начала W state=%s book=%v incomplete=%d", v.State, v.Book.Report, l.book.Incomplete)
	}
}
