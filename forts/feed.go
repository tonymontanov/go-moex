/*
FILE: forts/feed.go

DESCRIPTION:
Feed layer of BookSession: merges the redundant A/B Incremental feeds,
reorders by MsgSeqNum and recovers small gaps through the TCP Replay
service before declaring them lost.

	packet from A or B ──► seq == expected?  ──yes──► process, drain pending
	                        │ seq < expected ──────► verify duplicate
	                        └ seq > expected ──────► hold a copy in pending,
	                                                 arm the gap timer

When the timer fires the packets [expected, first pending) are missing on
both feeds. If a Replay endpoint is configured and the gap is within the
service limit (1000 packets), a replay is requested in the background;
replayed packets enter through the same path. Otherwise — or if the
replay fails — the gap is skipped: the pending packets are processed and
all books require covering snapshots, including quiet instruments.

SequenceReset is handled before any of this (its packet is numbered in
the new sequence): pending packets of the old numbering are dropped.
*/
package forts

import (
	"bytes"
	"context"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/internal/simba"
)

// Replayer — TCP Replay service abstraction (simba.ReplayClient satisfies
// it; tests substitute a fake).
type Replayer interface {
	Replay(ctx context.Context, begSeq, endSeq uint32, handler func(buf []byte)) (simba.ReplayResult, error)
}

// FeedConfig — reordering/recovery knobs of BookSession.
type FeedConfig struct {
	// GapTimeout — how long a missing packet may stay missing on both
	// feeds before recovery starts. Also bounds the wait for the next
	// fragment of an open transaction. A/B skew on production is well below a
	// millisecond; default 20ms.
	GapTimeout time.Duration
	// MaxPending — cap on held-back packets while a gap is open (copies of
	// datagrams). Default 65536 (~50 MB worst case, ~20 s of peak traffic).
	// On overflow the gap is skipped immediately.
	MaxPending int
	// Replayer — TCP Replay client; nil disables replay recovery.
	Replayer Replayer
	// ReplayTimeout bounds one replay attempt; default 3s.
	ReplayTimeout time.Duration
}

// Retain exact bytes across the A/B skew window. Listener buffers are
// borrowed. Preallocate space for normal datagrams and reuse larger slots.
type packetCopies [256][]byte

func (c *packetCopies) remember(seq uint32, buf []byte) {
	if c[0] == nil {
		const stride = 1500
		var backing = make([]byte, len(c)*stride)
		for i := range c {
			c[i] = backing[:0:stride]
			backing = backing[stride:]
		}
	}
	var i = seq % uint32(len(c))
	c[i] = append(c[i][:0], buf...)
}

func (c *packetCopies) get(seq uint32) []byte {
	var buf = c[seq%uint32(len(c))]
	if simba.PacketHeaderSeq(buf) == seq {
		return buf
	}
	return nil
}

func (c *packetCopies) reset() {
	for i := range c {
		c[i] = c[i][:0]
	}
}

type feedState struct {
	copies       packetCopies
	resetPacket  []byte
	have         bool
	lastReset    uint64
	expected     uint32
	pending      map[uint32][]byte
	minPend      uint32 // smallest key in pending (0 when empty).
	timer        *time.Timer
	replayWindow *replayWindow
	replayCtx    context.Context
	replayCancel context.CancelFunc
}

func (s *BookSession) feedInit() {
	if s.cfg.Feed.GapTimeout <= 0 {
		s.cfg.Feed.GapTimeout = 20 * time.Millisecond
	}
	if s.cfg.Feed.MaxPending <= 0 {
		s.cfg.Feed.MaxPending = 65536
	}
	if s.cfg.Feed.ReplayTimeout <= 0 {
		s.cfg.Feed.ReplayTimeout = 3 * time.Second
	}
	s.feed.pending = make(map[uint32][]byte)
}

// HandleIncrementalPacket is the entry point for datagrams of the
// Incremental feed (either leg). Exposed for replay/testing.
func (s *BookSession) HandleIncrementalPacket(buf []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.feedAcceptLocked(buf)
}

func (s *BookSession) feedAcceptLocked(buf []byte) {
	var f = &s.feed
	var p, err = simba.ParsePacket(buf, 0)
	var h = p.Header()
	if err != nil || !h.IsIncremental() || h.MsgSeqNum == 0 || h.IsStartOfSnapshot() || h.IsEndOfSnapshot() {
		// Even a truncated header can identify a loss beyond expected.
		s.corruptIncrementalLocked(max(f.expected, simba.PacketHeaderSeq(buf)))
		return
	}
	if h.SendingTime < f.lastReset {
		s.countDuplicateLocked()
		return
	}
	var first, ok, firstErr = p.Next()
	if first.Kind == simba.KindSequenceReset {
		var newSeq, valid = first.SequenceReset()
		var _, more, tailErr = p.Next()
		if !valid || newSeq == 0 || !h.IsLastFragment() || more || tailErr != nil {
			s.corruptLocked(max(f.expected, h.MsgSeqNum))
			return
		}
		if f.resetPacket != nil && h.SendingTime == f.lastReset {
			s.checkCopyLocked(f.resetPacket, buf, s.lastPacketLocked())
			return
		}
		s.feedResetLocked()
		f.lastReset = h.SendingTime
		f.resetPacket = append(f.resetPacket[:0], buf...)
		f.have, f.expected = true, newSeq
		s.onSequenceReset()
		return
	}
	var seq = h.MsgSeqNum
	if w := f.replayWindow; w != nil && w.udp != nil && seq >= w.left && seq <= w.right {
		if prev, seen := w.udp[seq]; !seen {
			w.udp[seq] = bytes.Clone(buf)
		} else if !bytes.Equal(prev, buf) {
			// A later matching copy cannot resolve a known disagreement.
			w.udp[seq] = nil
		}
	}
	if !f.have {
		f.have, f.expected = true, seq
		s.lossThrough = max(s.lossThrough, seq-1)
	}
	switch {
	case seq == f.expected:
		f.copies.remember(seq, buf)
		f.expected++
		if firstErr != nil || !ok {
			s.corruptIncrementalLocked(seq)
		} else {
			s.processIncrementalLocked(&p, first)
		}
		s.feedDrainLocked()
	case seq < f.expected:
		var prev = f.copies.get(seq)
		if prev == nil && f.replayWindow != nil {
			prev = f.replayWindow.udp[seq]
		}
		if prev == nil && seq <= s.lossThrough {
			// Outside the observed stream or already covered by recovery.
			s.countDuplicateLocked()
			return
		}
		s.checkCopyLocked(prev, buf, s.lastPacketLocked())
	default:
		if held, found := f.pending[seq]; found {
			if held != nil && !bytes.Equal(held, buf) {
				// Neither copy is authoritative, even if one is EmptyBook.
				f.pending[seq] = nil
				s.corruptLocked(seq)
				return
			}
			s.countDuplicateLocked()
			return
		}
		f.pending[seq] = append([]byte(nil), buf...)
		if f.minPend == 0 || seq < f.minPend {
			f.minPend = seq
		}
		// Сначала учитываем пришедший номер: он может предшествовать
		// всей очереди, и тогда именно с него надо продолжить.
		if len(f.pending) > s.cfg.Feed.MaxPending {
			s.feedSkipGapLocked("pending buffer overflow")
			return
		}
		s.armGapTimerLocked()
	}
}

func (s *BookSession) lastPacketLocked() uint32 {
	if !s.feed.have {
		return 0
	}
	return s.feed.expected - 1
}

func (s *BookSession) countDuplicateLocked() {
	s.stats.IncDuplicates++
	s.metricInc(s.metrics.dups)
}

func (s *BookSession) checkCopyLocked(prev, buf []byte, through uint32) {
	if !bytes.Equal(prev, buf) {
		s.corruptLocked(through)
		return
	}
	s.countDuplicateLocked()
}

// feedDrainLocked processes consecutive pending packets from expected on.
func (s *BookSession) feedDrainLocked() {
	var f *feedState = &s.feed
	for len(f.pending) > 0 {
		var buf []byte
		var ok bool
		buf, ok = f.pending[f.expected]
		if !ok {
			break
		}
		delete(f.pending, f.expected)
		if buf == nil {
			s.rejectReplayLocked(f.expected)
			s.invalidateFeedLocked(f.expected)
			f.expected++
			continue
		}
		f.copies.remember(f.expected, buf)
		f.expected++
		var p, _ = simba.ParsePacket(buf, 0) // checked before queueing
		var first, valid, err = p.Next()
		if err != nil || !valid {
			s.corruptIncrementalLocked(f.expected - 1)
			continue
		}
		s.processIncrementalLocked(&p, first)
	}
	f.minPend = 0
	for k := range f.pending {
		if f.minPend == 0 || k < f.minPend {
			f.minPend = k
		}
	}
	// expected сдвинулся. Дадим второй линии полный интервал уже
	// для следующего пропуска, даже если его заметили перед тайм-аутом.
	if f.timer != nil {
		f.timer.Stop()
		f.timer = nil
	}
	if len(f.pending) != 0 {
		s.armGapTimerLocked()
	}
}

// Следующий разрыв может остаться в очереди даже без новых пакетов UDP.
func (s *BookSession) armGapTimerLocked() {
	f := &s.feed
	if f.timer != nil || f.replayCtx != nil || s.client != nil && s.cfg.Offline {
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(s.cfg.Feed.GapTimeout, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		// Stop мог застать уже запущенный обработчик до захвата блокировки.
		if f.timer != timer {
			return
		}
		f.timer = nil
		s.onGapTimeoutLocked()
	})
	f.timer = timer
}

func (s *BookSession) onGapTimeoutLocked() {
	var f *feedState = &s.feed
	if len(f.pending) == 0 || f.minPend <= f.expected {
		s.feedDrainLocked()
		return
	}
	if s.client != nil {
		if s.client.cfg.Replay == nil {
			s.feedSkipGapLocked("no paired replay available")
			return
		}
		ctx := s.runCtx
		if ctx == nil {
			ctx = context.Background()
		}
		run := s.client.prepareReplayLocked(ctx)
		go run()
		return
	}
	var beg, end uint32 = f.expected, f.minPend - 1
	if s.cfg.Feed.Replayer != nil && end-beg+1 <= simba.ReplayMaxPackets {
		s.startReplayLocked(beg, end)
		return
	}
	s.feedSkipGapLocked("no replay available")
}

func (s *BookSession) startReplayLocked(beg, end uint32) {
	var f *feedState = &s.feed
	s.stats.Replays++
	s.metricInc(s.metrics.replays)
	var ctx context.Context
	var cancel context.CancelFunc
	ctx, cancel = context.WithTimeout(context.Background(), s.cfg.Feed.ReplayTimeout)
	f.replayCtx, f.replayCancel = ctx, cancel
	s.publishReadinessLocked()
	s.logger.Warn("forts: Incremental feed gap, requesting TCP replay", moex.Int("from", int64(beg)), moex.Int("to", int64(end)))
	go func() {
		defer cancel()
		var res simba.ReplayResult
		var err error
		res, err = s.cfg.Feed.Replayer.Replay(ctx, beg, end, func(buf []byte) {
			var seq uint32 = simba.PacketHeaderSeq(buf)
			if seq < beg || seq > end {
				return
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if f.replayCtx == ctx && ctx.Err() == nil {
				s.feedAcceptLocked(buf)
			}
		})
		s.mu.Lock()
		defer s.mu.Unlock()
		// Смена нумерации или остановка.
		if f.replayCtx != ctx {
			return
		}
		f.replayCtx, f.replayCancel = nil, nil
		defer s.publishReadinessLocked()
		if err != nil {
			s.stats.ReplayFailures++
			s.metricInc(s.metrics.replayFailures)
			s.logger.Warn("forts: TCP replay failed", moex.Err(err))
		} else {
			s.stats.ReplayedPackets += uint64(res.Packets)
		}
		if f.expected <= end && len(f.pending) > 0 && f.minPend > f.expected {
			// Пропускаем только остаток запрошенного диапазона.
			s.feedSkipGapLocked("after replay")
		} else {
			s.feedDrainLocked()
		}
	}()
}

// feedSkipGapLocked declares [expected, minPend) lost and moves on.
func (s *BookSession) feedSkipGapLocked(reason string) {
	var f *feedState = &s.feed
	if len(f.pending) == 0 || f.minPend <= f.expected {
		s.feedDrainLocked()
		return
	}
	var missing uint64 = uint64(f.minPend - f.expected)
	s.stats.IncGaps++
	s.stats.IncMissing += missing
	s.metricInc(s.metrics.gaps)
	_ = reason
	s.logger.Warn("forts: Incremental feed gap declared lost", moex.Int("from", int64(f.expected)), moex.Int("to", int64(f.minPend-1)), moex.Int("pending", int64(len(f.pending))))
	f.expected = f.minPend
	s.invalidateFeedLocked(f.expected - 1)
	// The missing range may contain a clearing EmptyBook. A sessionless
	// heartbeat gives us a time boundary for a new snapshot generation.
	if p, err := simba.ParsePacket(f.pending[f.expected], 0); err == nil {
		var inc, _ = p.Incremental()
		if m, ok, _ := p.Next(); ok && m.Kind == simba.KindHeartbeat && inc.ExchangeTradingSessionID == simba.NullUint32 {
			s.postGapHeartbeat = p.Header().SendingTime
		}
	}
	s.feedDrainLocked()
}

// feedResetLocked drops everything held (numbering restarted).
func (s *BookSession) feedResetLocked() {
	var f *feedState = &s.feed
	s.stopRecoveryLocked()
	f.copies.reset()
	f.have = false
	f.expected = 0
}

func (s *BookSession) stopRecoveryLocked() {
	var f = &s.feed
	clear(f.pending)
	f.replayWindow = nil
	f.minPend = 0
	if f.timer != nil {
		f.timer.Stop()
		f.timer = nil
	}
	if f.replayCancel != nil {
		f.replayCancel()
		f.replayCtx, f.replayCancel = nil, nil
	}
}

// FeedExpected returns the next Incremental MsgSeqNum the session expects
// (ok=false before the first packet). Everything below it has been
// processed or declared lost.
func (s *BookSession) FeedExpected() (uint32, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.feed.expected, s.feed.have
}

// FeedPending returns how many packets are currently held back.
func (s *BookSession) FeedPending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.feed.pending)
}
