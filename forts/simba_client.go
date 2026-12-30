package forts

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/internal/simba"
)

// SIMBAClientConfig selects paired recovery and the timing policy.
type SIMBAClientConfig struct {
	// Offline uses explicit Recover and EndOfInput instead of wall-clock timers.
	Offline                            bool
	Replay                             SIMBAReplay
	GapTimeout, ReplayTimeout          time.Duration
	MaxPending, LateJoinBufferMessages int
	// MaxAge limits the age of a book observation. Zero reports age only.
	MaxAge time.Duration
	// DecodeGroup resolves template 22 against the caller's schema and
	// membership data. An unresolved group keeps the phase unknown.
	// The second argument is the zero-based message index in the packet.
	// The packet is borrowed. Do not call HandlePacket from this callback.
	DecodeGroup func(SIMBAPacket, int) (SIMBAGroupStatus, error)
}

// SIMBAView is a detached top of book at one observation time. Prices
// are Decimal5 mantissas. Valid requires continuity, freshness and a
// nonnegative spread when both sides exist. Phase is independent and
// never authorizes an order.
type SIMBAView struct {
	SecurityID int32
	Session    uint32
	// Generation counts accepted bases for this instrument in this client.
	Generation uint64
	// Packet is the feed cursor, including declared losses. Watermark
	// identifies the snapshot or EmptyBook that seeded this generation.
	Packet, Watermark, RptSeq uint32
	HasRptSeq                 bool
	// Nanoseconds since the Unix epoch. Age uses SendingTime, never
	// the local time at which a Replay response completed.
	SendingTime, TransactionTime uint64
	Age                          time.Duration
	Valid                        bool
	Reason                       string
	Bid, Ask, BidSize, AskSize   int64
	HasBid, HasAsk               bool
	SIMBAPhaseView
}

// SIMBAPhaseView is the session and instrument status at one observation.
type SIMBAPhaseView struct {
	Phase       SIMBAPhase
	PhaseTime   uint64
	PhaseAge    time.Duration
	PhaseReason string
	LatePhases  uint64
}

type simbaBookMeta struct {
	generation, sent, tx   uint64
	pendingSeq             uint32
	pendingSent, pendingTx uint64
	watermark              uint32
	reason                 string
	instrument, group      phaseHistory
	late                   uint64
}

// SIMBAClient combines the two ORDERS-LOG feeds and FUT-INFO A/B.
// One BookSession lock protects publication, phase transitions and Replay
// commits. Network I/O never runs under that lock.
type SIMBAClient struct {
	cfg                      SIMBAClientConfig
	books                    *BookSession
	directory                FuturesDirectory
	sessionPhase             phaseHistory
	replayPhaseGap           bool
	info                     phaseFeed
	phaseProblem             string
	phaseFloor, unknownGroup uint64
	emptyBookTime            uint64
	stopped                  bool
}

// NewSIMBAClient constructs an independent client. Subscribe before delivery.
func NewSIMBAClient(cfg SIMBAClientConfig) *SIMBAClient {
	c := &SIMBAClient{cfg: cfg}
	c.books = NewBookSession(BookSessionConfig{
		Offline: cfg.Offline, LateJoinBufferMessages: cfg.LateJoinBufferMessages,
		Feed: FeedConfig{GapTimeout: cfg.GapTimeout, ReplayTimeout: cfg.ReplayTimeout, MaxPending: cfg.MaxPending},
	})
	c.books.client = c
	return c
}

// Subscribe starts collecting a book without exposing the mutable engine.
func (c *SIMBAClient) Subscribe(id int32) { c.books.Subscribe(id) }

// Lookup uses only the paired FUT-INFO Replay directory.
func (c *SIMBAClient) Lookup(session, id int32, at time.Time, maxAge time.Duration, reference *plaza.FuturesDirectory) (Future, error) {
	return c.directory.Lookup(session, id, at, maxAge, reference)
}

// Stats returns a copy of the book and recovery counters.
func (c *SIMBAClient) Stats() BookSessionStats { return c.books.Stats() }

// Run consumes all eight SSM streams and revokes books on any receiver exit.
// Use a new client for the next receiver lifetime.
func (c *SIMBAClient) Run(ctx context.Context, config moex.SIMBAConfig) error {
	if c.cfg.Offline {
		return errors.New("forts: offline SIMBA client")
	}
	s := c.books
	s.mu.Lock()
	if s.runCtx != nil || c.stopped {
		s.mu.Unlock()
		return errors.New("forts: SIMBA receiver already used")
	}
	s.runCtx = ctx
	s.mu.Unlock()
	err := ReceiveSIMBA(ctx, config, c.HandlePacket)
	s.mu.Lock()
	c.stopped = true
	s.stopRecoveryLocked()
	s.discardTransactionLocked()
	s.mu.Unlock()
	return err
}

// EndOfInput revokes any incomplete transaction or pending gap and stops
// timers. Complete offline books remain readable.
func (c *SIMBAClient) EndOfInput() { c.books.EndOfInput() }

// HandlePacket accepts packets in receive order. The caller may reuse Data
// after return. Feed loss and corrupt book packets are reflected in Snapshot
// and Stats, allowing a later covering snapshot to restore readiness.
func (c *SIMBAClient) HandlePacket(packet SIMBAPacket) error {
	if packet.Line != 'A' && packet.Line != 'B' {
		return errors.New("forts: invalid SIMBA line")
	}
	switch packet.Channel {
	case SIMBAOrderLog:
		c.books.HandleIncrementalPacket(packet.Data)
	case SIMBAOrdersSnapshot:
		c.books.HandleSnapshotPacket(packet.Data)
	case SIMBAInstruments, SIMBAInstrumentsIncremental:
		return c.handleInfo(packet)
	default:
		return errors.New("forts: invalid SIMBA channel")
	}
	return nil
}

// Snapshot takes an atomic value copy. Neither an uncommitted transaction
// nor a gap awaiting the second line or Replay can publish levels.
func (c *SIMBAClient) Snapshot(id int32, at time.Time) SIMBAView {
	s := c.books
	s.mu.Lock()
	defer s.mu.Unlock()
	v := SIMBAView{SecurityID: id, Session: s.sessionID, Packet: s.lastPacketLocked()}
	v.Phase = SIMBAPhaseUnknown
	b := s.books[id]
	if b == nil {
		v.Reason = "not_subscribed"
		return v
	}
	m := &b.meta
	v.Generation, v.SendingTime, v.TransactionTime, v.Watermark = m.generation, m.sent, m.tx, m.watermark
	if m.sent != 0 {
		v.Age = at.Sub(time.Unix(0, int64(m.sent)))
	}
	c.fillPhase(&v, m, at)
	rpt, known := b.engine.LastSeq()
	v.RptSeq, v.HasRptSeq = uint32(rpt), known
	switch {
	case c.stopped:
		v.Reason = "stopped"
	case s.feed.replayCtx != nil:
		v.Reason = "replaying"
	case len(s.feed.pending) != 0:
		v.Reason = "packet_gap"
	case s.tx.open:
		v.Reason = "incomplete_transaction"
	case b.state != BookLive:
		v.Reason = m.reason
		if v.Reason == "" {
			v.Reason = "awaiting_snapshot"
		}
	case v.Session == 0 || v.Session == simba.NullUint32:
		v.Reason = "unknown_session"
	case m.sent == 0 || m.sent > math.MaxInt64 || v.Age < 0:
		v.Reason = "invalid_time"
	case c.cfg.MaxAge > 0 && v.Age > c.cfg.MaxAge:
		v.Reason = "stale"
	default:
		bid, bidSize, hasBid := b.engine.BestBid()
		ask, askSize, hasAsk := b.engine.BestAsk()
		if hasBid && hasAsk && bid > ask {
			v.Reason = "crossed_book"
			return v
		}
		v.Valid = true
		v.Bid, v.BidSize, v.HasBid = bid, bidSize, hasBid
		v.Ask, v.AskSize, v.HasAsk = ask, askSize, hasAsk
	}
	return v
}

// Recover synchronously settles all currently pending offline gaps in order.
// It returns an error if the book session rejects an update in the replay window.
// A failed request declares loss and requires a covering snapshot. Additional
// ranges have independent per-pair limits and budget reservations.
func (c *SIMBAClient) Recover(ctx context.Context) error {
	s := c.books
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.mu.Lock()
		if s.feed.replayCtx != nil {
			s.mu.Unlock()
			return ErrReplayBusy
		}
		if len(s.feed.pending) == 0 {
			s.mu.Unlock()
			return nil
		}
		run := c.prepareReplayLocked(ctx)
		s.mu.Unlock()
		if err := run(); err != nil {
			return err
		}
	}
}

// Retain the requested UDP evidence even if the second leg fills the
// gap and wraps the ordinary copy ring while Replay is in flight.
type replayWindow struct {
	left, right uint32
	udp         map[uint32][]byte
	rejected    uint32
}

// The feed cursor advances even on rejection. A transaction started in
// the window can fail when a queued fragment beyond the window commits it.
func (s *BookSession) rejectReplayLocked(seq uint32) {
	var w = s.feed.replayWindow
	if w == nil || w.rejected != 0 || seq <= w.left {
		return
	}
	if seq <= w.right || s.tx.open && s.tx.first <= w.right {
		w.rejected = seq
	}
}

// prepareReplayLocked pins both original UDP neighbors before releasing the
// lock. Revalidate the generation and any newly arrived copies on return.
func (c *SIMBAClient) prepareReplayLocked(parent context.Context) func() error {
	s := c.books
	f := &s.feed
	left, right, session := f.expected-1, f.minPend, s.sessionID
	before, after := bytes.Clone(f.copies.get(left)), bytes.Clone(f.pending[right])
	ctx, cancel := context.WithTimeout(parent, s.cfg.Feed.ReplayTimeout)
	if f.timer != nil {
		f.timer.Stop()
		f.timer = nil
	}
	f.replayCtx, f.replayCancel = ctx, cancel
	var window *replayWindow
	if left != 0 && right > left && right-left <= MaxSIMBAGap+1 && before != nil && after != nil && session != 0 {
		window = &replayWindow{left: left, right: right, udp: map[uint32][]byte{left: before, right: after}}
	}
	f.replayWindow = window
	s.stats.Replays++
	return func() error {
		defer cancel()
		var pair [2][][]byte
		var err error
		if window == nil {
			err = ErrSIMBAPartial
		} else if err = checkReplayBounds(session, before, after); err == nil {
			pair, err = c.cfg.Replay.Range(ctx, left, right)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if f.replayCtx != ctx {
			return context.Canceled
		}
		f.replayCtx, f.replayCancel = nil, nil
		if err == nil {
			err = ctx.Err()
		}
		if err == nil {
			err = VerifySIMBAReplay(session, before, after, window.udp, pair)
		}
		if err != nil {
			f.replayWindow = nil
			s.stats.ReplayFailures++
			if f.expected < right {
				s.feedSkipGapLocked("paired replay failed")
			}
			if errors.Is(err, ErrSIMBAConflict) {
				// A conflicting UDP copy may itself be EmptyBook. No
				// packet from this window can serve as a new base.
				s.invalidateFeedLocked(max(right, s.lastPacketLocked()))
			}
			s.feedDrainLocked()
			for _, b := range s.books {
				if b.state == BookCollecting {
					switch {
					case errors.Is(err, ErrReplayBusy):
						b.meta.reason = "replay_busy"
					case errors.Is(err, ErrSIMBAPartial):
						b.meta.reason = "replay_partial"
					case errors.Is(err, ErrSIMBAConflict):
						b.meta.reason = "replay_conflict"
					default:
						b.meta.reason = "replay_failed"
					}
				}
			}
			return err
		}
		// Stop collecting UDP evidence, but track rejection through the
		// pending right boundary drained by feedAcceptLocked.
		window.udp = nil
		var replayed uint64
		for n := f.expected; n < right; n++ {
			if n < f.expected {
				continue
			}
			s.feedAcceptLocked(pair[0][n-left])
			replayed++
		}
		s.feedDrainLocked()
		f.replayWindow = nil
		if window.rejected != 0 {
			s.stats.ReplayFailures++
			return fmt.Errorf("forts: SIMBA update rejected at packet %d during replay", window.rejected)
		}
		s.stats.ReplayedPackets += replayed
		return nil
	}
}
