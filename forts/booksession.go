/*
FILE: forts/booksession.go

DESCRIPTION:
Multi-instrument order-book session over SIMBA SPECTRA: joins the
Incremental feed, joins the Snapshot feed while any subscribed instrument
still needs a snapshot, and keeps one orderbook.Engine per instrument in
sync with the exchange using the procedure of spec §1.4.3 / §4.2.5, as
confirmed on production captures (docs/pcap-findings-2026-09-02.md):

	Collecting  every OrderUpdate/OrderExecution for the instrument is
	            buffered (decoded, per instrument) while the snapshot
	            feed is listened to.
	──────────  a complete OrderBookSnapshot (StartOfSnapshot … EndOfSnapshot,
	            possibly hundreds of fragments) arrives: the engine is loaded
	            from it, buffered updates with MsgSeqNum >
	            LastMsgSeqNumProcessed are applied, the rest dropped.
	Live        complete transactions are applied under the session lock.
	──────────  an RptSeq gap or unknown order puts the instrument back into
	            Collecting: engine cleared, snapshot feed re-joined.

Feed-level events: SequenceReset invalidates the previous generation;
EmptyBook clears every book — after it the Incremental feed alone
defines the books (re-broadcast with PossDupFlag and RptSeq=0), so
Collecting instruments become Live-empty. Messages that carry a RptSeq
but must not touch the book (technical trades with a null price,
NonQuote/OTC records per
§4.2.9) still advance the sequence — production numbers them.

Concurrency: both listeners run their handlers on their own read
goroutines; the session serialises everything under one mutex. Callbacks
run under that mutex. Read TopN into your own buffer and hand it off
to a channel. Do not call back into BookSession.
*/
package forts

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/internal/simba"
	"github.com/tonymontanov/go-moex/orderbook"
)

// BookState — synchronisation state of one instrument's book.
type BookState uint8

const (
	// BookCollecting — awaiting replay or a complete snapshot.
	BookCollecting BookState = iota
	// BookLive — the book is valid through the last committed transaction.
	BookLive
)

func (s BookState) String() string {
	if s == BookLive {
		return "live"
	}
	return "collecting"
}

// BookSessionConfig — construction parameters.
type BookSessionConfig struct {
	// SIMBA — multicast groups/interface. IncrementalGroupA and
	// SnapshotGroupA are required.
	SIMBA moex.SIMBAConfig
	// LateJoinBufferMessages — per-instrument cap on buffered updates
	// while Collecting. Production snapshot lag reaches ~51k packets
	// (~15 s); the busiest instrument accumulates ~33k messages in that
	// window. Default 200000. On overflow the oldest are dropped and the
	// instrument waits for a snapshot whose LastMsgSeqNumProcessed is
	// inside the retained window.
	LateJoinBufferMessages int
	// Offline defers the transaction tail check to EndOfInput during
	// capture playback. Packet gap recovery still uses Feed.GapTimeout.
	Offline bool
	// OnBook — called once per instrument after a committed transaction,
	// snapshot merge or readiness change. Read levels only while Live.
	OnBook func(securityID int32, engine *orderbook.Engine)
	// OnState — called on Collecting<->Live transitions.
	OnState func(securityID int32, state BookState)
	// Feed — A/B merge, reordering and replay recovery knobs.
	Feed FeedConfig
	// Metrics — counter factory (nil = no metrics). Counter names are
	// moex_simba_*_total.
	Metrics moex.CounterFactory
	Logger  moex.Logger
}

// BookSessionStats — counters for monitoring (read with Stats()).
type BookSessionStats struct {
	IncPackets, IncGaps, IncMissing, IncDuplicates uint64
	SnapPackets, SnapCycles, SnapGaps              uint64
	ParseErrors                                    uint64
	Resyncs                                        uint64 // Invalidations requiring a fresh snapshot.
	Syncs                                          uint64 // Collecting -> Live transitions.
	UnknownOrders                                  uint64
	DuplicateUpdates                               uint64
	BufferOverflows                                uint64
	SnapshotsDeferred                              uint64 // completed snapshots not usable (L outside the buffered window).
	SnapshotsDiscarded                             uint64 // partial snapshots dropped (gap/cycle restart).
	SnapshotRepairs                                uint64 // Previously live books recovered after a feed loss.
	EmptyBooks, SequenceResets                     uint64
	Replays, ReplayFailures, ReplayedPackets       uint64
}

type transaction struct {
	open     bool
	first    uint32
	possDup  bool
	header   simba.IncrementalHeader
	version  uint16
	deltas   []bufferedDelta
	timer    *time.Timer
	deadline time.Time
}

type bufferedDelta struct {
	sec           int32
	first, msgSeq uint32 // Packet range of the complete transaction.
	rpt           uint32
	id            int64
	px            int64
	size          int64
	flags         uint64
	action        simba.MDUpdateAction
	side          simba.MDEntryType
	exec          bool
}

type snapshotAssembler struct {
	active               bool
	startTime            uint64
	first, last, session uint32
	version              uint16
	L, R                 uint32
	entries              []orderbook.SnapshotEntry
}

type instrumentBook struct {
	meta        simbaBookMeta
	id          int32
	engine      *orderbook.Engine
	state       BookState
	pending     []bufferedDelta
	through     uint32 // Snapshot must cover all discarded packets through this cursor.
	minRpt      uint32 // Lower bound for snapshots in the same generation.
	published   BookState
	repair      bool
	asm         snapshotAssembler
	changed     bool
	lossChecked bool // Полный снимок покрывает последний пропуск Incremental.

	// A fragment may precede confirmation of its session by a heartbeat or snapshot.
	fragmentSession, fragmentRpt uint32
}

// BookSession — see file doc.
type BookSession struct {
	client *SIMBAClient
	cfg    BookSessionConfig
	logger moex.Logger

	mu             sync.Mutex
	books          map[int32]*instrumentBook
	changed        []*instrumentBook // books touched by the packet being processed (hot path: no full scan).
	collecting     int               // number of instruments in BookCollecting.
	afterEmptyBook bool
	tx             transaction
	sessionID      uint32
	snapCopies     packetCopies
	// A declared loss can include the last update of a quiet instrument.
	// Keep the listener until every book has a covering snapshot.
	lossWindow       bool
	lossCycleStarted bool
	lossThrough      uint32
	postGapHeartbeat uint64

	snapHave  bool
	snapLast  uint32
	snapStart uint64 // SendingTime первого пакета текущего цикла A/B.

	stats   BookSessionStats
	feed    feedState
	metrics sessionMetrics

	// snapshot listener lifecycle (nil when not running).
	snapCancel context.CancelFunc
	snapDone   chan struct{}
	runCtx     context.Context
	running    atomic.Bool
}

// NewBookSession constructs a session; call Run to start receiving.
func NewBookSession(cfg BookSessionConfig) *BookSession {
	if cfg.LateJoinBufferMessages <= 0 {
		cfg.LateJoinBufferMessages = 200_000
	}
	var logger moex.Logger = cfg.Logger
	if logger == nil {
		logger = moex.NoopLogger()
	}
	if cfg.Feed.Replayer == nil && cfg.SIMBA.ReplayHost != "" {
		cfg.Feed.Replayer = &simba.ReplayClient{Addr: cfg.SIMBA.ReplayHost, Version: cfg.SIMBA.ReplaySchemaVersion}
	}
	var s *BookSession = &BookSession{cfg: cfg, logger: logger, books: make(map[int32]*instrumentBook), changed: make([]*instrumentBook, 0, 64)}
	s.feedInit()
	s.tx.deltas = make([]bufferedDelta, 0, 32)
	s.metrics = newSessionMetrics(cfg.Metrics)
	return s
}

// sessionMetrics — counters mirrored from BookSessionStats.
type sessionMetrics struct {
	packets, gaps, dups, replays, replayFailures, syncs, resyncs, unknownOrders, parseErrors moex.Counter
}

func newSessionMetrics(f moex.CounterFactory) sessionMetrics {
	if f == nil {
		return sessionMetrics{}
	}
	return sessionMetrics{
		packets:        f.Counter("moex_simba_inc_packets_total"),
		gaps:           f.Counter("moex_simba_inc_gaps_total"),
		dups:           f.Counter("moex_simba_inc_duplicates_total"),
		replays:        f.Counter("moex_simba_replays_total"),
		replayFailures: f.Counter("moex_simba_replay_failures_total"),
		syncs:          f.Counter("moex_simba_book_syncs_total"),
		resyncs:        f.Counter("moex_simba_book_resyncs_total"),
		unknownOrders:  f.Counter("moex_simba_unknown_orders_total"),
		parseErrors:    f.Counter("moex_simba_parse_errors_total"),
	}
}

func (s *BookSession) metricInc(c moex.Counter) {
	if c != nil {
		c.Inc()
	}
}

// Subscribe starts maintaining the book of securityID. Safe before or
// after Run. Returns the engine (valid for the session lifetime).
func (s *BookSession) Subscribe(securityID int32) *orderbook.Engine {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b *instrumentBook = s.books[securityID]
	if b != nil {
		return b.engine
	}
	b = &instrumentBook{id: securityID, engine: orderbook.NewEngine(), through: s.lastPacketLocked()}
	if s.afterEmptyBook {
		// The Incremental feed alone defines books after EmptyBook.
		b.state = BookLive
		if s.client != nil {
			b.meta.generation = 1
			b.meta.watermark = s.lossThrough
			b.meta.sent = s.client.emptyBookTime
		}
		b.published = s.readinessLocked(b)
	} else {
		b.state = BookCollecting
		s.collecting++
	}
	s.books[securityID] = b
	s.ensureSnapshotListenerLocked()
	return b.engine
}

// Unsubscribe stops maintaining securityID.
func (s *BookSession) Unsubscribe(securityID int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b *instrumentBook = s.books[securityID]
	if b == nil {
		return
	}
	if b.state == BookCollecting {
		s.collecting--
	}
	delete(s.books, securityID)
}

// State returns the sync state of an instrument (ok=false if unknown).
func (s *BookSession) State(securityID int32) (BookState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b *instrumentBook = s.books[securityID]
	if b == nil {
		return BookCollecting, false
	}
	return s.readinessLocked(b), true
}

// Stats returns a copy of the counters.
func (s *BookSession) Stats() BookSessionStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// EndOfInput synchronously finishes manual packet delivery. Call it after
// the last packet and before reading final results. It stops pending timers
// and replay, revokes incomplete books and waits for callbacks under the
// session lock. A complete book remains readable. For Run, cancel its context.
func (s *BookSession) EndOfInput() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running.Load() {
		return
	}
	var incomplete = len(s.feed.pending) != 0 || s.feed.replayCtx != nil
	var through = s.feed.expected
	for seq := range s.feed.pending {
		through = max(through, seq)
	}
	s.stopRecoveryLocked()
	s.discardPartialSnapshotsLocked()
	if incomplete {
		s.corruptLocked(through)
	} else if s.tx.open {
		s.corruptTransactionLocked(through)
	}
}

// Run joins the Incremental feed (legs A and B when both are configured)
// and serves until ctx is done. The Snapshot feed is joined on demand
// (while any instrument is Collecting).
func (s *BookSession) Run(ctx context.Context) error {
	if s.cfg.SIMBA.IncrementalGroupA == "" || s.cfg.SIMBA.SnapshotGroupA == "" {
		return moex.NewError(moex.TransportSIMBA, moex.ErrorKindInvalidRequest, "", "forts: Config.SIMBA.IncrementalGroupA and SnapshotGroupA are required for BookSession", nil)
	}
	var legs []*simba.Listener
	var closeLegs = func() {
		for _, l := range legs {
			_ = l.Close()
		}
	}
	var listen = func(group, source string) error {
		var l *simba.Listener
		var err error
		l, err = simba.Listen(simba.ListenerConfig{GroupAddr: group, SourceIP: source, Interface: s.cfg.SIMBA.NetworkInterface, Logger: s.logger})
		if err != nil {
			return moex.NewError(moex.TransportSIMBA, moex.ErrorKindNetwork, "", "forts: Incremental multicast group "+group, err)
		}
		legs = append(legs, l)
		return nil
	}
	if err := listen(s.cfg.SIMBA.IncrementalGroupA, s.cfg.SIMBA.SourceIPA); err != nil {
		return err
	}
	if s.cfg.SIMBA.IncrementalGroupB != "" {
		if err := listen(s.cfg.SIMBA.IncrementalGroupB, s.cfg.SIMBA.SourceIPB); err != nil {
			closeLegs()
			return err
		}
	}
	defer closeLegs()

	var runCtx context.Context
	var cancel context.CancelFunc
	runCtx, cancel = context.WithCancel(ctx)
	defer cancel()

	s.mu.Lock()
	s.runCtx = runCtx
	s.running.Store(true)
	s.ensureSnapshotListenerLocked()
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.running.Store(false)
		s.stopSnapshotListenerLocked()
		s.feedResetLocked()
		s.resetGenerationLocked()
		s.mu.Unlock()
	}()

	var errCh chan error = make(chan error, len(legs))
	for _, l := range legs {
		go func(l *simba.Listener) { errCh <- l.Run(runCtx, s.HandleIncrementalPacket) }(l)
	}
	var err error = <-errCh // first leg to stop ends the session (both stop on ctx).
	cancel()
	for i := 1; i < len(legs); i++ {
		<-errCh
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		return nil
	}
	return err
}

// ensureSnapshotListenerLocked starts the snapshot listener if the
// session is running, any instrument is Collecting and it is not up yet.
func (s *BookSession) ensureSnapshotListenerLocked() {
	if !s.running.Load() || (s.collecting == 0 && !s.lossWindow) || s.snapCancel != nil {
		return
	}
	var ctx context.Context
	var cancel context.CancelFunc
	ctx, cancel = context.WithCancel(s.runCtx)
	var legs []*simba.Listener
	var groups [][2]string = [][2]string{{s.cfg.SIMBA.SnapshotGroupA, s.cfg.SIMBA.SourceIPA}}
	if s.cfg.SIMBA.SnapshotGroupB != "" {
		groups = append(groups, [2]string{s.cfg.SIMBA.SnapshotGroupB, s.cfg.SIMBA.SourceIPB})
	}
	for _, g := range groups {
		var l *simba.Listener
		var err error
		l, err = simba.Listen(simba.ListenerConfig{GroupAddr: g[0], SourceIP: g[1], Interface: s.cfg.SIMBA.NetworkInterface, Logger: s.logger})
		if err != nil {
			s.logger.Warn("forts: Snapshot multicast group failed", moex.Err(err))
			continue
		}
		legs = append(legs, l)
	}
	if len(legs) == 0 {
		cancel()
		return
	}
	s.snapCancel = cancel
	s.snapDone = make(chan struct{})
	var done chan struct{} = s.snapDone
	var wg sync.WaitGroup
	for _, l := range legs {
		wg.Add(1)
		go func(l *simba.Listener) {
			defer wg.Done()
			defer l.Close()
			var runErr error = l.Run(ctx, func(buf []byte) {
				s.mu.Lock()
				defer s.mu.Unlock()
				if ctx.Err() == nil {
					s.handleSnapshotLocked(buf)
				}
			})
			if runErr != nil && !errors.Is(runErr, context.Canceled) {
				s.logger.Warn("forts: Snapshot listener stopped", moex.Err(runErr))
			}
		}(l)
	}
	go func() {
		wg.Wait()
		close(done)
	}()
}

func (s *BookSession) stopSnapshotListenerLocked() {
	if s.snapCancel == nil {
		return
	}
	s.snapCancel()
	s.snapCancel = nil
	s.snapDone = nil
	s.snapHave = false
}

// processIncrementalLocked stages decoded values, never borrowed packet data.
// No engine or callback sees a prefix if a later SBE block is malformed.
func (s *BookSession) processIncrementalLocked(p *simba.Packet, m simba.Message) {
	var h = p.Header()
	var seq = h.MsgSeqNum
	var inc, _ = p.Incremental()
	var tx = &s.tx
	s.stats.IncPackets++
	s.metricInc(s.metrics.packets)
	if m.Kind == simba.KindHeartbeat || m.Kind == simba.KindEmptyBook {
		var _, more, err = p.Next()
		if more || err != nil || !h.IsLastFragment() {
			s.corruptIncrementalLocked(seq)
			return
		}
		if m.Kind == simba.KindEmptyBook {
			if _, valid := m.EmptyBook(); !valid {
				s.corruptIncrementalLocked(seq)
				return
			}
			// A conflict can already be known farther ahead in the
			// reorder queue. An earlier clear cannot cover that loss.
			if seq >= s.lossThrough {
				s.onEmptyBook(h.SendingTime)
			}
		} else if inc.ExchangeTradingSessionID != 0 && inc.ExchangeTradingSessionID != simba.NullUint32 {
			s.bindSessionLocked(inc.ExchangeTradingSessionID, seq)
		}
		return
	}
	if tx.open && (tx.header != inc || tx.version != p.Version() || tx.possDup != h.IsPossDup()) {
		s.corruptTransactionLocked(seq)
		return
	}
	if inc.ExchangeTradingSessionID == simba.NullUint32 || inc.ExchangeTradingSessionID == 0 {
		s.corruptIncrementalLocked(seq)
		return
	}
	if !tx.open {
		// Even a malformed first packet can stage deltas before it fails.
		tx.header = inc
		tx.first, tx.possDup = seq, h.IsPossDup()
	}
	s.afterEmptyBook = false
	var end bool
	for {
		if m.Header.SchemaID != simba.SchemaID || m.Header.Version != p.Version() {
			s.corruptIncrementalLocked(seq)
			return
		}
		var d bufferedDelta
		var ok bool
		switch m.Kind {
		case simba.KindOrderUpdate:
			var u simba.OrderUpdate
			u, ok = m.OrderUpdate()
			d = bufferedDelta{sec: u.SecurityID, rpt: u.RptSeq, id: u.MDEntryID, px: u.MDEntryPx, size: u.MDEntrySize, flags: u.MDFlags, action: u.MDUpdateAction, side: u.MDEntryType}
		case simba.KindOrderExecution:
			var e simba.OrderExecution
			e, ok = m.OrderExecution()
			d = bufferedDelta{sec: e.SecurityID, rpt: e.RptSeq, id: e.MDEntryID, px: e.MDEntryPx, size: e.MDEntrySize, flags: e.MDFlags, action: e.MDUpdateAction, side: e.MDEntryType, exec: true}
		case simba.KindBestPrices:
			_, ok = m.BestPrices()
		}
		if !ok {
			s.corruptIncrementalLocked(seq)
			return
		}
		if m.Kind != simba.KindBestPrices {
			end = d.flags&mdFlagEndOfTransaction != 0
			if !d.valid(h) || len(tx.deltas) >= maxTransactionMessages {
				s.corruptIncrementalLocked(seq)
				return
			}
			if s.books[d.sec] != nil {
				tx.deltas = append(tx.deltas, d)
			}
		}
		var err error
		m, ok, err = p.Next()
		if err != nil {
			s.corruptIncrementalLocked(seq)
			return
		}
		if !ok {
			break
		}
	}
	if !h.IsLastFragment() {
		tx.open, tx.version = true, p.Version()
		if !s.cfg.Offline || s.running.Load() {
			s.armTailTimerLocked()
		}
		return
	}
	if len(tx.deltas) != 0 && !end {
		s.corruptTransactionLocked(seq)
		return
	}
	// A generation change drops staged state. Retain the validated
	// transaction as evidence for the new generation's RptSeq floors.
	var deltas = tx.deltas
	s.bindSessionLocked(inc.ExchangeTradingSessionID, seq)
	s.commitTransactionLocked(seq, deltas, h.SendingTime, inc.TransactTime)
}

func (s *BookSession) bindSessionLocked(sessionID, seq uint32) {
	if s.sessionID != 0 && s.sessionID != sessionID {
		s.invalidateFeedLocked(seq)
		s.clearRptFloorsLocked()
	}
	s.sessionID = sessionID
	s.postGapHeartbeat = 0
}

func (s *BookSession) commitTransactionLocked(seq uint32, deltas []bufferedDelta, sent, txTime uint64) {
	var tx = &s.tx
	for i := range deltas {
		var d = &deltas[i]
		var b = s.books[d.sec]
		if b == nil {
			continue
		}
		if seq <= b.through {
			// A snapshot must cover the entire packet, including valid
			// updates after the one that invalidated this instrument.
			b.minRpt = max(b.minRpt, d.rpt)
			continue
		}
		if b.state == BookLive {
			var err = s.applyLocked(b, d)
			if err == nil {
				if !d.filtered() {
					if s.client != nil {
						b.meta.sent, b.meta.tx = sent, txTime
					}
					s.markChanged(b)
				}
				continue
			}
			s.rejectReplayLocked(seq)
			if !errors.Is(err, orderbook.ErrSequenceGap) || b.changed {
				s.invalidateBookLocked(b, seq)
				b.meta.reason = "invalid_update"
				b.minRpt = max(b.minRpt, d.rpt)
				continue
			}
			// A newer snapshot can bridge the missing RptSeq before d.
			s.invalidateBookLocked(b, tx.first-1)
			b.meta.reason = "rpt_gap"
		}
		d.first, d.msgSeq = tx.first, seq
		if s.client != nil && !d.filtered() {
			b.meta.pendingSeq, b.meta.pendingSent, b.meta.pendingTx = seq, sent, txTime
		}
		s.bufferLocked(b, *d)
	}
	s.discardTransactionLocked()
	s.notifyChangedLocked()
}

func (d *bufferedDelta) filtered() bool {
	return d.flags&mdFlagNonQuote != 0 || (d.exec && d.px == simba.NullDecimalMantissa)
}

func (d *bufferedDelta) valid(h simba.PacketHeader) bool {
	if d.action > simba.MDUpdateActionDelete || d.rpt == 0 && !h.IsPossDup() {
		return false
	}
	if d.filtered() {
		return true
	}
	return d.id != simba.NullInt64 && (d.side == simba.MDEntryTypeBid || d.side == simba.MDEntryTypeOffer) &&
		(d.action == simba.MDUpdateActionDelete || d.px != simba.NullDecimalMantissa && d.size > 0)
}

// An incomplete transaction can lose its final packet without a subsequent
// packet exposing a sequence gap. Reuse the timer across transactions.
func (s *BookSession) armTailTimerLocked() {
	var tx = &s.tx
	tx.deadline = time.Now().Add(s.cfg.Feed.GapTimeout)
	if tx.timer != nil {
		tx.timer.Reset(s.cfg.Feed.GapTimeout)
		return
	}
	tx.timer = time.AfterFunc(s.cfg.Feed.GapTimeout, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if !tx.open || time.Now().Before(tx.deadline) {
			return
		}
		if len(s.feed.pending) != 0 || s.feed.replayCtx != nil {
			s.armTailTimerLocked()
			return
		}
		s.corruptTransactionLocked(s.feed.expected)
	})
}

func (s *BookSession) discardTransactionLocked() {
	if s.tx.open && s.tx.timer != nil {
		s.tx.timer.Stop()
	}
	s.tx.open = false
	s.tx.deltas = s.tx.deltas[:0]
}

func (s *BookSession) bufferLocked(b *instrumentBook, d bufferedDelta) {
	if len(b.pending) >= s.cfg.LateJoinBufferMessages {
		var drop = max(1, len(b.pending)/4)
		b.retainFloors(b.pending[:drop])
		b.pending = b.pending[:copy(b.pending, b.pending[drop:])]
		s.stats.BufferOverflows++
	}
	b.pending = append(b.pending, d)
}

// applyLocked touches the engine only. The caller commits readiness and
// notifications after the entire transaction or buffered suffix succeeds.
func (s *BookSession) applyLocked(b *instrumentBook, d *bufferedDelta) error {
	var err error
	var seq = uint64(d.rpt)
	// In SIMBA, a zero snapshot cursor precedes RptSeq 1. The generic
	// engine also supports feeds with an arbitrary first number.
	if _, known := b.engine.LastSeq(); !known && seq > 1 {
		return orderbook.ErrSequenceGap
	} else if known && seq == 0 {
		return orderbook.ErrDuplicate
	}
	if d.filtered() {
		err = b.engine.AdvanceSeq(seq)
	} else {
		var action = orderbook.ActionUpsert
		switch d.action {
		case simba.MDUpdateActionDelete:
			action = orderbook.ActionDelete
		case simba.MDUpdateActionChange:
			action = orderbook.ActionChange
		}
		err = b.engine.ApplyDelta(d.id, sideFromMDEntryType(d.side), d.px, d.size, action, seq)
	}
	switch err {
	case orderbook.ErrDuplicate:
		s.stats.DuplicateUpdates++
	case orderbook.ErrUnknownOrder:
		s.stats.UnknownOrders++
		s.metricInc(s.metrics.unknownOrders)
	}
	return err
}

// Discarding buffered deltas must not discard evidence of their cursors.
func (b *instrumentBook) retainFloors(deltas []bufferedDelta) {
	for _, d := range deltas {
		b.through = max(b.through, d.msgSeq)
		b.minRpt = max(b.minRpt, d.rpt)
	}
}

func (s *BookSession) clearRptFloorsLocked() {
	for _, b := range s.books {
		b.minRpt = 0
	}
}

func (s *BookSession) invalidateBookLocked(b *instrumentBook, through uint32) {
	b.through = through
	b.meta.reason = "feed_loss"
	b.retainFloors(b.pending)
	if last, ok := b.engine.LastSeq(); ok {
		b.minRpt = max(b.minRpt, uint32(last))
	}
	b.pending = b.pending[:0]
	b.meta.pendingSeq = 0
	b.asm = snapshotAssembler{}
	b.lossChecked = false
	if b.state == BookLive {
		s.stats.Resyncs++
		s.metricInc(s.metrics.resyncs)
		b.engine.Clear()
		b.state = BookCollecting
		s.collecting++
		s.markChanged(b)
		s.ensureSnapshotListenerLocked()
	}
}

func (s *BookSession) corruptTransactionLocked(through uint32) {
	s.corruptIncrementalLocked(through)
	if s.client != nil {
		for _, b := range s.books {
			b.meta.reason = "incomplete_transaction"
		}
	}
}

func (s *BookSession) corruptIncrementalLocked(seq uint32) {
	s.rejectReplayLocked(seq)
	s.corruptLocked(seq)
}

func (s *BookSession) corruptLocked(through uint32) {
	s.stats.ParseErrors++
	s.metricInc(s.metrics.parseErrors)
	s.invalidateFeedLocked(through)
}

func (s *BookSession) invalidateFeedLocked(through uint32) {
	// A lost tail prevents commit, but a recovery snapshot must still
	// cover the RptSeq observed in each instrument's staged updates.
	for i := range s.tx.deltas {
		var d = &s.tx.deltas[i]
		var b = s.books[d.sec]
		if b == nil {
			continue
		}
		var id = s.tx.header.ExchangeTradingSessionID
		if id == s.sessionID {
			b.minRpt = max(b.minRpt, d.rpt)
			continue
		}
		// A heartbeat may have confirmed the previous fragment's session
		// without a covering snapshot for this instrument yet.
		if b.fragmentSession != id {
			if b.fragmentSession == s.sessionID {
				b.minRpt = max(b.minRpt, b.fragmentRpt)
			}
			b.fragmentSession, b.fragmentRpt = id, 0
		}
		b.fragmentRpt = max(b.fragmentRpt, d.rpt)
	}
	s.discardTransactionLocked()
	s.afterEmptyBook = false
	s.postGapHeartbeat = 0
	s.lossWindow, s.lossCycleStarted = true, false
	s.lossThrough = max(s.lossThrough, through)
	for _, b := range s.books {
		b.repair = b.repair || b.state == BookLive
		s.invalidateBookLocked(b, max(b.through, s.lossThrough))
	}
	s.ensureSnapshotListenerLocked()
	s.notifyChangedLocked()
}

func (s *BookSession) toLiveLocked(b *instrumentBook) {
	b.fragmentSession, b.fragmentRpt = 0, 0
	b.meta.generation++
	b.meta.reason = ""
	if b.state == BookCollecting {
		b.state = BookLive
		s.collecting--
	}
	b.pending = b.pending[:0]
	b.meta.pendingSeq = 0
	b.asm = snapshotAssembler{}
	b.repair = false
	s.markChanged(b)
	if s.collecting == 0 && !s.lossWindow {
		s.stopSnapshotListenerLocked()
	}
}

func (s *BookSession) onSequenceReset() {
	s.stats.SequenceResets++
	s.resetGenerationLocked()
}

func (s *BookSession) resetGenerationLocked() {
	s.clearLossWindowLocked()
	s.afterEmptyBook = false
	for _, b := range s.books {
		s.invalidateBookLocked(b, s.feed.expected)
		b.through, b.minRpt = s.feed.expected, 0
		b.fragmentSession, b.fragmentRpt = 0, 0
		b.repair = false
	}
	s.notifyChangedLocked()
}

func (s *BookSession) clearLossWindowLocked() {
	s.discardTransactionLocked()
	s.sessionID = 0
	s.postGapHeartbeat = 0
	s.lossThrough = s.lastPacketLocked()
	s.lossWindow, s.lossCycleStarted, s.snapHave = false, false, false
	s.snapCopies.reset()
	s.snapStart = 0
	s.discardPartialSnapshotsLocked()
	if s.collecting == 0 {
		s.stopSnapshotListenerLocked()
	}
}

func (s *BookSession) onEmptyBook(sent uint64) {
	s.clearLossWindowLocked()
	s.stats.EmptyBooks++
	s.afterEmptyBook = true
	if s.client != nil {
		s.client.emptyBookTime = sent
	}
	for _, b := range s.books {
		b.engine.Clear()
		b.through, b.minRpt = s.lastPacketLocked(), 0
		b.meta.sent, b.meta.tx, b.meta.watermark = sent, 0, b.through
		s.toLiveLocked(b)
	}
	s.notifyChangedLocked()
}

func (s *BookSession) readinessLocked(b *instrumentBook) BookState {
	if s.feed.replayCtx != nil {
		return BookCollecting
	}
	return b.state
}

// Suspend publication during Replay without losing the last confirmed base.
func (s *BookSession) publishReadinessLocked() {
	for _, b := range s.books {
		if b.state == BookLive {
			s.markChanged(b)
		}
	}
	s.notifyChangedLocked()
}

func (s *BookSession) markChanged(b *instrumentBook) {
	if !b.changed {
		b.changed = true
		s.changed = append(s.changed, b)
	}
}

func (s *BookSession) notifyChangedLocked() {
	for i, b := range s.changed {
		b.changed = false
		s.changed[i] = nil
		var state = s.readinessLocked(b)
		if b.published != state {
			b.published = state
			if s.cfg.OnState != nil {
				s.cfg.OnState(b.id, state)
			}
		}
		if s.cfg.OnBook != nil && s.feed.replayCtx == nil {
			s.cfg.OnBook(b.id, b.engine)
		}
	}
	s.changed = s.changed[:0]
}

// HandleSnapshotPacket processes one Snapshot-feed datagram. Exposed for
// replay/testing; the on-demand snapshot listener feeds it.
func (s *BookSession) HandleSnapshotPacket(buf []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handleSnapshotLocked(buf)
}

func (s *BookSession) handleSnapshotLocked(buf []byte) {
	var p, err = simba.ParsePacket(buf, 0)
	var h = p.Header()
	var seq = h.MsgSeqNum
	if err != nil || h.IsIncremental() || seq == 0 {
		s.corruptLocked(s.lastPacketLocked())
		return
	}
	s.stats.SnapPackets++
	if h.SendingTime < s.feed.lastReset || s.snapHave && h.SendingTime < s.snapStart {
		return
	}
	var m, ok, firstErr = p.Next()
	var _, more, tailErr = p.Next()
	var reset, marker = m.SequenceReset()
	var v, snapshot = m.Snapshot()
	if !ok || firstErr != nil || more || tailErr != nil || !(snapshot || marker && reset == 1 || m.Kind == simba.KindHeartbeat) {
		s.corruptLocked(s.lastPacketLocked())
		return
	}
	// A reset can have the last number of the old cycle. Filtered
	// captures can also have continuous numbering across this marker.
	var restart = seq == 1 || marker
	if s.snapHave && seq <= s.snapLast {
		var prev = s.snapCopies.get(seq)
		if !restart || h.SendingTime == s.snapStart && (h.SendingTime != 0 || s.snapLast == seq) {
			// A gap already discarded the incomplete assembly. A late
			// packet we never accepted is not a conflicting copy.
			if prev == nil {
				// For a long snapshot, the original may instead have
				// aged out. Drop only the assembly that used this number.
				for _, b := range s.books {
					if b.asm.active && b.asm.first <= seq && seq <= b.asm.last {
						b.asm = snapshotAssembler{}
						s.stats.SnapshotsDiscarded++
					}
				}
			} else if !bytes.Equal(prev, buf) {
				s.corruptLocked(s.lastPacketLocked())
			}
			return
		}
	}
	if s.snapHave && seq != 1 && seq != s.snapLast+1 {
		s.stats.SnapGaps++
		s.lossCycleStarted = false
		s.discardPartialSnapshotsLocked()
	}
	if restart {
		s.snapCopies.reset()
		s.snapStart = h.SendingTime
		s.stats.SnapCycles++
		s.discardPartialSnapshotsLocked()
		if s.lossWindow {
			// Потерю хвоста цикла не видно по нумерации следующего.
			// Проверяем покрытие последнего пропуска по каждой книге.
			complete := s.lossCycleStarted && h.SendingTime != 0
			for _, book := range s.books {
				if !book.lossChecked {
					complete = false
					break
				}
			}
			s.lossCycleStarted = h.SendingTime != 0
			if complete {
				s.lossWindow = false
				if s.collecting == 0 {
					s.stopSnapshotListenerLocked()
				}
			}
		}
	}
	s.snapHave, s.snapLast = true, seq

	s.snapCopies.remember(seq, buf)
	if !snapshot {
		return
	}
	var b = s.books[v.SecurityID]
	var confirmingSession = s.client != nil && s.afterEmptyBook && s.sessionID == 0
	if b == nil || b.state != BookCollecting && !confirmingSession {
		return
	}
	var a = &b.asm
	if h.IsStartOfSnapshot() {
		*a = snapshotAssembler{
			active: true, startTime: h.SendingTime, session: v.ExchangeTradingSessionID, version: p.Version(), first: seq, last: seq - 1,
			L: v.LastMsgSeqNumProcessed, R: v.RptSeq, entries: a.entries[:0],
		}
	}
	if !a.active {
		return
	}
	if a.last+1 != seq || a.version != p.Version() || a.session != v.ExchangeTradingSessionID || a.L != v.LastMsgSeqNumProcessed || a.R != v.RptSeq ||
		a.session == 0 || a.session == simba.NullUint32 {
		*a = snapshotAssembler{}
		s.stats.SnapshotsDiscarded++
		return
	}
	a.last = seq
	for i := 0; i < v.Len(); i++ {
		var e = v.Entry(i)
		var empty = e.MDEntryType == simba.MDEntryTypeEmptyBook && e.MDEntryID == simba.NullInt64 && v.Len() == 1 && h.IsStartOfSnapshot() && h.IsEndOfSnapshot()
		if empty || e.MDFlags&mdFlagNonQuote != 0 {
			continue
		}
		if e.MDEntryID == simba.NullInt64 || e.MDEntryPx == simba.NullDecimalMantissa || e.MDEntrySize <= 0 ||
			e.MDEntryType != simba.MDEntryTypeBid && e.MDEntryType != simba.MDEntryTypeOffer {
			*a = snapshotAssembler{}
			s.stats.SnapshotsDiscarded++
			return
		}
		a.entries = append(a.entries, orderbook.SnapshotEntry{OrderID: e.MDEntryID, Side: sideFromMDEntryType(e.MDEntryType), PriceMantissa: e.MDEntryPx, Size: e.MDEntrySize})
	}
	if h.IsEndOfSnapshot() {
		s.completeSnapshotLocked(b)
		s.notifyChangedLocked()
	}
}

func (s *BookSession) discardPartialSnapshotsLocked() {
	for _, b := range s.books {
		if b.asm.active {
			b.asm = snapshotAssembler{}
			s.stats.SnapshotsDiscarded++
		}
	}
}

// completeSnapshotLocked performs the §4.2.5 merge for one instrument.
func (s *BookSession) completeSnapshotLocked(b *instrumentBook) {
	var a snapshotAssembler = b.asm
	b.asm = snapshotAssembler{}
	if s.lossWindow && !s.feed.have && s.lossThrough == 0 ||
		a.L == simba.NullUint32 || a.L < max(s.lossThrough, b.through) || s.feed.have && a.L > s.lastPacketLocked() ||
		s.tx.open || len(s.feed.pending) != 0 || s.feed.replayCtx != nil {
		s.stats.SnapshotsDeferred++
		return
	}
	if b.state == BookLive {
		// EmptyBook names the clearing event. A covering empty snapshot
		// can confirm the session that follows it. Keep the clear as the
		// base: its rebroadcast may still start at RptSeq zero.
		if a.startTime >= s.client.emptyBookTime && len(a.entries) == 0 {
			s.bindSessionLocked(a.session, a.L)
		}
		return
	}
	// Only a covering, complete snapshot taken after a sessionless
	// post-loss heartbeat can replace the missing clearing boundary.
	// An explicit incremental session or an accepted snapshot closes it.
	var change = s.sessionID != 0 && a.session != s.sessionID
	if change {
		if s.postGapHeartbeat == 0 || a.startTime < s.postGapHeartbeat || a.L <= s.lossThrough || len(b.pending) != 0 {
			s.stats.SnapshotsDiscarded++
			return
		}
	}
	if (!change && a.R < b.minRpt) || (a.session == b.fragmentSession && a.R < b.fragmentRpt) {
		s.stats.SnapshotsDeferred++
		return
	}
	// A repeated order ID cannot be two resting orders. LoadSnapshot
	// normalises duplicates, so verify cardinality before publishing.
	b.engine.LoadSnapshot(a.entries, uint64(a.R))
	if b.engine.OrderCount() != len(a.entries) {
		b.engine.Clear()
		s.stats.SnapshotsDiscarded++
		return
	}
	for i := range b.pending {
		var d = &b.pending[i]
		if d.first <= a.L && a.L < d.msgSeq {
			// Never split a transaction at a snapshot watermark.
			b.engine.Clear()
			s.stats.SnapshotsDiscarded++
			return
		}
		if d.msgSeq <= a.L {
			if d.rpt > a.R {
				b.engine.Clear()
				s.stats.SnapshotsDiscarded++
				return
			}
			continue
		}
		if err := s.applyLocked(b, d); err != nil {
			// Keep the entire suffix for a later snapshot, including
			// updates after the one that revealed the problem.
			b.engine.Clear()
			s.stats.SnapshotsDeferred++
			return
		}
	}
	if !s.feed.have {
		s.feed.have, s.feed.expected = true, a.L+1
		s.lossThrough = a.L
	}
	if change {
		s.clearRptFloorsLocked()
		s.discardPartialSnapshotsLocked()
	}
	s.sessionID = a.session
	s.postGapHeartbeat = 0
	b.through = a.L
	b.meta.sent, b.meta.tx, b.meta.watermark = a.startTime, 0, a.L
	if b.meta.pendingSeq > a.L {
		b.meta.sent, b.meta.tx = max(a.startTime, b.meta.pendingSent), b.meta.pendingTx
	}
	b.lossChecked = true
	if b.repair {
		s.stats.SnapshotRepairs++
	}
	s.stats.Syncs++
	s.metricInc(s.metrics.syncs)
	s.toLiveLocked(b)
}

// Bound storage even if a damaged sender never terminates a transaction.
// Leave room for a multi-packet EmptyBook rebroadcast.
const maxTransactionMessages = 200_000

// SIMBA MDFlags bits used here (MDFlagsSet in simba_spectra-9.0.xml).
const (
	mdFlagNonQuote         uint64 = 1 << 2
	mdFlagEndOfTransaction uint64 = 1 << 12
)

// String renders stats for logs.
func (st BookSessionStats) String() string {
	return fmt.Sprintf("inc{packets=%d gaps=%d missing=%d dups=%d} snap{packets=%d cycles=%d gaps=%d} replay{requests=%d failures=%d packets=%d} parse_errors=%d syncs=%d resyncs=%d repairs=%d unknown_orders=%d dup_updates=%d overflows=%d deferred=%d discarded=%d empty_books=%d seq_resets=%d",
		st.IncPackets, st.IncGaps, st.IncMissing, st.IncDuplicates, st.SnapPackets, st.SnapCycles, st.SnapGaps, st.Replays, st.ReplayFailures, st.ReplayedPackets, st.ParseErrors, st.Syncs, st.Resyncs, st.SnapshotRepairs, st.UnknownOrders, st.DuplicateUpdates, st.BufferOverflows, st.SnapshotsDeferred, st.SnapshotsDiscarded, st.EmptyBooks, st.SequenceResets)
}
