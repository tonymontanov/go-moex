package forts

import (
	"bytes"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/tonymontanov/go-moex/internal/simba"
)

// SIMBAPhase describes the applicable reported trading state.
type SIMBAPhase string

// Reported phases. A scheduled auction alone is not an open auction.
const (
	SIMBAPhaseUnknown       SIMBAPhase = "unknown"
	SIMBAPhaseTrading       SIMBAPhase = "trading"
	SIMBAPhaseAuction       SIMBAPhase = "auction"
	SIMBAPhasePreOpen       SIMBAPhase = "pre_open"
	SIMBAPhaseClosed        SIMBAPhase = "closed"
	SIMBAPhaseHalted        SIMBAPhase = "halted"
	SIMBAPhaseGroupHalted   SIMBAPhase = "group_halted"
	SIMBAPhaseSessionHalted SIMBAPhase = "session_halted"
)

// SIMBAGroupStatus is a resolved template 22 event. SecurityIDs must
// identify the instruments covered by this group in Session.
type SIMBAGroupStatus struct {
	Session     uint32
	SecurityIDs []int32
	Halted      bool
}

type phaseEvent struct {
	session uint32
	sent    uint64
	phase   SIMBAPhase
}

func instrumentPhase(status simba.SecurityTradingStatus) SIMBAPhase {
	switch status {
	case simba.TradingStatusReadyToTrade, simba.TradingStatusInstrumentReadyPromo:
		return SIMBAPhaseTrading
	case simba.TradingStatusDiscreteAuctionOpen:
		return SIMBAPhaseAuction
	case simba.TradingStatusPreOpen:
		return SIMBAPhasePreOpen
	case simba.TradingStatusTradingHalt, simba.TradingStatusInstrumentHalt, simba.TradingStatusInstrumentHaltPromo:
		return SIMBAPhaseHalted
	case simba.TradingStatusNotAvailableForTrade, simba.TradingStatusNotTradedOnThisMkt, simba.TradingStatusDiscreteAuctionClose:
		return SIMBAPhaseClosed
	}
	return SIMBAPhaseUnknown
}

// FUT-INFO may announce the next session before ORDERS-LOG switches.
// Each session has its own clock, including for group and instrument events.
type phaseHistory map[uint32]phaseEvent

func (c *SIMBAClient) recordPhase(dst *phaseHistory, event phaseEvent, book *instrumentBook) {
	if event.session == 0 || event.session == simba.NullUint32 {
		return
	}
	prev := (*dst)[event.session]
	if event.sent <= c.phaseFloor || event.sent < prev.sent {
		if book != nil {
			book.meta.late++
		} else {
			for _, b := range c.books.books {
				b.meta.late++
			}
		}
		return
	}
	if event.sent == prev.sent && prev != event {
		event.phase = SIMBAPhaseUnknown
	}
	if *dst == nil {
		*dst = make(phaseHistory)
	}
	(*dst)[event.session] = event
}

// FUT-INFO Incremental has its own A/B sequence space. A gap suspends
// phase publication only. Hold out-of-order datagrams up to the copy window.
type phaseFeed struct {
	mu                   sync.Mutex
	first, next          uint32
	reset                uint64
	marker               []byte
	definitionGeneration uint64
	recoveryGeneration   uint64
	copies               packetCopies
	pending              map[uint32]SIMBAPacket
}

func (c *SIMBAClient) handleInfo(packet SIMBAPacket) (err error) {
	f := &c.info
	f.mu.Lock()
	defer f.mu.Unlock()
	defer func() {
		if err != nil {
			c.books.mu.Lock()
			c.phaseProblem = "invalid_phase"
			c.books.mu.Unlock()
		}
	}()
	if err = c.directory.HandlePacket(packet); err != nil {
		return err
	}
	p, err := simba.ParsePacket(packet.Data, 0)
	if err != nil {
		return err
	}
	h := p.Header()
	if h.SendingTime == 0 || h.SendingTime > math.MaxInt64 || !h.IsLastFragment() || h.IsIncremental() != (packet.Channel == SIMBAInstrumentsIncremental) {
		return errors.New("forts: invalid SIMBA phase header")
	}
	if !h.IsIncremental() {
		if !c.acceptInfoReplay(packet.Line) {
			return nil
		}
		return c.handlePhase(packet, p)
	}
	seq := h.MsgSeqNum
	if seq == 0 || seq == simba.NullUint32 {
		return errors.New("forts: invalid phase cursor")
	}
	if h.SendingTime < f.reset {
		return nil
	}
	probe := p
	first, ok, err := probe.Next()
	if err != nil || !ok {
		return errors.New("forts: missing phase message")
	}
	if first.Kind == simba.KindSequenceReset {
		next, valid := first.SequenceReset()
		if _, more, e := probe.Next(); e != nil || more || !valid || next == 0 || next == simba.NullUint32 {
			return errors.New("forts: invalid phase reset")
		}
		if h.SendingTime == f.reset {
			if !bytes.Equal(packet.Data, f.marker) {
				return ErrSIMBAConflict
			}
			return nil
		}
		f.first, f.next, f.reset = next, next, h.SendingTime
		f.marker = append(f.marker[:0], packet.Data...)
		clear(f.pending)
		f.copies.reset()
		c.books.mu.Lock()
		c.phaseFloor = max(c.phaseFloor, f.reset)
		c.phaseProblem = ""
		c.books.mu.Unlock()
		return nil
	}
	if f.next == 0 {
		f.first, f.next = seq, seq
	}
	if seq < f.first {
		// A slower leg may still be delivering packets from before join.
		return nil
	}
	if seq < f.next {
		if !bytes.Equal(f.copies.get(seq), packet.Data) {
			return ErrSIMBAConflict
		}
		return nil
	}
	if seq > f.next {
		if seq-f.next >= uint32(len(f.copies)) {
			return errors.New("forts: phase reorder window exhausted")
		}
		if old, found := f.pending[seq]; found {
			if !bytes.Equal(packet.Data, old.Data) {
				return ErrSIMBAConflict
			}
			return nil
		}
		if f.pending == nil {
			f.pending = make(map[uint32]SIMBAPacket)
		}
		packet.Data = bytes.Clone(packet.Data)
		f.pending[seq] = packet
		c.books.mu.Lock()
		if c.phaseProblem == "" {
			c.phaseProblem = "phase_gap"
		}
		c.books.mu.Unlock()
		return nil
	}
	for {
		if err = c.handlePhase(packet, p); err != nil {
			return err
		}
		f.copies.remember(f.next, packet.Data)
		f.next++
		var found bool
		if packet, found = f.pending[f.next]; !found {
			break
		}
		delete(f.pending, f.next)
		p, _ = simba.ParsePacket(packet.Data, 0)
	}
	if len(f.pending) == 0 {
		c.books.mu.Lock()
		if c.phaseProblem == "phase_gap" {
			c.phaseProblem = ""
		}
		c.books.mu.Unlock()
	}
	return nil
}

// Directory loss is independent of Incremental sequencing. Statuses may
// follow the final definition, so wait for both legs to close a fresh
// paired cycle before resuming publication.
func (c *SIMBAClient) acceptInfoReplay(line byte) bool {
	d, s, f := &c.directory, c.books, &c.info
	d.mu.RLock()
	defer d.mu.RUnlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if d.lines[line-'A'].records == nil {
		c.replayPhaseGap = true
		f.recoveryGeneration = 0
		return false
	}
	if c.replayPhaseGap {
		if f.recoveryGeneration != 0 && d.lines[0].generation > f.recoveryGeneration && d.lines[1].generation > f.recoveryGeneration {
			c.replayPhaseGap = false
		} else if d.complete && f.recoveryGeneration == 0 {
			f.recoveryGeneration = d.lines[0].generation
		}
	}
	if !d.complete || f.definitionGeneration == d.lines[0].generation {
		return true
	}
	f.definitionGeneration = d.lines[0].generation
	for id, b := range s.books {
		a, z := d.lines[0].records[id], d.lines[1].records[id]
		if a == nil || z == nil {
			continue
		}
		phase := SIMBAPhaseUnknown
		if a.view.TradingStatus() == z.view.TradingStatus() {
			phase = instrumentPhase(a.view.TradingStatus())
		}
		sent := max(a.header.SendingTime, z.header.SendingTime)
		c.recordPhase(&b.meta.instrument, phaseEvent{uint32(d.lines[0].session), sent, phase}, b)
	}
	return true
}

type phaseUpdate struct {
	event phaseEvent
	id    int32
	group bool
}

// Stage all messages before publishing any of them. A resolver can read
// the previous book while it determines group membership.
func (c *SIMBAClient) handlePhase(packet SIMBAPacket, p simba.Packet) error {
	sent := p.Header().SendingTime
	inc, incremental := p.Incremental()
	session := inc.ExchangeTradingSessionID
	bound := incremental && session != 0 && session != simba.NullUint32
	var updates []phaseUpdate
	var unresolved, invalid bool
	update := func(id int32, status simba.SecurityTradingStatus) {
		if id <= 0 {
			invalid = true
			return
		}
		if status != simba.TradingStatusNull {
			updates = append(updates, phaseUpdate{id: id, event: phaseEvent{session, sent, instrumentPhase(status)}})
		}
	}
	for {
		m, ok, e := p.Next()
		if e != nil {
			return e
		}
		if !ok {
			break
		}
		if m.Header.SchemaID != simba.SchemaID || m.Header.Version != p.Version() {
			return simba.ErrSchemaVersion
		}
		switch m.Kind {
		case simba.KindSecurityStatus:
			v, valid := m.SecurityStatusView()
			if !valid || !bound || v.SecurityID() <= 0 {
				return errors.New("forts: invalid security status")
			}
			update(v.SecurityID(), v.TradingStatus())
		case simba.KindSecurityMassStatus:
			if !bound || !m.RangeSecurityMassStatus(update) || invalid {
				return errors.New("forts: invalid SIMBA mass status")
			}
		case simba.KindTradingSessionStatus:
			v, valid := m.TradingSessionStatus()
			if !valid || v.ExchangeTradingSessionID <= 0 || bound && session != uint32(v.ExchangeTradingSessionID) {
				return errors.New("forts: invalid SIMBA session status")
			}
			phase := SIMBAPhaseUnknown
			switch v.TradSesStatus {
			case simba.TradSesStatusHalted:
				phase = SIMBAPhaseSessionHalted
			case simba.TradSesStatusOpen:
				phase = SIMBAPhaseTrading
			case simba.TradSesStatusClosed:
				phase = SIMBAPhaseClosed
			case simba.TradSesStatusPreOpen:
				phase = SIMBAPhasePreOpen
			}
			updates = append(updates, phaseUpdate{event: phaseEvent{uint32(v.ExchangeTradingSessionID), sent, phase}})
		case simba.KindSecurityGroupStatus:
			if c.cfg.DecodeGroup == nil {
				unresolved = true
				continue
			}
			group, decodeErr := c.cfg.DecodeGroup(packet, p.Messages()-1)
			if decodeErr != nil {
				return decodeErr
			}
			if group.Session == 0 || group.Session == simba.NullUint32 || bound && session != group.Session || len(group.SecurityIDs) == 0 {
				return errors.New("forts: unresolved SIMBA group")
			}
			phase := SIMBAPhaseTrading
			if group.Halted {
				phase = SIMBAPhaseGroupHalted
			}
			for _, id := range group.SecurityIDs {
				if id <= 0 {
					return errors.New("forts: invalid group member")
				}
				updates = append(updates, phaseUpdate{event: phaseEvent{group.Session, sent, phase}, id: id, group: true})
			}
		}
	}
	s := c.books
	s.mu.Lock()
	defer s.mu.Unlock()
	if unresolved {
		c.unknownGroup = max(c.unknownGroup, sent)
	}
	for _, u := range updates {
		if u.id == 0 {
			c.recordPhase(&c.sessionPhase, u.event, nil)
			continue
		}
		if b := s.books[u.id]; b != nil {
			dst := &b.meta.instrument
			if u.group {
				dst = &b.meta.group
			}
			c.recordPhase(dst, u.event, b)
		}
	}
	return nil
}

func (c *SIMBAClient) fillPhase(v *SIMBAView, m *simbaBookMeta, at time.Time) {
	v.LatePhases = m.late
	if c.replayPhaseGap {
		v.PhaseReason = "phase_gap"
		return
	}
	if c.phaseProblem != "" {
		v.PhaseReason = c.phaseProblem
		return
	}
	applicable := func(e phaseEvent) bool { return e.session == v.Session && e.sent > c.phaseFloor }
	session, group := c.sessionPhase[v.Session], m.group[v.Session]
	event := m.instrument[v.Session]
	// A book reset requires fresh instrument readiness. It cannot
	// cancel an earlier FUT-INFO halt for the incoming session.
	if !applicable(event) || event.sent <= c.books.feed.lastReset {
		event = phaseEvent{phase: SIMBAPhaseUnknown}
	}
	// A future resume cannot lift an earlier group or session halt.
	for _, e := range [...]phaseEvent{event, session, group} {
		if applicable(e) && at.Before(time.Unix(0, int64(e.sent))) {
			v.PhaseReason = "future_phase"
			return
		}
	}
	switch {
	case applicable(session) && session.phase != SIMBAPhaseTrading:
		event = session
	case applicable(group) && group.phase != SIMBAPhaseTrading:
		event = group
	case c.unknownGroup > c.phaseFloor:
		v.PhaseReason = "unresolved_group"
		return
	}
	if event.sent == 0 {
		v.PhaseReason = "no_phase"
		return
	}
	v.PhaseTime = event.sent
	v.PhaseAge = at.Sub(time.Unix(0, int64(event.sent)))
	if v.PhaseAge < 0 {
		v.PhaseReason = "future_phase"
		return
	}
	v.Phase = event.phase
	if v.Phase == SIMBAPhaseUnknown {
		v.PhaseReason = "ambiguous_phase"
	}
}

// Phase reads just the FUT-INFO state for an independently confirmed
// session. Offline consumers can share one directory across book windows.
func (c *SIMBAClient) Phase(session uint32, id int32, at time.Time) SIMBAPhaseView {
	c.books.mu.Lock()
	defer c.books.mu.Unlock()
	v := SIMBAView{SecurityID: id, Session: session}
	v.Phase = SIMBAPhaseUnknown
	if b := c.books.books[id]; b != nil {
		c.fillPhase(&v, &b.meta, at)
	}
	return v.SIMBAPhaseView
}
