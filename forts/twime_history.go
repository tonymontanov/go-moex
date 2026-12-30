package forts

import (
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"path/filepath"
	"slices"

	"github.com/shopspring/decimal"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// TWIMEHistory describes the numbered replies in [First, Next). ServerNext
// is the gateway observation. ConfirmedNext is the starting checkpoint or
// zero for a separate full-history or last-five query.
type TWIMEHistory struct {
	ServerNext, ConfirmedNext uint64
	First, Next               uint64
	SystemEvents              int
	Hashes                    [][sha256.Size]byte
	proof                     *historyProof
}

type historyProof struct {
	raw          twime.History
	addr         string
	login        [sha256.Size]byte
	account      string
	checkpoint   *TWIMECheckpoint
	massRequests map[int64]uint64 // Verified request ID by canceled order.
}

// TWIMECheckpointFill is an owned 7019 report already included in a snapshot.
type TWIMECheckpointFill = twime.ExecutionSingleReport

// TWIMECheckpointMassCancelOrder pairs the original 7017 with the request
// verified by the owner. Its wire ClOrdID may identify the order instead.
type TWIMECheckpointMassCancelOrder struct {
	twime.OrderCancelResponse
	RequestID uint64 // Zero only for an unattributed unsolicited reply.
}

// TWIMECheckpointMassCancelSummary is the final 7007 of a mass cancellation.
type TWIMECheckpointMassCancelSummary = twime.OrderMassCancelResponse

// TWIMECheckpoint describes a single-instrument position immediately before
// ConfirmedNext. Fills must include all executions in this session already
// reflected in Quantity, so later copies cannot change the position again.
type TWIMECheckpoint struct {
	// PreviousServerNext is the last observed server position. It may
	// exceed ConfirmedNext when the previous recovery was interrupted.
	PreviousServerNext, ConfirmedNext uint64
	Session, SecurityID               int32
	Account, Symbol                   string
	Quantity                          int64
	AvgEntryPrice                     decimal.Decimal
	Fills                             []TWIMECheckpointFill
	// Retain each mass cancel 7017 by OrderID and each 7007 by ClOrdID
	// for this session, including orders still awaiting their summary.
	MassCancelOrders    []TWIMECheckpointMassCancelOrder
	MassCancelSummaries []TWIMECheckpointMassCancelSummary
	// UsedClOrdIDs retains the owner's used request IDs for this session,
	// including requests with no numbered reply. It does not settle them.
	UsedClOrdIDs []uint64
}

func (cp TWIMECheckpoint) clone() TWIMECheckpoint {
	cp.Fills = slices.Clone(cp.Fills)
	cp.MassCancelOrders = slices.Clone(cp.MassCancelOrders)
	cp.MassCancelSummaries = slices.Clone(cp.MassCancelSummaries)
	cp.UsedClOrdIDs = slices.Clone(cp.UsedClOrdIDs)
	return cp
}

// TWIMEVerifyHistory must independently verify the durable checkpoint for
// this endpoint and login, ownership of the numbered events (including
// cancels and replacements), and their reconciliation through serverNext-1.
// Events include every sequence, including "system", "empty-book" and
// "mass-cancel-order" (7017) and "mass-cancel" (7007). Reconcile individual
// orders and summary counts against the original request and checkpoint.
// Set MassCancelOrder.RequestID on verified individual replies before
// returning. Do not modify the events concurrently with the read.
// Missing replies, including 5007-5009, never establish a request outcome.
// Verification must not publish state. Restore may still fail.
type TWIMEVerifyHistory func(context.Context, TWIMECheckpoint, uint64, []TWIMEOrderEvent) error

var errInvalidHistory = errors.New("inconsistent TWIME execution history")

// ReadTWIMEHistory reads a test gateway over the designated Unix tunnel.
// The transaction port supplies a five-reply sample. Recovery must cover
// the entire history. Neither query advances the trading client's cursor.
func ReadTWIMEHistory(ctx context.Context, cfg moex.TWIMEConfig, expected uint64) (TWIMEHistory, error) {
	return readTWIMEHistory(ctx, cfg, expected, nil, nil, historyDialer(cfg))
}

// ReadTWIMEHistoryFrom reads only [checkpoint.ConfirmedNext, serverNext)
// on Recovery. An owner verification error invalidates the entire result.
// Use RestoreTWIMEExecutions to install the verified state before Connect.
func ReadTWIMEHistoryFrom(ctx context.Context, cfg moex.TWIMEConfig, serverNext uint64, checkpoint TWIMECheckpoint, verify TWIMEVerifyHistory) (TWIMEHistory, error) {
	return readTWIMEHistory(ctx, cfg, serverNext, &checkpoint, verify, historyDialer(cfg))
}

func historyDialer(cfg moex.TWIMEConfig) func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, _ string) (net.Conn, error) {
		d := net.Dialer{Timeout: cfg.DialTimeout}
		return d.DialContext(ctx, "unix", cfg.UnixSocket)
	}
}

func readTWIMEHistory(ctx context.Context, cfg moex.TWIMEConfig, expected uint64, checkpoint *TWIMECheckpoint, verify TWIMEVerifyHistory, dial func(context.Context, string) (net.Conn, error)) (TWIMEHistory, error) {
	var tail bool
	switch cfg.Addr {
	case "spectra-t0.moex.com:59000", "spectra-t1.moex.com:9000":
		tail = true
	case "spectra-t0.moex.com:59001", "spectra-t1.moex.com:9001":
	default:
		return TWIMEHistory{}, errors.New("expected a SPECTRA test endpoint")
	}
	_, port, _ := net.SplitHostPort(cfg.Addr)
	if expected == 0 || expected == twime.NullUint64 || expected == 1 && checkpoint == nil || !filepath.IsAbs(cfg.UnixSocket) || filepath.Base(cfg.UnixSocket) != port {
		return TWIMEHistory{}, errors.New("missing TWIME cursor or tunnel")
	}
	tc := twime.Config{Addr: cfg.Addr, Credentials: cfg.Credentials, Journal: cfg.Journal,
		KeepaliveInterval: cfg.KeepaliveInterval, DialTimeout: cfg.DialTimeout, EstablishTimeout: cfg.EstablishTimeout,
		RecoveryTimeout: cfg.RecoveryTimeout, MaxRecoverMessages: cfg.MaxRecoverMessages, Dialer: dial}
	var raw twime.History
	var err error
	if checkpoint == nil {
		raw, err = twime.ReadHistory(ctx, tc, expected, tail)
	} else {
		if tail || verify == nil || !cfg.Journal.Guarded() || !checkpoint.valid(cfg.Account, expected) {
			return TWIMEHistory{}, errInvalidHistory
		}
		snapshot := checkpoint.clone()
		checkpoint = &snapshot
		raw, err = twime.ReadHistoryFrom(ctx, tc, expected, checkpoint.ConfirmedNext)
	}
	if err != nil {
		return TWIMEHistory{}, err
	}
	result := TWIMEHistory{ServerNext: raw.ServerNext, ConfirmedNext: raw.ConfirmedNext,
		First: raw.First, Next: raw.Next, SystemEvents: raw.SystemEvents, Hashes: slices.Clone(raw.Hashes)}
	if cfg.Journal.Guarded() && cfg.Account != "" {
		result.proof = &historyProof{raw: raw, addr: cfg.Addr, login: sha256.Sum256([]byte(cfg.Credentials)), account: cfg.Account, checkpoint: checkpoint}
	}
	if checkpoint != nil {
		rows, ok := raw.Replies()
		if !ok {
			return TWIMEHistory{}, errInvalidHistory
		}
		events, ok := rawOrderEvents(rows, checkpoint)
		if !ok || len(events) != len(raw.Hashes) {
			return TWIMEHistory{}, errInvalidHistory
		}
		if err := verify(ctx, checkpoint.clone(), expected, events); err != nil {
			return TWIMEHistory{}, err
		}
		if err := ctx.Err(); err != nil {
			return TWIMEHistory{}, err
		}
		if !result.proof.bindMassRequests(rows, events) {
			return TWIMEHistory{}, errInvalidHistory
		}
	}
	return result, nil
}

// Only the association comes from the verifier. Keep the original frame
// authoritative and reject contradictory bindings on replay.
func (p *historyProof) bindMassRequests(rows []twime.Reply, events []TWIMEOrderEvent) bool {
	for i := range events {
		m := events[i].MassCancelOrder
		if m == nil || m.RequestID == 0 {
			continue
		}
		r, ok := rows[i].Message.(twime.OrderCancelResponse)
		if !ok || !r.MassCancelLeg() || r != m.OrderCancelResponse || m.RequestID == twime.NullUint64 {
			return false
		}
		if p.massRequests == nil {
			p.massRequests = make(map[int64]uint64)
		}
		if previous := p.massRequests[r.OrderID]; previous != 0 && previous != m.RequestID {
			return false
		}
		p.massRequests[r.OrderID] = m.RequestID
	}
	return true
}

func (cp TWIMECheckpoint) valid(account string, serverNext uint64) bool {
	if cp.ConfirmedNext == 0 || cp.ConfirmedNext > cp.PreviousServerNext || cp.PreviousServerNext > serverNext ||
		cp.Session <= 0 || cp.Session == twime.NullInt32 ||
		cp.SecurityID <= 0 || cp.SecurityID == twime.NullInt32 || cp.Symbol == "" || cp.Account != account || len(account) != twime.AccountLen ||
		uint64(len(cp.Fills)+len(cp.MassCancelOrders)+len(cp.MassCancelSummaries)) >= cp.ConfirmedNext {
		return false
	}
	for _, c := range []byte(account) {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
			return false
		}
	}
	for _, id := range cp.UsedClOrdIDs {
		if id == 0 || id == twime.NullUint64 {
			return false
		}
	}
	for _, fill := range cp.Fills {
		if !validTWIMEPrice(fill.LastPx) {
			return false
		}
	}
	return cp.Quantity == 0 && cp.AvgEntryPrice.IsZero() || cp.Quantity != 0 && cp.AvgEntryPrice.IsPositive()
}

func (h TWIMEHistory) validRecovery() bool {
	p := h.proof
	if p == nil || (p.addr != "spectra-t0.moex.com:59001" && p.addr != "spectra-t1.moex.com:9001") {
		return false
	}
	raw := &p.raw
	if h.ServerNext != raw.ServerNext || h.ConfirmedNext != raw.ConfirmedNext || h.First != raw.First ||
		h.Next != raw.Next || h.Next != h.ServerNext || h.First > h.Next || uint64(len(h.Hashes)) != h.Next-h.First ||
		h.SystemEvents != raw.SystemEvents || !slices.Equal(h.Hashes, raw.Hashes) {
		return false
	}
	if p.checkpoint == nil {
		return h.First == 1 && h.Next > 1 && h.ConfirmedNext == 0
	}
	return h.First == h.ConfirmedNext && h.First == p.checkpoint.ConfirmedNext
}

// A directory may be installed between restore and the first order or fill.
// Only the original restored entry is eligible for migration.
type restoredInstrument struct {
	session, security int32
	symbol            string
	position          *types.PositionInfo
	writes            int // Authorized writes with no byte count yet.
	frozen            bool
}

// Never migrate after a request or reply has captured the old name.
// Retry once if the directory was still collecting during installation.
func (c *Client) freezePositionKeyLocked(id int32) {
	if r := c.pendingInstrument; r != nil && r.security == id && !r.frozen {
		c.bindRestoredLocked(c.trading.futures.Load())
		r.frozen = true
	}
}

// Caller holds simbaMu. Once an order has captured the old name, register
// the second name without moving the position out from under that order.
func (c *Client) bindRestoredLocked(source *orderDirectory) {
	r := c.pendingInstrument
	if r == nil || source == nil || r.writes != 0 {
		return
	}
	names, generation, ok := source.positionNames(r.session, r.security, r.symbol)
	if !ok || !source.current(r.security, generation) ||
		!c.futureMatchesLocked(source, names.symbol, names.alias, r.security, 0, false) {
		return
	}
	c.positions.mu.Lock()
	defer c.positions.mu.Unlock()
	positions := c.positions.positions
	if positions[r.symbol] != r.position || (names.alias != "" && names.alias != r.symbol && positions[names.alias] != nil) {
		return
	}
	if names.symbol != r.symbol {
		if positions[names.symbol] != nil {
			return
		}
		if r.frozen {
			names.symbol, names.alias = names.alias, names.symbol
		} else if r.position != nil {
			delete(positions, r.symbol)
			r.position.Symbol = names.symbol
			positions[names.symbol] = r.position
		}
	}
	c.bindSecurityLocked(r.security, names)
	c.pendingInstrument = nil
}

// RestoreTWIMEExecutions installs a verified checkpoint and its reconciled
// suffix, or the legacy full history with zero opening position. It does
// not create open orders or notify subscribers. Install TWIMEApply first.
// A configured futures directory must confirm the instrument and session.
// Both exchange names then refer to the primary symbol's position.
func (c *Client) RestoreTWIMEExecutions(h TWIMEHistory, symbol string, session int32) error {
	invalid := errInvalidHistory
	cfg := c.cfg.TWIME
	p := h.proof
	recovery := map[string]string{"spectra-t0.moex.com:59000": "spectra-t0.moex.com:59001", "spectra-t1.moex.com:9000": "spectra-t1.moex.com:9001"}
	if !h.validRecovery() || recovery[cfg.Addr] != p.addr || cfg.Account != p.account || !cfg.Journal.Guarded() ||
		sha256.Sum256([]byte(cfg.Credentials)) != p.login || session <= 0 || session == twime.NullInt32 || symbol == "" {
		return invalid
	}
	cp := p.checkpoint
	source := c.trading.futures.Load()
	security, ok := c.SecurityIDFor(symbol)
	if !ok && source != nil && cp != nil {
		security = cp.SecurityID
	}
	if !validTWIMEID(security) || cp != nil && (session != cp.Session || security != cp.SecurityID || cfg.Account != cp.Account) {
		return invalid
	}
	names := securityNames{symbol: symbol}
	var generation uint64
	if source != nil {
		names, generation, ok = source.positionNames(session, security, symbol)
		if !ok {
			return invalid
		}
	}
	if cp != nil && !names.matches(cp.Symbol) {
		return invalid
	}
	rows, ok := p.raw.SingleExecutions()
	if !ok {
		return invalid
	}
	cancels := make(map[uint64]cancelAck)
	massOrders := make(map[int64]orderCancelAck)
	closed := make(map[int64]uint64)
	for _, r := range p.raw.Cancels() {
		if r.TradingSessionID != session {
			continue
		}
		if r.Flags.Has(twime.FlagMassCancel) || r.Unsolicited() {
			continue
		}
		if r.ClOrdID == 0 || !validOrderID(r.OrderID) || r.OrderQty == twime.NullUint32 {
			return invalid
		}
		if previous, found := cancels[r.ClOrdID]; found && previous.OrderCancelResponse != r {
			return invalid
		}
		if id, found := closed[r.OrderID]; found && id != r.ClOrdID {
			return invalid
		}
		closed[r.OrderID] = r.ClOrdID
		cancels[r.ClOrdID] = cancelAck{OrderCancelResponse: r, restored: true}
	}
	replacements := make(map[uint64]replacementAck)
	owners := make(map[int64]uint64)
	for _, r := range p.raw.Replacements() {
		if r.TradingSessionID != session {
			continue
		}
		if _, canceled := cancels[r.ClOrdID]; canceled || !validReplacement(r) {
			return invalid
		}
		if old, ok := replacements[r.ClOrdID]; ok && old != r {
			return invalid
		}
		if owner, ok := owners[r.OrderID]; ok && owner != r.ClOrdID {
			return invalid
		}
		if child, ok := closed[r.PrevOrderID]; ok && child != r.ClOrdID {
			return invalid
		}
		owners[r.OrderID] = r.ClOrdID
		closed[r.PrevOrderID] = r.ClOrdID
		replacements[r.ClOrdID] = r
	}
	fills := make(map[twimeFillKey]twimeFillValue)
	positions := newPositionTracker()
	if cp != nil {
		positions.Seed(names.symbol, cp.Quantity, cp.AvgEntryPrice)
		for _, r := range cp.Fills {
			if _, canceled := cancels[r.ClOrdID]; canceled || !validHistoryFill(r) || r.TradingSessionID != session || r.SecurityID != security {
				return invalid
			}
			fill := singleFill(r)
			if _, seen := fills[fill.key]; seen {
				return invalid
			}
			fills[fill.key] = fill.value
		}
	}
	for _, r := range rows {
		if r.TradingSessionID != session || r.SecurityID != security {
			continue
		}
		if _, canceled := cancels[r.ClOrdID]; canceled || !validHistoryFill(r) {
			return invalid
		}
		fill := singleFill(r)
		k, v := fill.key, fill.value
		if prev, seen := fills[k]; seen {
			if prev != v {
				return invalid
			}
			continue
		}
		fills[k] = v
		if !positions.tryApplyFill(names.symbol, sideFromTWIME(r.Side), int64(r.LastQty), decimalFromSIMBAMantissa(r.LastPx), twimeMs(r.Timestamp)) {
			return invalid
		}
	}
	restoredIDs := make(map[uint64]struct{})
	summaries, ok := p.reconcileOrderReplies(session, massOrders, closed, cancels, restoredIDs)
	if !ok {
		return invalid
	}
	c.twimeMu.Lock()
	defer c.twimeMu.Unlock()
	c.openOrdersMu.Lock()
	defer c.openOrdersMu.Unlock()
	c.twimeRequestsMu.Lock()
	defer c.twimeRequestsMu.Unlock()
	c.simbaMu.Lock()
	defer c.simbaMu.Unlock()
	if source == nil {
		if c.trading.futures.Load() != nil || c.symbolToSecurityID[symbol] != security || c.securityIDToSymbol[security].symbol != symbol {
			return invalid
		}
	} else if !source.current(security, generation) || !c.futureMatchesLocked(source, names.symbol, names.alias, security, 0, false) {
		return invalid
	}
	c.positions.mu.Lock()
	defer c.positions.mu.Unlock()
	if c.twimeLeg != nil || c.twimeNextSeq != 0 || c.twimeRestored || len(c.twimeFills) != 0 || len(c.openOrders) != 0 || len(c.positions.positions) != 0 || c.fillConflict.Load() {
		return invalid
	}
	c.initTWIMERequestsLocked()
	c.twimeHistoryIDs = restoredIDs
	for id := range summaries {
		c.twimeRequests[id] = struct{}{}
	}
	for _, r := range massOrders {
		if !r.Unsolicited() {
			c.twimeRequests[r.ClOrdID] = struct{}{}
		}
		if r.request != 0 {
			c.twimeRequests[r.request] = struct{}{}
			if _, settled := summaries[r.request]; !settled {
				pending := c.twimeIntents[r.request]
				pending.kind = twimeReqRecoveredMassCancel
				pending.affected++
				c.twimeIntents[r.request] = pending
			}
		}
	}
	c.twimeOrderCancels = massOrders
	c.twimeMassSummaries = summaries
	c.twimeCancels = cancels
	c.twimeReplacements = replacements
	c.twimeFills = fills
	if source != nil {
		c.bindSecurityLocked(security, names)
	} else {
		c.pendingInstrument = &restoredInstrument{session: session, security: security, symbol: symbol, position: positions.positions[symbol]}
	}
	c.positions.positions = positions.positions
	c.twimeRestored = true
	if cp != nil {
		c.twimeNextSeq = h.Next
		c.twimeLast = TWIMEState{ServerNext: h.ServerNext, Next: h.Next, Received: h.Next - 1, Decoded: h.Next - 1, Applied: h.Next - 1}
	}
	return nil
}

// Check new order prices even though restore does not recreate open orders.
// A recovered 7017 can identify either the order or the whole group.
// Keep both namespaces separate from addressed cancels. A suffix can
// begin inside a group, so only its verifier can check the full count.
func (p *historyProof) reconcileOrderReplies(session int32, orders map[int64]orderCancelAck,
	closed map[int64]uint64, cancels map[uint64]cancelAck, restoredIDs map[uint64]struct{}) (map[uint64]twime.OrderMassCancelResponse, bool) {
	replies, complete := p.raw.Replies()
	if !complete {
		// An omitted reply can carry a ClOrdID even without a mass cancel.
		return nil, false
	}
	// Keep send reservations separate from settled requests. Restore does
	// not bind open orders, so a later execution may be the first binding.
	reserve := func(id uint64) {
		if id != 0 && id != twime.NullUint64 {
			restoredIDs[id] = struct{}{}
		}
	}
	summaries := make(map[uint64]twime.OrderMassCancelResponse)
	counts := make(map[uint64]int64)
	addOrder := func(r twime.OrderCancelResponse, request uint64) bool {
		if prev, seen := orders[r.OrderID]; seen {
			return prev.OrderCancelResponse == r && (request == 0 || request == prev.request)
		}
		_, addressed := cancels[r.ClOrdID]
		_, addressedRequest := cancels[request]
		_, alreadyClosed := closed[r.OrderID]
		group := request
		if group == 0 {
			group = r.ClOrdID
		}
		_, settled := summaries[group]
		if r.TradingSessionID != session || !r.MassCancelLeg() || addressed || addressedRequest || alreadyClosed || settled {
			return false
		}
		orders[r.OrderID] = orderCancelAck{OrderCancelResponse: r, request: request}
		counts[group]++
		return true
	}
	addSummary := func(r twime.OrderMassCancelResponse) bool {
		if prev, seen := summaries[r.ClOrdID]; seen {
			return prev == r
		}
		if _, addressed := cancels[r.ClOrdID]; !r.ValidSummary() || addressed || counts[r.ClOrdID] > int64(r.TotalAffectedOrders) {
			return false
		}
		summaries[r.ClOrdID] = r
		return true
	}
	// The checkpoint holds unique replies. Only the replay may contain
	// copies of those replies, including a 7017 repeated after its 7007.
	if cp := p.checkpoint; cp != nil {
		for _, id := range cp.UsedClOrdIDs {
			reserve(id)
		}
		for _, fill := range cp.Fills {
			reserve(fill.ClOrdID)
		}
		for _, r := range cp.MassCancelOrders {
			if r.RequestID == twime.NullUint64 || r.RequestID == 0 && !r.Unsolicited() ||
				!addOrder(r.OrderCancelResponse, r.RequestID) {
				return nil, false
			}
		}
		for _, r := range cp.MassCancelSummaries {
			if !addSummary(r) {
				return nil, false
			}
		}
		if len(orders) != len(cp.MassCancelOrders) || len(summaries) != len(cp.MassCancelSummaries) {
			return nil, false
		}
	}
	for _, row := range replies {
		switch r := row.Message.(type) {
		case twime.NewOrderSingleResponse:
			if r.TradingSessionID == session {
				if !validTWIMEReportedPrice(r.Price) {
					return nil, false
				}
				reserve(r.ClOrdID)
			}
		case twime.ExecutionSingleReport:
			if r.TradingSessionID == session {
				reserve(r.ClOrdID)
			}
		case twime.OrderMassCancelResponse:
			if !addSummary(r) {
				return nil, false
			}
		case twime.OrderCancelResponse:
			if r.TradingSessionID == session && r.Flags.Has(twime.FlagMassCancel) && !addOrder(r, p.massRequests[r.OrderID]) {
				return nil, false
			}
		}
	}
	if len(orders) == 0 && len(summaries) == 0 {
		return summaries, true
	}
	// The same ID can appear on multiple orders only as a group ID.
	// An ID bound to an order cannot also identify a summary.
	owners := make(map[uint64]int64)
	bind := func(id uint64, order int64, sid int32) bool {
		if sid != session || id == 0 || id == twime.NullUint64 {
			return true
		}
		if _, summary := summaries[id]; summary {
			return false
		}
		// Check the reverse binding too: a verified group cannot make
		// a foreign ClOrdID another client ID for this order.
		if r, canceled := orders[order]; canceled && r.request != 0 && !r.MatchesMassCancel(r.request, id) {
			return false
		}
		if prev, known := owners[id]; known && prev != order {
			return false
		}
		owners[id] = order
		return true
	}
	for _, r := range orders {
		if r.request != 0 && r.ClOrdID != r.request && !bind(r.ClOrdID, r.OrderID, r.TradingSessionID) {
			return nil, false
		}
	}
	if p.checkpoint != nil {
		for _, f := range p.checkpoint.Fills {
			if !bind(f.ClOrdID, f.OrderID, f.TradingSessionID) {
				return nil, false
			}
		}
	}
	for _, row := range replies {
		var id uint64
		var order int64
		var sid int32
		switch r := row.Message.(type) {
		case twime.NewOrderSingleResponse:
			id, order, sid = r.ClOrdID, r.OrderID, r.TradingSessionID
		case twime.OrderReplaceResponse:
			id, order, sid = r.ClOrdID, r.OrderID, r.TradingSessionID
		case twime.ExecutionSingleReport:
			id, order, sid = r.ClOrdID, r.OrderID, r.TradingSessionID
		default:
			continue
		}
		if !bind(id, order, sid) {
			return nil, false
		}
	}
	for order, r := range orders {
		if r.request != 0 {
			if _, bound := owners[r.request]; bound {
				return nil, false
			}
			continue
		}
		if r.Unsolicited() {
			continue
		}
		if owner, known := owners[r.ClOrdID]; known {
			if owner != order {
				return nil, false
			}
			continue
		}
		// Without a known order binding this may be the group's ID. Fence
		// it against reuse but leave room for the eventual summary.
		r.request = r.ClOrdID
		orders[order] = r
	}
	return summaries, true
}

func validHistoryFill(r twime.ExecutionSingleReport) bool {
	return r.OrderID > 0 && r.OrderID != twime.NullInt64 && r.TrdMatchID > 0 && r.TrdMatchID != twime.NullInt64 &&
		validTWIMEPrice(r.LastPx) && r.LastQty > 0 && r.LastQty != twime.NullUint32 &&
		r.OrderQty != twime.NullUint32 && (r.Side == twime.SideBuy || r.Side == twime.SideSell)
}

// TWIMEReplacement возвращает пару номеров при совпадении ссылки владельца.
// В ответе 7018 нет инструмента и стороны. Их проверяет вызывающий код по Plaza.
func (c *Client) TWIMEReplacement(session, link int32, previous int64, price string) (int64, bool) {
	c.openOrdersMu.RLock()
	defer c.openOrdersMu.RUnlock()
	r, ok := c.twimeReplacements[uint64(link)]
	if !ok || session <= 0 || link <= 0 || previous <= 0 || c.fillConflict.Load() || r.TradingSessionID != session ||
		r.ClOrdLinkID != link || r.PrevOrderID != previous || r.OrderQty > 1 || decimalFromSIMBAMantissa(r.Price).String() != price {
		return 0, false
	}
	return r.OrderID, true
}

type cancelAck struct {
	twime.OrderCancelResponse
	restored bool
}

func validReplacement(r twime.OrderReplaceResponse) bool {
	return r.ClOrdID != 0 && r.ClOrdID != twime.NullUint64 && validOrderID(r.OrderID) && validOrderID(r.PrevOrderID) &&
		r.OrderID != r.PrevOrderID && r.OrderQty != twime.NullUint32 && validTWIMEReportedPrice(r.Price)
}

// RecoveredTWIMECancel подтверждает только адресный ответ на отмену одного
// контракта из проверенной истории. В 7017 нет инструмента и стороны.
// Вызывающая сторона обязана независимо проверить заявку по Plaza и WAL.
func (c *Client) RecoveredTWIMECancel(session, link int32, order int64) bool {
	c.openOrdersMu.RLock()
	defer c.openOrdersMu.RUnlock()
	r, ok := c.twimeCancels[1<<32|uint64(link)]
	return ok && r.restored && !c.fillConflict.Load() && session > 0 && link > 0 && order > 0 &&
		r.TradingSessionID == session && r.ClOrdLinkID == link && r.OrderID == order &&
		r.OrderQty == 1 && r.AddressedCancel()
}

// TWIMEOrderEvent is a numbered reply for reconciliation. Cancels and
// replacements require instrument and side from the original order.
// Remaining carries the wire OrderQty. For a cancel it is the removed
// quantity. Only the original request identifies the replacement mode.
type TWIMEOrderEvent struct {
	Seq, ClientID           uint64
	Link, Session, Security int32
	Order, Previous, Trade  int64
	Kind, Side, Price       string
	Remaining, Quantity     uint32
	// TotalAffectedOrders is the signed count from a "mass-cancel" summary.
	// Zero is valid. Session and Security are absent on this template.
	TotalAffectedOrders int32
	// MassCancelOrder holds a copy of the complete 7017. The verifier
	// supplies RequestID when it can identify the owning request.
	MassCancelOrder *TWIMECheckpointMassCancelOrder
	// Lifecycle events and mass cancel summaries carry the wire timestamp.
	EventID      int64
	TradSesEvent uint8
	Timestamp    uint64
}

// OrderEvents returns copies for full Recovery only. Even a complete range
// cannot establish the outcome of an absent request. Session rejects are
// unnumbered. Checkpoint suffixes are available to TWIMEVerifyHistory only.
func (h TWIMEHistory) OrderEvents() ([]TWIMEOrderEvent, bool) {
	if !h.validRecovery() || h.proof.checkpoint != nil {
		return nil, false
	}
	rows, ok := h.proof.raw.Replies()
	if !ok {
		return nil, false
	}
	return rawOrderEvents(rows, nil)
}

func rawOrderEvents(rows []twime.Reply, cp *TWIMECheckpoint) ([]TWIMEOrderEvent, bool) {
	out := make([]TWIMEOrderEvent, 0, len(rows))
	for _, row := range rows {
		e := TWIMEOrderEvent{Seq: row.Seq}
		var side twime.Side
		switch r := row.Message.(type) {
		case twime.OrderMassCancelResponse:
			// Only the checkpoint verifier can establish the scope of 7007.
			if cp == nil || !r.ValidSummary() {
				return nil, false
			}
			e.Kind, e.ClientID, e.Timestamp = "mass-cancel", r.ClOrdID, r.Timestamp
			e.TotalAffectedOrders = r.TotalAffectedOrders
			out = append(out, e)
			continue
		case twime.SystemEvent:
			if cp == nil {
				continue
			}
			e.Kind, e.Session, e.Timestamp = "system", r.TradingSessionID, r.Timestamp
			e.EventID, e.TradSesEvent = r.EventID, uint8(r.TradSesEvent)
		case twime.EmptyBook:
			if cp == nil {
				continue
			}
			e.Kind, e.Session, e.Timestamp = "empty-book", r.TradingSessionID, r.Timestamp
		case twime.NewOrderSingleResponse:
			if !validTWIMEReportedPrice(r.Price) {
				return nil, false
			}
			e.Kind, e.ClientID, e.Link, e.Order, e.Session, e.Security, e.Remaining, side = "new", r.ClOrdID, r.ClOrdLinkID, r.OrderID, r.TradingSessionID, r.SecurityID, r.OrderQty, r.Side
			e.Price = decimalFromSIMBAMantissa(r.Price).String()
		case twime.ExecutionSingleReport:
			if !validTWIMEPrice(r.LastPx) || cp != nil && !validHistoryFill(r) {
				return nil, false
			}
			e.Kind, e.ClientID, e.Link, e.Order, e.Session, e.Security, e.Remaining, side = "fill", r.ClOrdID, r.ClOrdLinkID, r.OrderID, r.TradingSessionID, r.SecurityID, r.OrderQty, r.Side
			e.Price, e.Quantity, e.Trade = decimalFromSIMBAMantissa(r.LastPx).String(), r.LastQty, r.TrdMatchID
		case twime.OrderCancelResponse:
			switch {
			case r.AddressedCancel():
				e.Kind = "cancel"
			case cp != nil && r.MassCancelLeg():
				e.Kind = "mass-cancel-order"
				e.MassCancelOrder = &TWIMECheckpointMassCancelOrder{OrderCancelResponse: r}
			default:
				return nil, false
			}
			e.ClientID, e.Link, e.Order, e.Session, e.Remaining = r.ClOrdID, r.ClOrdLinkID, r.OrderID, r.TradingSessionID, r.OrderQty
		case twime.OrderReplaceResponse:
			if !validReplacement(r) {
				return nil, false
			}
			e.Kind, e.ClientID, e.Link, e.Order, e.Session, e.Remaining, e.Previous = "replace", r.ClOrdID, r.ClOrdLinkID, r.OrderID, r.TradingSessionID, r.OrderQty, r.PrevOrderID
			e.Price = decimalFromSIMBAMantissa(r.Price).String()
		default:
			return nil, false
		}
		if cp != nil && (e.Session != cp.Session || e.Remaining == twime.NullUint32) {
			return nil, false
		}
		if e.Kind == "new" || e.Kind == "fill" {
			if cp != nil && e.Security != cp.SecurityID {
				return nil, false
			}
			switch side {
			case twime.SideBuy:
				e.Side = "buy"
			case twime.SideSell:
				e.Side = "sell"
			default:
				return nil, false
			}
		}
		out = append(out, e)
	}
	return out, true
}
