/*
FILE: forts/twime.go

DESCRIPTION:
Order entry over TWIME SPECTRA — the second (and preferred) leg of
TradingClient next to FIX Gate. The public API is identical; underneath
the differences are:

  - Instruments are addressed by numeric SecurityID, not Symbol. The leg
    uses confirmed futures definitions when configured, otherwise the
    Client cache populated by SIMBA or Client.SetSecurityID. A known
    order retains its SecurityID for cancellation.
  - ClOrdID is a uint64: user-supplied ClientOrderID must be decimal;
    generated ones are clock-seeded and monotonic (see NewClient). The
    string form (decimal) is what OrderInfo.ClientOrderID carries.
  - There is no OrdStatus on the wire. Status is derived: New on
    NewOrderSingleResponse with quantity left, Filled when nothing is
    left, PartiallyFilled/Filled from ExecutionSingleReport, Canceled from
    OrderCancelResponse (solicited or not), and the replaced order is
    marked Canceled when OrderReplaceResponse creates its successor.
  - Rejections arrive as separate messages (BusinessMessageReject,
    SessionReject, FloodReject) and are returned as *moex.Error with
    TransportTWIME and the exchange code, not as an OrderInfo with
    Status=Rejected as FIX does. Watchers still get a Rejected OrderInfo
    for new-order rejects so the two legs look alike downstream.
  - Every request carries an Account (String7): from the request or
    Config.TWIME.Account.
  - Prices are Decimal5 mantissas on the wire; conversion goes through
    forts/mapping.go like SIMBA.

ASSUMPTIONS TO VERIFY ON THE TEST CIRCUIT (no live TWIME yet):
  - NewOrderSingleResponse.OrderQty is the quantity LEFT after immediate
    matching (the field is named the same in ExecutionSingleReport where
    the spec says "left"); OrderQty == 0 is treated as fully filled.
  - OrderReplaceResponse.OrderQty is likewise the quantity left on the
    new OrderID.
  - An IOC/FOK remainder that could not match yields OrderCancelResponse
    for the same ClOrdID (Status Canceled).
*/
package forts

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// twimeLeg — one TWIME session plus the per-request context needed to
// turn wire responses (which carry no Symbol/Account) into OrderInfo.
type twimeLeg struct {
	closing              bool // под twimeMu, до завершения Terminate не передаём логин
	retired              chan struct{}
	orderCorrelator      *correlator[*types.OrderInfo]
	cancelCorrelator     *correlator[*types.OrderInfo]
	massCancelCorrelator *correlator[massCancelResult]
	c                    *Client
	sess                 *twime.Session // nil = not connected (stub returned by Client.twime).
	guard                TWIMESendGuard
}

type twimeReqKind uint8

const (
	twimeReqNew twimeReqKind = iota + 1
	twimeReqCancel
	twimeReqReplace
	twimeReqMassCancel
	twimeReqRecoveredMassCancel // Only individual replies are known, with no local waiter.
)

type orderCancelAck struct {
	twime.OrderCancelResponse
	request uint64 // Bound group ID, independent of the wire ClOrdID.
}

// The public Quantity can be only a lower bound during replay. Keep its
// provenance separate from the quantity still awaiting execution prices.
type twimeOrderState struct {
	alias            string
	unpriced         int64
	successor        int64             // Confirmed by the replacement response.
	pendingSuccessor int64             // Bound by an early execution, still accounted separately.
	replacedLeaves   int64             // Last observed remainder before the order was closed by replacement.
	sideRoot         int64             // Start of a chain whose side can be established by an execution.
	replaceMode      twime.ReplaceMode // How the successor's remainder was chosen.
	securityType     twime.SecurityType
	quantityKnown    bool
	cumKnown         bool // All preceding orders have a complete execution history.
	awaitingReplace  bool // Only this order's own fills are reflected until confirmation.
}

// A fixed remainder excludes predecessor fills. Keeping the remainder
// carries forward any increase in the previous total, including fills
// already missing from the remainder when the replacement was confirmed.
func (s twimeOrderState) successorGrowth(previous, next, qty int64) int64 {
	switch s.replaceMode {
	case twime.ReplaceModeChangeOrderQty:
		return qty
	case twime.ReplaceModeDontChangeOrderQty:
		return min(qty, max(0, previous-next))
	default:
		return 0 // Fixed total.
	}
}

func (s twimeOrderState) canSetTotal(o *types.OrderInfo) bool {
	return o != nil && s.cumKnown && s.quantityKnown && s.unpriced == 0 &&
		o.LeavesQty > 0 && o.Quantity-o.CumQty == o.LeavesQty
}

// A replacement zeroes public LeavesQty. Keep checking the predecessor's
// observed remainder as delayed reports reveal or close execution gaps.
func (s twimeOrderState) completePredecessor(o *types.OrderInfo) bool {
	return s.cumKnown && s.quantityKnown && s.unpriced == 0 &&
		o.Quantity-o.CumQty <= s.replacedLeaves
}

// A replacement can bind the exchange ID of an external predecessor
// before either its original acknowledgement or its first execution.
func (s twimeOrderState) unboundPredecessor(o *types.OrderInfo) bool {
	return s.successor != 0 && o.ClientOrderID == "" && o.Side == ""
}

func (s twimeOrderState) hasSuccessor() bool {
	return s.successor != 0 || s.pendingSuccessor != 0
}

// A successor cannot inherit fills still awaiting execution prices.
// Only a total replacement also needs the full execution chain.
func (s twimeOrderState) canReplace(o *types.OrderInfo, mode twime.ReplaceMode) bool {
	if s.awaitingReplace || s.hasSuccessor() {
		return false
	}
	if mode == twime.ReplaceModeFixStyleReplace {
		return s.canSetTotal(o)
	}
	return s.unpriced == 0
}

type twimePending struct {
	kind                twimeReqKind
	mode                twime.ReplaceMode
	securityType        twime.SecurityType
	massConflict        bool
	authorized          bool
	externalCancel      bool
	observed            bool
	source              *orderDirectory
	generation          uint64
	securityID, linkID  int32
	sessionID, repairID int32
	symbol, alias       string
	side                types.Side
	account             string
	price               int64 // Exact Decimal5 limit sent on the wire.
	qty                 int64
	orderID             int64
	affected            int64 // Committed individual replies awaiting the mass cancel summary.
}

func (c *Client) connectTWIME(ctx context.Context) error {
	return c.connectTWIMEWithDialer(ctx, nil)
}

// ConnectTWIMEConn runs the normal TWIME login, recovery, trading and
// shutdown on an already connected stream, for example twimetest.NewPipe.
// It takes ownership of conn, including on failure. Supply a fresh stream
// for each reconnect. A configured Unix tunnel cannot be overridden.
func (c *Client) ConnectTWIMEConn(ctx context.Context, conn net.Conn) error {
	if conn == nil {
		return errors.New("forts: missing TWIME connection")
	}
	if !c.cfg.TWIME.Enabled() || c.cfg.TWIME.UnixSocket != "" {
		_ = conn.Close()
		return errors.New("forts: TWIME address without Unix tunnel required")
	}
	used := false
	err := c.connectTWIMEWithDialer(ctx, func(ctx context.Context, _ string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		used = true
		return conn, nil
	})
	if !used {
		_ = conn.Close()
		if err == nil {
			return errors.New("forts: TWIME already connected")
		}
	}
	return err
}

func (c *Client) connectTWIMEWithDialer(ctx context.Context, dial func(context.Context, string) (net.Conn, error)) error {
	c.twimeCommitMu.Lock()
	defer c.twimeCommitMu.Unlock()
	c.twimeMu.Lock()
	defer c.twimeMu.Unlock()
	if c.twimeLeg != nil {
		if c.twimeLeg.closing {
			return errors.New("TWIME session is closing")
		}
		select {
		case <-c.twimeLeg.sess.Done():
			// Сокет уже закрыт, но watch может ещё ждать twimeMu.
			// Забираем курсор под той же блокировкой. Старый watch
			// не перепишет его после назначения следующей сессии.
			c.retireTWIMELocked()
		default:
			return nil
		}
	}
	tc := c.cfg.TWIME
	leg := &twimeLeg{c: c, guard: c.twimeGuard, retired: make(chan struct{}),
		orderCorrelator: newCorrelator[*types.OrderInfo](), cancelCorrelator: newCorrelator[*types.OrderInfo](), massCancelCorrelator: newCorrelator[massCancelResult]()}
	if tc.UnixSocket != "" {
		if !filepath.IsAbs(tc.UnixSocket) {
			return moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "TWIME tunnel requires an absolute path", nil)
		}
		dial = func(ctx context.Context, _ string) (net.Conn, error) {
			d := net.Dialer{Timeout: tc.DialTimeout}
			return d.DialContext(ctx, "unix", tc.UnixSocket)
		}
	}
	cfg := twime.Config{
		Dialer:             dial,
		Journal:            tc.Journal,
		SendGuard:          leg.authorize,
		Addr:               tc.Addr,
		Credentials:        tc.Credentials,
		KeepaliveInterval:  tc.KeepaliveInterval,
		DialTimeout:        tc.DialTimeout,
		EstablishTimeout:   tc.EstablishTimeout,
		RecoveryTimeout:    tc.RecoveryTimeout,
		TradingRate:        tc.TradingRate,
		NextSeqNo:          c.twimeNextSeq,
		PreviousServerNext: c.twimeLast.ServerNext,
		MaxRecoverMessages: tc.MaxRecoverMessages,
		Handler:            leg.handleReject,
		Logger:             c.logger,
		Metrics:            c.cfg.Metrics,
	}
	if c.twimeApply == nil {
		cfg.Apply = leg.handleApplication
	} else {
		cfg.Apply = leg.applyFrame
	}
	sess, err := twime.Dial(ctx, cfg)
	if err != nil {
		var recovery *twime.RecoveryStartError
		if errors.As(err, &recovery) {
			c.twimeLast.ServerNext = max(c.twimeLast.ServerNext, recovery.ServerNext)
		}
		var ee *twime.EstablishError
		kind := moex.ErrorKindNetwork
		if errors.Is(err, twime.ErrBudgetMismatch) || errors.Is(err, twime.ErrTradingRateOutOfRange) {
			kind = moex.ErrorKindInvalidRequest
		} else if errors.As(err, &ee) {
			kind = moex.ErrorKindAuth
			if ee.Code == twime.EstablishRejectKeepaliveInterval {
				kind = moex.ErrorKindInvalidRequest
			}
		}
		return moex.NewError(moex.TransportTWIME, kind, "", "forts: TWIME Establish", err)
	}
	leg.sess = sess
	c.twimeLeg = leg
	c.registerCloser()
	go leg.watch()
	return nil
}

// Both the watcher and a fast reconnect can observe Done first.
func (c *Client) retireTWIMELocked() {
	c.twimeLast = c.twimeLeg.retiredState()
	c.twimeNextSeq = c.twimeLast.Next
	c.twimeLeg = nil
}

func (l *twimeLeg) retiredState() TWIMEState {
	p, serverNext, _ := l.sess.SequenceState()
	return TWIMEState{InitialNext: l.sess.InitialNextSeqNo(), ServerNext: serverNext, Next: p.Applied + 1,
		Received: p.Received, Decoded: p.Decoded, Applied: p.Applied, Err: l.sess.Err()}
}

// watch runs until the session ends: remembers the sequence number for
// the next Connect, fails in-flight calls and detaches the leg so that
// Connect can be called again.
func (l *twimeLeg) watch() {
	<-l.sess.Done()
	err := l.sess.Err()
	l.c.twimeCommitMu.Lock()
	l.c.twimeMu.Lock()
	if l.c.twimeLeg == l {
		l.c.retireTWIMELocked()
	}
	l.c.twimeMu.Unlock()
	l.c.twimeCommitMu.Unlock()
	kind := moex.ErrorKindNetwork
	if errors.Is(err, ErrTWIMEApply) && l.c.twimeApply == nil {
		kind = moex.ErrorKindProtocol
	}
	fail := moex.NewError(moex.TransportTWIME, kind, "", "forts: TWIME session ended before the reply arrived", err)
	l.orderCorrelator.failAll(fail)
	l.cancelCorrelator.failAll(fail)
	l.massCancelCorrelator.failAll(fail)
	// Request terms outlive this leg for late and replayed responses.
	// Logging may block independently of the session lifecycle.
	close(l.retired)

	if err != nil {
		l.c.logger.Warn("forts: TWIME session ended", moex.Err(err), moex.Int("next_seq_no", int64(l.sess.NextSeqNo())))
	} else {
		l.c.logger.Info("forts: TWIME session terminated", moex.Int("next_seq_no", int64(l.sess.NextSeqNo())))
	}
}

func (l *twimeLeg) close() error {
	if l.sess == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return l.sess.Terminate(ctx)
}

func (l *twimeLeg) notConnected() error {
	if l.closing {
		return l.sendErr(twime.ErrClosing)
	}
	return moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: TWIME not connected — call Client.Connect(ctx) before using Trading()", nil)
}

// --- request side --------------------------------------------------------

func (l *twimeLeg) nextClOrdID(requested string) (uint64, error) {
	if requested != "" {
		return parseTWIMEClOrdID(requested)
	}
	for {
		last := l.c.twimeClOrdID.Load()
		if last >= twime.NullUint64-1 {
			return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: TWIME ClOrdID exhausted", nil)
		}
		if l.c.twimeClOrdID.CompareAndSwap(last, last+1) {
			return last + 1, nil
		}
	}
}

func parseTWIMEClOrdID(requested string) (uint64, error) {
	id, err := strconv.ParseUint(requested, 10, 64)
	if err != nil || id == 0 || id == twime.NullUint64 {
		return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", fmt.Sprintf("forts: ClientOrderID %q is not a valid TWIME ClOrdID (decimal uint64)", requested), nil)
	}
	return id, nil
}

func clOrdKey(id uint64) string { return strconv.FormatUint(id, 10) }

func validTWIMEID(id int32) bool { return id > 0 && id != twime.NullInt32 }

func validOrderID(id int64) bool { return id > 0 && id != twime.NullInt64 }

func (l *twimeLeg) account(requested string) (string, error) {
	acc := requested
	if acc == "" {
		acc = l.c.cfg.TWIME.Account
	}
	if acc == "" {
		return "", moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: TWIME requires an Account on every request — set it on the request or in Config.TWIME.Account", nil)
	}
	if len(acc) > twime.AccountLen {
		return "", moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", fmt.Sprintf("forts: Account %q is longer than %d bytes", acc, twime.AccountLen), nil)
	}
	return acc, nil
}

func (c *Client) cachedSecurityID(ctx context.Context, symbol string, mass bool) (int32, bool, error) {
	if symbol == "" {
		return 0, false, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: Symbol is required", nil)
	}
	c.simbaMu.Lock()
	if c.trading.futures.Load() != nil {
		c.simbaMu.Unlock()
		return 0, false, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: futures directory changed", ErrDefinitionMismatch)
	}
	id, ok := c.symbolToSecurityID[symbol]
	names := c.securityIDToSymbol[id]
	c.simbaMu.Unlock()
	if mass && (!ok || !names.seeded || names.symbol != symbol) {
		return 0, false, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: mass cancellation requires an explicit SecurityID or futures directory", nil)
	}
	if !ok && c.cfg.SIMBA.InstrumentsGroupA != "" {
		var err error
		id, err = c.trading.resolveSIMBA(ctx, symbol)
		if err != nil {
			return 0, false, err
		}
	}
	if validTWIMEID(id) {
		return id, !ok, nil
	}
	return 0, false, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", fmt.Sprintf("forts: SecurityID for %q is unknown — seed it with Client.SetSecurityID or configure Config.SIMBA.InstrumentsGroupA", symbol), nil)
}

func twimeSide(s types.Side) (twime.Side, error) {
	switch s {
	case types.SideBuy:
		return twime.SideBuy, nil
	case types.SideSell:
		return twime.SideSell, nil
	}
	return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", fmt.Sprintf("forts: Side %q is required (Buy/Sell)", s), nil)
}

func sideFromTWIME(s twime.Side) types.Side {
	switch s {
	case twime.SideBuy:
		return types.SideBuy
	case twime.SideSell:
		return types.SideSell
	}
	return ""
}

func twimeTIF(t types.TimeInForce) (twime.TimeInForce, error) {
	switch t {
	case "", types.TimeInForceDay:
		return twime.TimeInForceDay, nil
	case types.TimeInForceIOC:
		return twime.TimeInForceIOC, nil
	case types.TimeInForceFOK:
		return twime.TimeInForceFOK, nil
	case types.TimeInForceGTD:
		return twime.TimeInForceGTD, nil
	case types.TimeInForceBOC:
		return twime.TimeInForceBOC, nil
	}
	return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", fmt.Sprintf("forts: unsupported TimeInForce %q", t), nil)
}

// twimeExpireDate — GTD expiry: YYYYMMDD interpreted as the end of that
// day in Moscow time (the exchange's clock), as a TWIME TimeStamp.
func twimeExpireDate(yyyymmdd string) (uint64, error) {
	loc, err := time.LoadLocation("Europe/Moscow")
	if err != nil {
		loc = time.FixedZone("MSK", 3*3600)
	}
	t, err := time.ParseInLocation("20060102", yyyymmdd, loc)
	if err != nil {
		return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", fmt.Sprintf("forts: ExpireDateYYYYMMDD %q: %v", yyyymmdd, err), nil)
	}
	expiry := t.Add(24*time.Hour - time.Second)
	// TWIME uses unsigned nanoseconds, but TimestampOf calls UnixNano (int64).
	if sec := expiry.Unix(); sec < 0 || sec > math.MaxInt64/int64(time.Second) {
		return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", fmt.Sprintf("forts: ExpireDateYYYYMMDD %q is outside the TWIME timestamp range", yyyymmdd), nil)
	}
	return twime.TimestampOf(expiry), nil
}

func (l *twimeLeg) sendErr(err error) error {
	var be *twime.BudgetError
	switch {
	case errors.Is(err, twime.ErrClosing):
		return moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "Closing", "forts: TWIME not sent", err)
	case errors.Is(err, twime.ErrSendRevoked):
		return moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "SendRevoked", "forts: TWIME not sent", err)
	case errors.Is(err, twime.ErrRecovering):
		// The same pre-write barrier covers live application and recovery.
		return moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "SendBlocked", "forts: TWIME not sent", err)
	case errors.Is(err, twime.ErrJournalBlocked):
		return moex.NewError(moex.TransportTWIME, moex.ErrorKindProtocol, "JournalBlocked", "forts: TWIME not sent", err)
	case errors.Is(err, ErrTWIMEApply) && l.c.twimeApply == nil:
		return moex.NewError(moex.TransportTWIME, moex.ErrorKindProtocol, "", "forts: TWIME not sent", err)
	case errors.Is(err, twime.ErrBatchTooLarge), errors.As(err, &be):
		return moex.NewError(moex.TransportTWIME, moex.ErrorKindRateLimit, "", "forts: TWIME trading budget", err)
	case errors.Is(err, twime.ErrWriteTimeout):
		return moex.NewError(moex.TransportTWIME, moex.ErrorKindNetwork, "", "forts: TWIME write timeout", err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	}
	return moex.NewError(moex.TransportTWIME, moex.ErrorKindNetwork, "", "forts: TWIME send", err)
}

// Reserve IDs seen during recovery before calling the owner. A concurrent
// request must not install a waiter for a response already being processed.
// The second result distinguishes a settled ID from an uncommitted replay.
func (l *twimeLeg) responseTerms(id uint64) (twimePending, bool) {
	if id == 0 || id == twime.NullUint64 {
		return twimePending{}, false
	}
	c := l.c
	c.twimeRequestsMu.Lock()
	defer c.twimeRequestsMu.Unlock()
	p, pending := c.twimeIntents[id]
	_, used := c.twimeRequests[id]
	if !used || (pending && !p.authorized && p.kind != twimeReqRecoveredMassCancel) {
		// An empty intent belongs to an incoming event. Retain it until
		// commit so a refused owner acknowledgement can be replayed.
		c.initTWIMERequestsLocked()
		c.twimeRequests[id] = struct{}{}
		c.twimeIntents[id] = twimePending{}
		return twimePending{}, false
	}
	return p, !pending
}

// Publish the order before removing its intent, and remove the intent
// before waking the waiter. The ID and any uncertain outcome stay fenced.
func (l *twimeLeg) finishRequest(id uint64) {
	if id == 0 || id == twime.NullUint64 {
		return
	}
	l.c.twimeRequestsMu.Lock()
	delete(l.c.twimeIntents, id)
	l.c.twimeRequestsMu.Unlock()
}

func (l *twimeLeg) createOrder(ctx context.Context, req types.CreateOrderRequest, params orderParams) (*types.OrderInfo, error) {
	if l.c.TWIMEFillConflict() {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "TWIME execution conflict requires reconciliation", nil)
	}
	if req.ClOrdLinkID == twime.NullInt32 {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: reserved TWIME ClOrdLinkID", nil)
	}

	if l.sess == nil {
		return nil, l.notConnected()
	}
	sid := params.securityID
	side, err := twimeSide(req.Side)
	if err != nil {
		return nil, err
	}
	tif, err := twimeTIF(req.TimeInForce)
	if err != nil {
		return nil, err
	}
	account, err := l.account(req.Account)
	if err != nil {
		return nil, err
	}
	expire := twime.NullTimestamp
	if tif == twime.TimeInForceGTD {
		if expire, err = twimeExpireDate(req.ExpireDateYYYYMMDD); err != nil {
			return nil, err
		}
	}
	request, err := reserveTWIMERequest(l, l.orderCorrelator, req.ClientOrderID, twimePending{
		kind: twimeReqNew, securityID: sid, sessionID: params.sessionID, linkID: req.ClOrdLinkID,
		source: params.source, generation: params.generation, repairID: params.repairID, observed: params.observed,
		symbol: params.symbol, alias: params.alias, side: req.Side, account: account, price: params.price, qty: params.quantity,
	})
	if err != nil {
		return nil, err
	}
	msg := twime.NewOrderSingle{
		ClOrdID:      request.id,
		ExpireDate:   expire,
		Price:        params.price,
		SecurityID:   sid,
		ClOrdLinkID:  req.ClOrdLinkID,
		OrderQty:     uint32(params.quantity),
		ComplianceID: twime.ComplianceID(l.c.cfg.TWIME.ComplianceID),
		TimeInForce:  tif,
		Side:         side,
		Account:      account,
	}
	info, err := request.send(ctx, msg)
	if err == nil {
		l.c.publishInstrument(params)
	}
	return info, err
}

// orderByRequest resolves a cancellation (nil mode) or a replacement.
func (l *twimeLeg) orderByRequest(orderID int64, origClOrdID, symbol string, mode *twime.ReplaceMode) (*types.OrderInfo, int64, error) {
	l.c.openOrdersMu.RLock()
	defer l.c.openOrdersMu.RUnlock()
	if origClOrdID != "" {
		original, err := parseTWIMEClOrdID(origClOrdID)
		if err != nil {
			return nil, 0, err
		}
		id, ok := l.c.clOrdToOrder[clOrdKey(original)]
		if !ok {
			return nil, 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: unknown OrigClientOrderID, pass OrderID alone for external orders", nil)
		}
		if orderID != 0 && orderID != id {
			return nil, 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: OrderID and OrigClientOrderID identify different orders", nil)
		}
		orderID = id
	}
	if !validOrderID(orderID) {
		return nil, 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: request requires OrderID or OrigClientOrderID", nil)
	}
	o := l.c.openOrders[orderID]
	state := l.c.twimeOrders[orderID]
	if mode != nil && !state.canReplace(o, *mode) {
		if state.hasSuccessor() {
			return nil, 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: TWIME order already has a successor", nil)
		}
		if state.awaitingReplace {
			return nil, 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: awaiting TWIME replacement acknowledgement", nil)
		}
		if *mode == twime.ReplaceModeFixStyleReplace {
			return nil, 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: TWIME total replacement requires a tracked order with confirmed fills", nil)
		}
		return nil, 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: TWIME replacement awaits execution prices", nil)
	}
	if o != nil {
		if symbol != "" && symbol != o.Symbol && symbol != state.alias {
			return nil, 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: symbol does not match TWIME order", nil)
		}
		snapshot := *o
		return &snapshot, orderID, nil
	}
	return nil, orderID, nil
}

func (l *twimeLeg) cancelOrder(ctx context.Context, req types.CancelOrderRequest) (*types.OrderInfo, error) {
	if l.sess == nil {
		return nil, l.notConnected()
	}
	known, orderID, err := l.orderByRequest(req.OrderID, req.OrigClientOrderID, req.Symbol, nil)
	if err != nil {
		return nil, err
	}
	p := twimePending{kind: twimeReqCancel, orderID: orderID, symbol: req.Symbol, side: req.Side}
	if known != nil {
		if known.LeavesQty <= 0 {
			return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: TWIME cancel target has no remaining quantity", nil)
		}
		if (req.Side != "" && known.Side != "" && req.Side != known.Side) ||
			!validTWIMEID(known.SecurityID) {
			return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: conflicting TWIME cancel target", nil)
		}
		p.symbol, p.side, p.account = known.Symbol, known.Side, known.Account
		p.securityID, p.sessionID = known.SecurityID, known.TradingSessionID
	} else {
		target, err := l.c.trading.resolveInstrument(ctx, orderParams{symbol: req.Symbol}, 0, twimeReqCancel)
		if err != nil {
			return nil, err
		}
		p.externalCancel, p.observed = true, target.observed
		p.symbol, p.alias = target.symbol, target.alias
		p.securityID, p.sessionID = target.securityID, target.sessionID
		p.source, p.generation = target.source, target.generation
	}
	if p.account, err = l.account(p.account); err != nil {
		return nil, err
	}
	request, err := reserveTWIMERequest(l, l.cancelCorrelator, req.ClientOrderID, p)
	if err != nil {
		return nil, err
	}
	msg := twime.OrderCancelRequest{ClOrdID: request.id, OrderID: orderID, SecurityID: p.securityID, Account: p.account}
	return request.send(ctx, msg)
}

func twimeReplaceMode(mode types.TWIMEReplaceMode, qty int64) (twime.ReplaceMode, error) {
	switch mode {
	case "":
		if qty == 0 {
			return twime.ReplaceModeDontChangeOrderQty, nil
		}
		return twime.ReplaceModeChangeOrderQty, nil
	case types.TWIMEReplaceKeepLeaves:
		if qty == 0 {
			return twime.ReplaceModeDontChangeOrderQty, nil
		}
	case types.TWIMEReplaceSetLeaves:
		if qty > 0 {
			return twime.ReplaceModeChangeOrderQty, nil
		}
	case types.TWIMEReplaceSetTotal:
		if qty > 0 {
			return twime.ReplaceModeFixStyleReplace, nil
		}
	default:
		return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: unsupported TWIME replace mode", nil)
	}
	return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: quantity incompatible with TWIME replace mode", nil)
}

func (l *twimeLeg) modifyOrder(ctx context.Context, req types.ModifyOrderRequest) (*types.OrderInfo, error) {
	if l.c.TWIMEFillConflict() {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "TWIME execution conflict requires reconciliation", nil)
	}
	if req.ClOrdLinkID == twime.NullInt32 {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: reserved TWIME ClOrdLinkID", nil)
	}

	mode, err := twimeReplaceMode(req.ReplaceMode, req.NewQuantity)
	if err != nil {
		return nil, err
	}
	if l.sess == nil {
		return nil, l.notConnected()
	}
	known, orderID, err := l.orderByRequest(req.OrderID, req.OrigClientOrderID, req.Symbol, &mode)
	if err != nil {
		return nil, err
	}
	symbol := req.Symbol
	account := ""
	if known != nil {
		if symbol == "" {
			symbol = known.Symbol
		}
		account = known.Account
	}
	params, err := l.c.trading.orderParams(ctx, symbol, req.ExpectedSecurityID, req.NewPrice, req.NewQuantity, true)
	if err != nil {
		return nil, err
	}
	sid := params.securityID
	if account, err = l.account(account); err != nil {
		return nil, err
	}
	if req.Side != "" {
		if _, err := twimeSide(req.Side); err != nil {
			return nil, err
		}
	}
	if known != nil && (known.LeavesQty <= 0 || known.Symbol != params.symbol || known.SecurityID != sid ||
		(params.sessionID != 0 && known.TradingSessionID != params.sessionID) || (req.Side != "" && known.Side != req.Side)) {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: invalid replacement terms or target", nil)
	}
	if known != nil {
		params.sessionID = known.TradingSessionID
		req.Side = known.Side
	}
	request, err := reserveTWIMERequest(l, l.orderCorrelator, req.ClientOrderID, twimePending{
		kind: twimeReqReplace, mode: mode, securityID: sid, sessionID: params.sessionID, linkID: req.ClOrdLinkID, orderID: orderID,
		source: params.source, generation: params.generation, repairID: params.repairID, observed: params.observed,
		symbol: params.symbol, alias: params.alias, side: req.Side, account: account, price: params.price, qty: params.quantity,
	})
	if err != nil {
		return nil, err
	}
	msg := twime.OrderReplaceRequest{
		ClOrdID:      request.id,
		OrderID:      orderID,
		Price:        params.price,
		OrderQty:     uint32(params.quantity),
		ClOrdLinkID:  req.ClOrdLinkID,
		SecurityID:   sid,
		ComplianceID: twime.ComplianceID(l.c.cfg.TWIME.ComplianceID),
		Mode:         mode,
		Account:      account,
	}
	info, err := request.send(ctx, msg)
	if err == nil {
		l.c.publishInstrument(params)
	}
	return info, err
}

func (l *twimeLeg) cancelAll(ctx context.Context, symbol string, side types.Side, account string) error {
	if l.sess == nil {
		return l.notConnected()
	}
	target := orderParams{securityID: twime.NullInt32}
	if symbol != "" {
		var err error
		target, err = l.c.trading.resolveInstrument(ctx, orderParams{symbol: symbol}, 0, twimeReqMassCancel)
		if err != nil {
			return err
		}
	}
	ts := twime.SideAllOrders
	if side != "" {
		s, err := twimeSide(side)
		if err != nil {
			return err
		}
		ts = s
	}
	account, err := l.account(account)
	if err != nil {
		return err
	}
	if symbol != "" && (account != l.c.cfg.TWIME.Account || !validMassAccount(account)) {
		return moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: symbol mass cancellation requires the configured TWIME account", nil)
	}
	_, err = l.cancelGroup(ctx, target, side, account, ts, twime.SecurityTypeFuture|twime.SecurityTypeOption|twime.SecurityTypeMultileg)
	return err
}

func validMassAccount(account string) bool {
	if len(account) != twime.AccountLen {
		return false
	}
	for _, c := range []byte(account) {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
			return false
		}
	}
	return true
}

// CancelFutures снимает все фьючерсные заявки обоих направлений на одном
// явно указанном разделе TWIME. Число из ответа не заменяет сверку остатков.
func (tc *TradingClient) CancelFutures(ctx context.Context, account string) (int64, error) {
	leg := tc.c.twime()
	if leg == nil || len(account) != twime.AccountLen || account != tc.c.cfg.TWIME.Account {
		return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: explicit configured TWIME account required", nil)
	}
	if !validMassAccount(account) {
		return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: invalid TWIME account for futures cancellation", nil)
	}
	if leg.sess == nil {
		return 0, leg.notConnected()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return leg.cancelGroup(ctx, orderParams{securityID: twime.NullInt32}, "", account, twime.SideAllOrders, twime.SecurityTypeFuture)
}

func (l *twimeLeg) cancelGroup(ctx context.Context, target orderParams, side types.Side, account string, ts twime.Side, kind twime.SecurityType) (int64, error) {
	request, err := reserveTWIMERequest(l, l.massCancelCorrelator, "", twimePending{
		kind: twimeReqMassCancel, securityType: kind, symbol: target.symbol, alias: target.alias, side: side, account: account,
		securityID: target.securityID, sessionID: target.sessionID, source: target.source, generation: target.generation,
	})
	if err != nil {
		return 0, err
	}
	msg := twime.OrderMassCancelRequest{
		ClOrdID:      request.id,
		ClOrdLinkID:  0,
		SecurityID:   target.securityID,
		SecurityType: kind,
		Side:         ts,
		Account:      account,
	}
	res, err := request.send(ctx, msg)
	if err != nil {
		return 0, err
	}
	if !res.Accepted {
		return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindExchange, "", fmt.Sprintf("forts: Order Mass Cancel rejected: %s", res.RejectReasonText), nil)
	}
	if res.TotalAffectedOrders < 0 {
		return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindExchange, "", "forts: invalid mass cancellation count", nil)
	}
	return res.TotalAffectedOrders, nil
}

// --- response side -------------------------------------------------------

// TWIMEApplication is an owned, decoded response. TemplateID selects the
// populated field. Duplicate marks a matching execution, cancel
// or replacement already applied locally. Its sequence still needs confirmation.
type TWIMEApplication struct {
	twime.Application
	Duplicate bool
}

// TWIMEApply returns the exact SeqNo after applying the response, or an
// error. It runs synchronously on the reader. Do not wait for trading,
// shutdown or further frames. Make effects idempotent across lost acks.
type TWIMEApply func(TWIMEApplication) (uint64, error)

// ErrTWIMEApply identifies an unconfirmed response or invalid execution.
var ErrTWIMEApply = errors.New("forts: TWIME response not applied")

// SetTWIMEApply enables explicit application acknowledgements before the
// first connection. The handler survives reconnects. A nil handler keeps
// automatic mode. In either mode a local application error ends the
// session and leaves the failed sequence pending for recovery.
func (c *Client) SetTWIMEApply(apply TWIMEApply) error {
	c.twimeMu.Lock()
	defer c.twimeMu.Unlock()
	if c.twimeLeg != nil || c.twimeNextSeq != 0 {
		return errors.New("forts: configure TWIME application before connecting")
	}
	c.twimeApply = apply
	return nil
}

func (l *twimeLeg) applyFrame(a twime.Application) error {
	if l.c.TWIMEFillConflict() {
		return ErrTWIMEApply
	}
	event := TWIMEApplication{Application: a}
	var reply twimeReply
	if err := l.validateApplication(&event, &reply); err != nil {
		return err
	}
	ack, err := l.c.twimeApply(event)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrTWIMEApply, err)
	}
	if ack != a.SeqNo {
		return fmt.Errorf("%w: expected %d, got %d", ErrTWIMEApply, a.SeqNo, ack)
	}
	// The owner may outlive this leg. Only local execution is serialized
	// with retirement, never the owner's acknowledgement.
	l.c.twimeCommitMu.Lock()
	defer l.c.twimeCommitMu.Unlock()
	// Publishing and clearing twimeLeg require both client locks.
	if l.c.twimeLeg != l {
		return twime.ErrClosed
	}
	select {
	case <-l.sess.Done():
		return twime.ErrClosed
	default:
	}
	if !event.Duplicate {
		if err := l.commitApplication(&a, &reply); err != nil {
			return err
		}
	}
	if l.c.TWIMEFillConflict() {
		return ErrTWIMEApply
	}
	return nil
}

// Bind the response once, before either the owner or the local cache
// sees it. The owner's callback may change the symbol directory.
type twimeReply struct {
	id      uint64
	pending twimePending
	fill    twimeFill
}

// A prior conflict still fences trading. Judge each replay by its own
// result so a corrected instrument binding can unblock recovery.
func (l *twimeLeg) handleApplication(a twime.Application) error {
	l.c.twimeCommitMu.Lock()
	defer l.c.twimeCommitMu.Unlock()
	if l.sess != nil && l.c.twimeLeg != l {
		return twime.ErrClosed
	}
	event := TWIMEApplication{Application: a}
	var reply twimeReply
	if err := l.validateApplication(&event, &reply); err != nil {
		l.correlationFailure(clOrdKey(reply.id))
		return err
	}
	if event.Duplicate {
		return nil
	}
	return l.commitApplication(&a, &reply)
}

func (l *twimeLeg) commitApplication(a *twime.Application, reply *twimeReply) error {
	switch a.TemplateID {
	case twime.TemplateNewOrderSingleResponse:
		l.onNewOrder(a.NewOrder, reply.pending)
	case twime.TemplateExecutionSingleReport, twime.TemplateExecutionMultilegReport:
		return l.onFill(&reply.fill, reply.pending)
	case twime.TemplateOrderCancelResponse:
		l.onCancel(a.Cancel, reply)
	case twime.TemplateOrderReplaceResponse:
		l.onReplace(a.Replace, reply.pending)
	case twime.TemplateOrderMassCancelResponse:
		r := a.MassCancel
		l.c.openOrdersMu.Lock()
		if l.c.twimeMassSummaries == nil {
			l.c.twimeMassSummaries = make(map[uint64]twime.OrderMassCancelResponse)
		}
		l.c.twimeMassSummaries[reply.id] = r
		l.finishRequest(reply.id)
		l.c.openOrdersMu.Unlock()
		if reply.pending.kind == twimeReqMassCancel {
			l.massCancelCorrelator.Resolve(clOrdKey(r.ClOrdID), massCancelResult{Accepted: true, TotalAffectedOrders: int64(r.TotalAffectedOrders)}, nil)
		}
	case twime.TemplateEmptyBook:
		l.onEmptyBook(a.EmptyBook)
	case twime.TemplateSystemEvent:
		r := a.SystemEvent
		l.c.logger.Info("forts: TWIME system event", moex.Str("event", r.TradSesEvent.String()),
			moex.Int("trading_session_id", int64(r.TradingSessionID)))
	default:
		l.c.logger.Debug("forts: unhandled TWIME frame", moex.Str("template", twime.TemplateName(a.TemplateID)))
	}
	return nil
}

func (l *twimeLeg) validateApplication(a *TWIMEApplication, reply *twimeReply) error {
	switch a.TemplateID {
	case twime.TemplateExecutionSingleReport, twime.TemplateExecutionMultilegReport:
		reply.fill = applicationFill(&a.Application)
		reply.id = reply.fill.value.client
		return l.validateFill(a, reply)
	case twime.TemplateNewOrderSingleResponse:
		reply.id = a.NewOrder.ClOrdID
	case twime.TemplateOrderCancelResponse:
		reply.id = a.Cancel.ClOrdID
	case twime.TemplateOrderReplaceResponse:
		reply.id = a.Replace.ClOrdID
	case twime.TemplateOrderMassCancelResponse:
		reply.id = a.MassCancel.ClOrdID
	case twime.TemplateNewOrderIcebergResponse:
		reply.id = a.Iceberg.ClOrdID
		return fmt.Errorf("%w: unsupported iceberg response", ErrTWIMEApply)
	default:
		return nil
	}

	c := l.c
	c.openOrdersMu.RLock()
	defer c.openOrdersMu.RUnlock()
	// A restored reply has no pending intent. Compare the entire frame
	// before responseTerms can reserve its ID as a new incoming event.
	if a.TemplateID == twime.TemplateOrderCancelResponse {
		if prev, seen := c.twimeOrderCancels[a.Cancel.OrderID]; seen {
			if prev.OrderCancelResponse != a.Cancel {
				if prev.request != 0 {
					reply.id = prev.request
					c.twimeRequestsMu.Lock()
					p := c.twimeIntents[prev.request]
					if p.kind == twimeReqMassCancel || p.kind == twimeReqRecoveredMassCancel {
						p.massConflict = true
						c.twimeIntents[prev.request] = p
					}
					c.twimeRequestsMu.Unlock()
				}
				return fmt.Errorf("%w: conflicting order cancellation", ErrTWIMEApply)
			}
			a.Duplicate = true
			return nil
		}
		// A mass cancellation can carry the ID of an already acknowledged
		// order (including a replacement), or share one ID across orders.
		if a.Cancel.Flags.Has(twime.FlagMassCancel) {
			return c.validateMassCancelLocked(a.Cancel, reply)
		}
	}
	if prev, seen := c.twimeMassSummaries[reply.id]; seen {
		if a.TemplateID != twime.TemplateOrderMassCancelResponse || prev != a.MassCancel {
			return fmt.Errorf("%w: conflicting mass cancellation response", ErrTWIMEApply)
		}
		a.Duplicate = true
		return nil
	}
	if prev, seen := c.twimeCancels[reply.id]; seen {
		if a.TemplateID != twime.TemplateOrderCancelResponse || prev.OrderCancelResponse != a.Cancel {
			return fmt.Errorf("%w: conflicting cancel response", ErrTWIMEApply)
		}
		a.Duplicate = true
		return nil
	}
	if prev, seen := c.twimeReplacements[reply.id]; seen {
		if a.TemplateID != twime.TemplateOrderReplaceResponse || prev != a.Replace {
			return fmt.Errorf("%w: conflicting replacement response", ErrTWIMEApply)
		}
		a.Duplicate = true
		return nil
	}
	p, settled := l.responseTerms(reply.id)
	reply.pending = p
	switch a.TemplateID {
	case twime.TemplateNewOrderSingleResponse:
		return c.validateNewOrderLocked(a.NewOrder, p, settled)
	case twime.TemplateOrderCancelResponse:
		return c.validateCancelLocked(a.Cancel, p, settled)
	case twime.TemplateOrderReplaceResponse:
		return c.validateReplaceLocked(a.Replace, &reply.pending)
	case twime.TemplateOrderMassCancelResponse:
		if !a.MassCancel.ValidSummary() || settled || c.clOrdToOrder[clOrdKey(reply.id)] != 0 ||
			!p.acceptsMassCount(int64(a.MassCancel.TotalAffectedOrders)) {
			return fmt.Errorf("%w: invalid mass cancellation response", ErrTWIMEApply)
		}
	}
	return nil
}

func (p twimePending) acceptsMassCount(total int64) bool {
	if p.massConflict {
		return false
	}
	switch p.kind {
	case twimeReqMassCancel:
		return total == p.affected
	case twimeReqRecoveredMassCancel:
		// A checkpoint suffix may start in the middle of the group.
		return total >= p.affected
	case 0:
		return true // Historical summary without local request terms.
	default:
		return false
	}
}

func (p twimePending) matchesSession(session int32) bool {
	return validTWIMEID(session) && (p.sessionID == 0 || p.sessionID == session)
}

func (c *Client) validateNewOrderLocked(r twime.NewOrderSingleResponse, p twimePending, settled bool) error {
	if !validTWIMEReportedPrice(r.Price) {
		return fmt.Errorf("%w: invalid new order price", ErrTWIMEApply)
	}
	key := clOrdKey(r.ClOrdID)
	bound := c.clOrdToOrder[key]
	side := sideFromTWIME(r.Side)
	if r.ClOrdID == 0 || r.ClOrdID == twime.NullUint64 || !validOrderID(r.OrderID) || !validTWIMEID(r.SecurityID) ||
		r.OrderQty == twime.NullUint32 || side == "" ||
		(bound != 0 && bound != r.OrderID) || (settled && bound == 0) {
		return fmt.Errorf("%w: invalid new order identity or quantity", ErrTWIMEApply)
	}
	if p.kind != 0 && (p.kind != twimeReqNew || !p.matchesSession(r.TradingSessionID) ||
		p.securityID != r.SecurityID || p.side != side || p.price != r.Price ||
		p.linkID != r.ClOrdLinkID || int64(r.OrderQty) > p.qty) {
		return fmt.Errorf("%w: new response does not match request", ErrTWIMEApply)
	}
	// The first execution may already have bound both IDs.
	o := c.openOrders[r.OrderID]
	state := c.twimeOrders[r.OrderID]
	if state.pendingSuccessor != 0 && !c.matchesPendingSuccessorLocked(state, r.SecurityID, r.TradingSessionID, side) {
		return fmt.Errorf("%w: new response conflicts with successor", ErrTWIMEApply)
	}
	if o != nil && (o.SecurityID != r.SecurityID || o.TradingSessionID != r.TradingSessionID ||
		(o.Side != side && !state.unboundPredecessor(o)) || (o.ClientOrderID != "" && o.ClientOrderID != key) ||
		(o.ClOrdLinkID != 0 && o.ClOrdLinkID != r.ClOrdLinkID) ||
		(!o.Price.IsZero() && !o.Price.Equal(decimalFromSIMBAMantissa(r.Price))) ||
		(state.quantityKnown && int64(r.OrderQty) > o.Quantity)) {
		return fmt.Errorf("%w: new response conflicts with order", ErrTWIMEApply)
	}
	return nil
}

// A 7017 closes one order. Only the matching 7007 settles the request.
// Bind the individual reply before calling the owner and count it on commit.
func (c *Client) validateMassCancelLocked(r twime.OrderCancelResponse, reply *twimeReply) error {
	o := c.openOrders[r.OrderID]
	if o == nil {
		if r.Unsolicited() && r.MassCancelLeg() {
			// Retain the unsolicited event for replay, without attributing
			// an unknown order to any outstanding group.
			return nil
		}
		return fmt.Errorf("%w: unknown mass cancellation target", ErrTWIMEApply)
	}
	if o.LeavesQty != int64(r.OrderQty) {
		return fmt.Errorf("%w: mass cancellation quantity differs from remainder", ErrTWIMEApply)
	}
	var order uint64
	if o.ClientOrderID != "" {
		var err error
		order, err = parseTWIMEClOrdID(o.ClientOrderID)
		if err != nil {
			return fmt.Errorf("%w: invalid mass cancellation target", ErrTWIMEApply)
		}
	}
	c.twimeRequestsMu.Lock()
	defer c.twimeRequestsMu.Unlock()
	// An explicit request ID is unambiguous. For an order or null ID
	// only a unique outstanding request in scope can own this count.
	var request uint64
	kind := c.twimeOrders[r.OrderID].securityType
	if r.Flags.Has(twime.FlagMultiLeg) {
		kind = twime.SecurityTypeMultileg
	}
	if !r.Unsolicited() && r.ClOrdID != order {
		p := c.twimeIntents[r.ClOrdID]
		if p.includesMassTarget(o, r.TradingSessionID, kind) {
			request = r.ClOrdID
		}
	} else {
		for id, p := range c.twimeIntents {
			if !p.includesMassTarget(o, r.TradingSessionID, kind) {
				continue
			}
			if request != 0 {
				return fmt.Errorf("%w: ambiguous mass cancellation", ErrTWIMEApply)
			}
			request = id
		}
	}
	if (request == 0 && !r.Unsolicited()) || !r.MatchesMassCancel(request, order) {
		return fmt.Errorf("%w: invalid mass cancellation", ErrTWIMEApply)
	}
	if request != 0 {
		reply.id = request
		reply.pending = c.twimeIntents[request]
	}
	return c.validateCancelTargetLocked(r)
}

func (p *twimePending) includesMassTarget(o *types.OrderInfo, session int32, kind twime.SecurityType) bool {
	if !p.authorized || p.kind != twimeReqMassCancel || o == nil || !p.matchesSession(session) ||
		(p.securityID != twime.NullInt32 && p.securityID != o.SecurityID) ||
		(p.side != "" && p.side != o.Side) ||
		(!strings.HasSuffix(p.account, "%%%") && (o.Account == "" || p.account != o.Account)) {
		return false
	}
	// A bare SecurityID says nothing about the product. Only an unfiltered
	// request can include an order whose product was never confirmed.
	const all = twime.SecurityTypeFuture | twime.SecurityTypeOption | twime.SecurityTypeMultileg
	return p.securityType == all || p.securityType&kind != 0
}

func (c *Client) validateCancelLocked(r twime.OrderCancelResponse, p twimePending, settled bool) error {
	if !validOrderID(r.OrderID) || r.OrderQty == twime.NullUint32 || r.ClOrdID == 0 || settled {
		return fmt.Errorf("%w: invalid cancel identity or quantity", ErrTWIMEApply)
	}
	o := c.openOrders[r.OrderID]
	if p.kind != 0 && (p.orderID != r.OrderID || !p.matchesSession(r.TradingSessionID) ||
		(o != nil && p.securityID != o.SecurityID) || (p.kind != twimeReqCancel && p.kind != twimeReqReplace)) {
		return fmt.Errorf("%w: cancel response does not match request", ErrTWIMEApply)
	}
	if p.kind == twimeReqReplace && (c.clOrdToOrder[clOrdKey(r.ClOrdID)] != 0 || p.mode != twime.ReplaceModeFixStyleReplace || !r.AddressedCancel() ||
		!c.twimeOrders[r.OrderID].canSetTotal(o) || p.qty > o.CumQty || int64(r.OrderQty) != o.LeavesQty || r.ClOrdLinkID != o.ClOrdLinkID) {
		return fmt.Errorf("%w: cancel does not confirm total replacement", ErrTWIMEApply)
	}
	return c.validateCancelTargetLocked(r)
}

func (c *Client) validateCancelTargetLocked(r twime.OrderCancelResponse) error {
	o := c.openOrders[r.OrderID]
	state := c.twimeOrders[r.OrderID]
	if state.hasSuccessor() || o != nil && (o.Status == types.OrdStatusCanceled || o.TradingSessionID != r.TradingSessionID ||
		(state.quantityKnown && int64(r.OrderQty) > o.Quantity-o.CumQty) ||
		(o.ClOrdLinkID != 0 && r.ClOrdLinkID != 0 && r.ClOrdLinkID != twime.NullInt32 && o.ClOrdLinkID != r.ClOrdLinkID)) {
		return fmt.Errorf("%w: cancel response does not match target", ErrTWIMEApply)
	}
	return nil
}

// Only addressed cancellations carry the removed quantity on OrderInfo.
func (c *Client) canceledQtyLocked(o *types.OrderInfo) int64 {
	if o.Status != types.OrdStatusCanceled {
		return 0
	}
	if o.TWIMECancelID != 0 {
		return int64(o.TWIMECancelQty)
	}
	return int64(c.twimeOrderCancels[o.OrderID].OrderQty)
}

func (c *Client) validateReplaceLocked(r twime.OrderReplaceResponse, p *twimePending) error {
	if p.kind != twimeReqReplace || p.orderID != r.PrevOrderID || !validReplacement(r) ||
		r.Price != p.price || r.ClOrdLinkID != p.linkID {
		return fmt.Errorf("%w: replacement does not match request", ErrTWIMEApply)
	}
	early := c.openOrders[r.OrderID]
	if err := c.validateSuccessorLocked(clOrdKey(r.ClOrdID), r.OrderID, r.TradingSessionID, early, p); err != nil {
		return err
	}
	if p.qty > 0 && int64(r.OrderQty) > p.qty {
		return fmt.Errorf("%w: excessive replacement quantity", ErrTWIMEApply)
	}
	if early != nil && early.Status == types.OrdStatusCanceled {
		// 7018 can predate a fill but must cover the later cancellation.
		if c.canceledQtyLocked(early) > int64(r.OrderQty) {
			return fmt.Errorf("%w: replacement conflicts with successor cancellation", ErrTWIMEApply)
		}
	}
	return nil
}

// Either an execution or the replacement response can bind the successor first.
func (c *Client) validateSuccessorLocked(key string, order int64, session int32, early *types.OrderInfo, p *twimePending) error {
	if order == p.orderID || !p.matchesSession(session) {
		return fmt.Errorf("%w: invalid replacement successor", ErrTWIMEApply)
	}
	bound := c.clOrdToOrder[key]
	if bound != 0 || early != nil {
		if bound != order || early == nil || !c.twimeOrders[order].awaitingReplace || early.ClientOrderID != key ||
			early.TradingSessionID != session || early.SecurityID != p.securityID || early.ClOrdLinkID != p.linkID ||
			(p.side != "" && early.Side != p.side) {
			return fmt.Errorf("%w: conflicting replacement successor", ErrTWIMEApply)
		}
		p.side = early.Side
	}
	old := c.openOrders[p.orderID]
	state := c.twimeOrders[p.orderID]
	if state.awaitingReplace || state.successor != 0 || (state.pendingSuccessor != 0 && state.pendingSuccessor != order) {
		return fmt.Errorf("%w: competing replacement successor", ErrTWIMEApply)
	}
	if old != nil && (old.LeavesQty <= 0 || old.SecurityID != p.securityID || old.TradingSessionID != session ||
		(old.Side != "" && p.side != "" && old.Side != p.side) || state.unpriced != 0) {
		return fmt.Errorf("%w: invalid replacement target", ErrTWIMEApply)
	}
	// Normalize only the reply's copy. A fill can arrive after the write,
	// and a refused owner acknowledgement must replay the original target.
	switch p.mode {
	case twime.ReplaceModeDontChangeOrderQty:
		if old != nil && state.quantityKnown {
			p.qty = old.LeavesQty
		}
	case twime.ReplaceModeFixStyleReplace:
		if !state.canSetTotal(old) || p.qty <= old.CumQty {
			return fmt.Errorf("%w: no remaining replacement target", ErrTWIMEApply)
		}
		p.qty -= old.CumQty
	}
	if early != nil && p.qty > 0 && c.successorVolumeLocked(early) > p.qty {
		return fmt.Errorf("%w: executions exceed replacement quantity", ErrTWIMEApply)
	}
	return nil
}

func (c *Client) successorVolumeLocked(o *types.OrderInfo) int64 {
	if o.Status == types.OrdStatusCanceled {
		return o.CumQty + c.canceledQtyLocked(o)
	}
	return o.CumQty + o.LeavesQty
}

// An external predecessor may still be absent when its successor trades.
func (c *Client) matchesPendingSuccessorLocked(state twimeOrderState, security, session int32, side types.Side) bool {
	next := c.openOrders[state.pendingSuccessor]
	return next != nil && next.SecurityID == security && next.TradingSessionID == session && next.Side == side
}

// A trade anywhere in the confirmed chain can reduce the pending successor's
// limit. Check the projected cumulative and remaining quantities before Apply.
func (l *twimeLeg) validatePredecessorFillLocked(orderID int64, state twimeOrderState, cum, left int64) error {
	c := l.c
	next := c.openOrders[state.pendingSuccessor]
	if next == nil || !c.twimeOrders[state.pendingSuccessor].awaitingReplace {
		return fmt.Errorf("%w: missing successor binding", ErrTWIMEApply)
	}
	id, err := parseTWIMEClOrdID(next.ClientOrderID)
	if err != nil {
		return fmt.Errorf("%w: missing successor binding", ErrTWIMEApply)
	}
	p, _ := l.responseTerms(id)
	if p.kind != twimeReqReplace || p.orderID != orderID {
		return fmt.Errorf("%w: missing replacement terms", ErrTWIMEApply)
	}
	switch p.mode {
	case twime.ReplaceModeFixStyleReplace:
		left = p.qty - cum
	case twime.ReplaceModeDontChangeOrderQty:
		if !state.quantityKnown {
			return nil
		}
	default:
		return nil
	}
	if c.successorVolumeLocked(next) > left {
		return fmt.Errorf("%w: predecessor execution exceeds replacement quantity", ErrTWIMEApply)
	}
	return nil
}

func (l *twimeLeg) validateFill(a *TWIMEApplication, reply *twimeReply) error {
	fill := &reply.fill
	key, value := fill.key, fill.value
	side := sideFromTWIME(value.side)
	if !validOrderID(key.order) || !validOrderID(key.match) || !validTWIMEID(key.security) || !validTWIMEID(key.session) ||
		value.qty == 0 || value.qty == twime.NullUint32 || value.left == twime.NullUint32 || side == "" {
		return fmt.Errorf("%w: invalid execution key, quantity or side", ErrTWIMEApply)
	}

	c := l.c
	c.openOrdersMu.RLock()
	defer c.openOrdersMu.RUnlock()
	if prev, ok := c.twimeFills[key]; ok {
		if prev != value {
			c.fillConflict.Store(true)
			return fmt.Errorf("%w: conflicting execution", ErrTWIMEApply)
		}
		a.Duplicate = true
		return nil
	}
	if !validTWIMEPrice(value.price) || !validTWIMEReportedPrice(value.legPrice) {
		return fmt.Errorf("%w: invalid execution price", ErrTWIMEApply)
	}
	qty, left := int64(value.qty), int64(value.left)
	if _, canceled := c.twimeCancels[value.client]; canceled {
		return fmt.Errorf("%w: execution uses cancel ID", ErrTWIMEApply)
	}
	o := c.openOrders[key.order]
	state := c.twimeOrders[key.order]
	if state.pendingSuccessor != 0 && !c.matchesPendingSuccessorLocked(state, key.security, key.session, side) {
		return fmt.Errorf("%w: execution conflicts with pending successor", ErrTWIMEApply)
	}
	// Recover the request for validation only. Keep the original execution
	// unchanged for the application owner, replay and TWIMEExecution.
	if o != nil && state.awaitingReplace && (value.client == 0 || value.client == twime.NullUint64) {
		id, err := parseTWIMEClOrdID(o.ClientOrderID)
		if err != nil {
			return fmt.Errorf("%w: missing successor binding", ErrTWIMEApply)
		}
		reply.id = id
	}
	p, settled := l.responseTerms(reply.id)
	if state.awaitingReplace && p.kind != twimeReqReplace {
		return fmt.Errorf("%w: missing replacement terms", ErrTWIMEApply)
	}
	client := ""
	if reply.id != 0 && reply.id != twime.NullUint64 {
		client = clOrdKey(reply.id)
		bound := c.clOrdToOrder[client]
		if (bound != 0 && bound != key.order) || (settled && bound == 0) {
			return fmt.Errorf("%w: execution conflicts with client ID", ErrTWIMEApply)
		}
	}
	if p.kind == twimeReqReplace {
		if p.side == "" {
			p.side = side
		}
		if err := c.validateSuccessorLocked(client, key.order, key.session, o, &p); err != nil {
			return err
		}
	}
	if p.kind != 0 && ((p.kind != twimeReqNew && p.kind != twimeReqReplace) ||
		p.securityID != key.security || p.side != side || !p.matchesSession(key.session) ||
		p.linkID != value.link || ((p.kind == twimeReqNew || p.qty > 0) && qty+left > p.qty)) {
		return fmt.Errorf("%w: execution does not match pending order", ErrTWIMEApply)
	}
	reply.pending = p
	fill.symbol, fill.alias = p.symbol, p.alias
	if o != nil {
		if state.sideRoot != 0 || (o.Side == "" && !state.unboundPredecessor(o)) {
			// Learning the side from a different order does not establish
			// this successor's link, including a zero ClOrdLinkID.
			id, err := parseTWIMEClOrdID(o.ClientOrderID)
			r, ok := c.twimeReplacements[id]
			if err != nil || !ok || r.OrderID != key.order || r.TradingSessionID != key.session || r.ClOrdLinkID != value.link {
				return fmt.Errorf("%w: execution cannot establish replacement side", ErrTWIMEApply)
			}
		}
		if (o.Side != "" && o.Side != side) || o.SecurityID != key.security || o.TradingSessionID != key.session ||
			(client != "" && o.ClientOrderID != "" && client != o.ClientOrderID) ||
			(o.ClOrdLinkID != 0 && o.ClOrdLinkID != value.link) || (p.kind != 0 && p.symbol != o.Symbol) {
			return fmt.Errorf("%w: execution does not match order", ErrTWIMEApply)
		}
		if o.Status == types.OrdStatusCanceled {
			left = max(left, c.canceledQtyLocked(o))
		}
		if o.CumQty > math.MaxInt64-qty-left {
			return fmt.Errorf("%w: order quantity overflow", ErrTWIMEApply)
		}
		reported := o.CumQty - state.unpriced
		if (state.quantityKnown && reported+qty+left > o.Quantity) ||
			(p.kind == twimeReqReplace && p.qty > 0 && reported+qty+left > p.qty) {
			return fmt.Errorf("%w: execution exceeds order quantity", ErrTWIMEApply)
		}
		fill.symbol, fill.alias = o.Symbol, state.alias
		total := max(o.Quantity, reported+qty+left)
		cum := max(o.CumQty, reported+qty)
		for state.successor != 0 {
			next := c.openOrders[state.successor]
			if next.Side != "" && next.Side != side {
				return fmt.Errorf("%w: execution conflicts with successor side", ErrTWIMEApply)
			}
			growth := state.successorGrowth(total, next.Quantity, qty)
			state = c.twimeOrders[state.successor]
			priced := next.CumQty - state.unpriced
			if next.Quantity > math.MaxInt64-growth || priced > math.MaxInt64-qty ||
				(state.quantityKnown && qty-growth > next.Quantity-priced-c.canceledQtyLocked(next)) {
				return fmt.Errorf("%w: execution exceeds successor quantity", ErrTWIMEApply)
			}
			total = max(next.Quantity+growth, priced+qty)
			cum = max(next.CumQty+growth, priced+qty)
			left = min(next.LeavesQty, total-cum)
			o = next
		}
		if state.pendingSuccessor != 0 {
			if err := l.validatePredecessorFillLocked(o.OrderID, state, cum, left); err != nil {
				return err
			}
		}
	}
	c.simbaMu.Lock()
	defer c.simbaMu.Unlock()
	if fill.symbol == "" {
		c.freezePositionKeyLocked(key.security)
		fill.symbol = c.securityIDToSymbol[key.security].symbol
	}
	if fill.symbol == "" {
		return fmt.Errorf("%w: unknown execution instrument", ErrTWIMEApply)
	}
	names := c.fillPositionNamesLocked(fill)
	c.positions.mu.Lock()
	defer c.positions.mu.Unlock()
	if !c.positions.canFillLocked(names.symbol, side, qty) {
		return fmt.Errorf("%w: position overflow", ErrTWIMEApply)
	}
	return nil
}

// Unnumbered rejects do not participate in the application cursor.
func (l *twimeLeg) handleReject(f twime.Frame) {
	switch f.Template() {
	case twime.TemplateBusinessMessageReject:
		if r, err := f.BusinessMessageReject(); err == nil {
			l.onReject(r.ClOrdID, moex.NewError(moex.TransportTWIME, moex.ErrorKindExchange, strconv.Itoa(int(r.OrdRejReason)),
				fmt.Sprintf("forts: TWIME BusinessMessageReject OrdRejReason=%d", r.OrdRejReason),
				&types.TWIMEBusinessReject{ClOrdID: r.ClOrdID, Timestamp: r.Timestamp, OrdRejReason: r.OrdRejReason}))
		}
	case twime.TemplateSessionReject:
		if r, err := f.SessionReject(); err == nil {
			kind := moex.ErrorKindInvalidRequest
			if r.Reason == twime.SessionRejectSystemIsUnavailable {
				kind = moex.ErrorKindExchange
			}
			l.onReject(r.ClOrdID, moex.NewError(moex.TransportTWIME, kind, strconv.Itoa(int(r.Reason)),
				fmt.Sprintf("forts: TWIME SessionReject %s (field tag %d)", r.Reason, r.RefTagID), nil))
		}
	case twime.TemplateFloodReject:
		if r, err := f.FloodReject(); err == nil {
			l.onReject(r.ClOrdID, moex.NewError(moex.TransportTWIME, moex.ErrorKindRateLimit, "FloodReject",
				fmt.Sprintf("forts: TWIME FloodReject: %d messages in the last second, penalty %v", r.QueueSize, r.Penalty()), nil))
		}
	}
}

func twimeMs(ts uint64) int64 {
	if ts == twime.NullTimestamp {
		return 0
	}
	return int64(ts / 1_000_000)
}

// openOrders also retains terminal orders for replay. Index the same objects
// with remaining quantity so mass cancellation never scans the full history.
func (c *Client) storeTWIMEOrderLocked(o *types.OrderInfo) {
	c.openOrders[o.OrderID] = o
	if o.LeavesQty > 0 {
		c.workingTWIME[o.OrderID] = o
	} else {
		delete(c.workingTWIME, o.OrderID)
	}
}

func (l *twimeLeg) onNewOrder(r twime.NewOrderSingleResponse, p twimePending) {
	key := clOrdKey(r.ClOrdID)
	symbol := p.symbol
	if symbol == "" {
		symbol = l.c.symbolFor(r.SecurityID)
	}
	info := &types.OrderInfo{
		OrderID:        r.OrderID,
		ClientOrderID:  key,
		Symbol:         symbol,
		Side:           sideFromTWIME(r.Side),
		Price:          decimalFromSIMBAMantissa(r.Price),
		Quantity:       p.qty,
		LeavesQty:      int64(r.OrderQty),
		Account:        p.account,
		TransactTimeMs: twimeMs(r.Timestamp),
	}
	info.SecurityID = r.SecurityID
	info.TradingSessionID = r.TradingSessionID
	if r.ClOrdLinkID != twime.NullInt32 {
		info.ClOrdLinkID = r.ClOrdLinkID
	}
	if info.Quantity < info.LeavesQty {
		info.Quantity = info.LeavesQty
	}
	info.CumQty = info.Quantity - info.LeavesQty
	if info.LeavesQty > 0 {
		info.Status = types.OrdStatusNew
	} else {
		info.Status = types.OrdStatusFilled
	}
	l.c.openOrdersMu.Lock()
	// Подтверждение и первый отчёт об исполнении могут приходить в любом
	// порядке. В CumQty учитываем их пересечение ровно один раз.
	state := l.c.twimeOrders[r.OrderID]
	if p.kind == twimeReqNew {
		state.quantityKnown, state.cumKnown, state.alias = true, true, p.alias
		if state.securityType == 0 {
			state.securityType = p.securityType
		}
	}
	if r.Flags.Has(twime.FlagMultiLeg) {
		state.securityType = twime.SecurityTypeMultileg
	}
	var reported int64
	var successors []types.OrderInfo
	if prev := l.c.openOrders[r.OrderID]; prev != nil && prev.TradingSessionID == r.TradingSessionID && prev.SecurityID == r.SecurityID {
		if state.unboundPredecessor(prev) {
			successors = l.c.bindTWIMESideLocked(state.successor, 0, info.Side)
		}
		reported = prev.CumQty - state.unpriced
		if prev.Account != "" {
			info.Account = prev.Account
		}
		if prev.Symbol != "" {
			info.Symbol = prev.Symbol
		}
		info.AvgPx = prev.AvgPx
		info.Quantity = max(info.Quantity, prev.Quantity)
		info.CumQty = max(info.CumQty, prev.CumQty)
		info.LeavesQty = info.Quantity - info.CumQty
		// A late ACK can predate an execution. Preserve any gap between
		// the observed remainder and the fills reported so far.
		if state.quantityKnown {
			info.LeavesQty = min(info.LeavesQty, prev.LeavesQty)
		}
		if prev.Status == types.OrdStatusCanceled {
			info.Status = prev.Status
			info.LeavesQty = 0
			info.TWIMECancelID, info.TWIMECancelQty = prev.TWIMECancelID, prev.TWIMECancelQty
			info.RejectReasonText = prev.RejectReasonText
			info.TransactTimeMs = prev.TransactTimeMs
		}
	}
	state.unpriced = max(0, info.CumQty-reported)
	if state.successor != 0 && state.quantityKnown {
		// An execution may have answered CreateOrder before the original
		// acknowledgement revealed another match. Only a fill can close it.
		state.replacedLeaves = min(state.replacedLeaves, int64(r.OrderQty))
		if !state.completePredecessor(info) {
			for id := state.successor; id != 0; {
				next := l.c.twimeOrders[id]
				next.cumKnown = false
				l.c.twimeOrders[id] = next
				id = next.successor
			}
		}
	}
	l.c.twimeOrders[r.OrderID] = state
	if info.Status != types.OrdStatusCanceled {
		if info.LeavesQty == 0 {
			info.Status = types.OrdStatusFilled
		} else if info.CumQty > 0 {
			info.Status = types.OrdStatusPartiallyFilled
		}
	}
	l.c.storeTWIMEOrderLocked(info)
	l.c.clOrdToOrder[key] = r.OrderID
	l.finishRequest(r.ClOrdID)
	snapshot := *info
	l.c.openOrdersMu.Unlock()
	if p.kind == twimeReqNew {
		l.orderCorrelator.Resolve(key, orderCopy(&snapshot), nil)
	}
	l.c.fanOutOrder(&snapshot)
	for i := range successors {
		l.c.fanOutOrder(&successors[i])
	}
}

// Bind [first, stop) when a late acknowledgement or execution first
// establishes the side of an external chain. Publish only after commit.
func (c *Client) bindTWIMESideLocked(first, stop int64, side types.Side) []types.OrderInfo {
	var updates []types.OrderInfo
	for id := first; id != stop; id = c.twimeOrders[id].successor {
		o := c.openOrders[id]
		o.Side = side
		updates = append(updates, *o)
	}
	return updates
}

type twimeFillKey struct {
	order, match      int64
	session, security int32
}
type twimeFillValue struct {
	client          uint64
	price, legPrice int64
	qty, left       uint32
	link            int32
	template        uint16
	side            twime.Side
}

type twimeFill struct {
	key           twimeFillKey
	value         twimeFillValue
	timestamp     uint64
	symbol, alias string
}

// Keep the original order identity for replay. Only a confirmed alias
// of the same SecurityID can redirect its fills to a different position.
// Caller holds simbaMu through the position check or commit.
func (c *Client) fillPositionNamesLocked(fill *twimeFill) securityNames {
	names := c.securityIDToSymbol[fill.key.security]
	if names.alias != "" && names.matches(fill.symbol) {
		return names
	}
	// Either order can fill before the directory order's ACK or after
	// its caller timed out. Do not rely on CreateOrder publishing first.
	id := fill.key.security
	if source := c.trading.futures.Load(); source != nil && names.alias == "" && names.symbol != "" &&
		(names.symbol == fill.symbol || names.symbol == fill.alias) {
		confirmed, generation, ok := source.positionNames(fill.key.session, id, fill.symbol)
		if ok && confirmed.alias == names.symbol && source.current(id, generation) &&
			c.futureMatchesLocked(source, confirmed.symbol, confirmed.alias, id, 0, true) {
			return confirmed
		}
	}
	if fill.alias != "" && names.symbol == fill.alias {
		return names
	}
	return securityNames{symbol: fill.symbol}
}

func singleFill(r twime.ExecutionSingleReport) twimeFill {
	return twimeFill{
		key: twimeFillKey{r.OrderID, r.TrdMatchID, r.TradingSessionID, r.SecurityID},
		value: twimeFillValue{client: r.ClOrdID, link: r.ClOrdLinkID, price: r.LastPx, qty: r.LastQty,
			left: r.OrderQty, side: r.Side, template: twime.TemplateExecutionSingleReport},
		timestamp: r.Timestamp,
	}
}

func applicationFill(a *twime.Application) twimeFill {
	switch a.TemplateID {
	case twime.TemplateExecutionSingleReport:
		return singleFill(a.Execution)
	case twime.TemplateExecutionMultilegReport:
		r := &a.Multileg
		return twimeFill{
			key: twimeFillKey{r.OrderID, r.TrdMatchID, r.TradingSessionID, r.SecurityID},
			value: twimeFillValue{client: r.ClOrdID, link: r.ClOrdLinkID, price: r.LastPx, legPrice: r.LegPrice,
				qty: r.LastQty, left: r.OrderQty, side: r.Side, template: twime.TemplateExecutionMultilegReport},
			timestamp: r.Timestamp,
		}
	default:
		return twimeFill{}
	}
}

// TWIMEFillConflict requires external reconciliation even after successful
// replay. Only cancellations are allowed on a recovered connection.
func (c *Client) TWIMEFillConflict() bool { return c.fillConflict.Load() }

func (l *twimeLeg) onFill(fill *twimeFill, pending twimePending) error {
	key, value := fill.key, fill.value
	orderID, clOrdID := key.order, value.client
	px := decimalFromSIMBAMantissa(value.price)
	qty := int64(value.qty)
	symbol := fill.symbol
	l.c.openOrdersMu.Lock()
	// Either the binding or the initial position can change during Apply.
	// Resolve and commit together before recording any other local effect.
	l.c.simbaMu.Lock()
	names := l.c.fillPositionNamesLocked(fill)
	if !l.c.positions.tryApplyFill(names.symbol, sideFromTWIME(value.side), qty, px, twimeMs(fill.timestamp)) {
		l.c.simbaMu.Unlock()
		l.c.openOrdersMu.Unlock()
		l.correlationFailure(clOrdKey(clOrdID))
		return fmt.Errorf("%w: cannot apply execution to position", ErrTWIMEApply)
	}
	if names.alias != "" && l.c.securityIDToSymbol[key.security] != names {
		l.c.bindSecurityLocked(key.security, names)
	}
	l.c.simbaMu.Unlock()
	if l.c.twimeFills == nil {
		l.c.twimeFills = make(map[twimeFillKey]twimeFillValue)
	}
	l.c.twimeFills[key] = value
	info, ok := l.c.openOrders[orderID]
	if !ok {
		info = &types.OrderInfo{OrderID: orderID, Symbol: symbol, Side: sideFromTWIME(value.side)}
	}
	state := l.c.twimeOrders[orderID]
	var predecessors []types.OrderInfo
	if (pending.kind == twimeReqNew && !state.quantityKnown) || (pending.kind == twimeReqReplace && !ok) {
		info.Account, info.Price, info.Quantity = pending.account, decimalFromSIMBAMantissa(pending.price), pending.qty
		state.awaitingReplace = pending.kind == twimeReqReplace
		state.cumKnown = pending.kind == twimeReqNew
		state.quantityKnown = state.cumKnown || pending.qty > 0
		state.alias, state.securityType = pending.alias, pending.securityType
		if state.awaitingReplace {
			previous := l.c.twimeOrders[pending.orderID]
			if old := l.c.openOrders[pending.orderID]; old != nil && old.Side == "" && previous.sideRoot != 0 {
				predecessors = l.c.bindTWIMESideLocked(previous.sideRoot, 0, info.Side)
			}
			previous.pendingSuccessor = orderID
			l.c.twimeOrders[pending.orderID] = previous
		}
	}
	if value.template == twime.TemplateExecutionMultilegReport {
		state.securityType = twime.SecurityTypeMultileg
	}
	if info.Side == "" {
		info.Side = sideFromTWIME(value.side)
		if state.sideRoot != 0 {
			predecessors = l.c.bindTWIMESideLocked(state.sideRoot, orderID, info.Side)
		}
	}
	if info.ClientOrderID == "" && clOrdID != 0 && clOrdID != twime.NullUint64 {
		info.ClientOrderID = clOrdKey(clOrdID)
		l.c.clOrdToOrder[info.ClientOrderID] = orderID
	}
	info.SecurityID = key.security
	info.TradingSessionID = key.session
	if value.link != twime.NullInt32 {
		info.ClOrdLinkID = value.link
	}
	unpriced := state.unpriced
	state.priceFill(info, qty, px, 0)
	if state.successor != 0 {
		state.replacedLeaves = min(state.replacedLeaves, int64(value.left))
	}
	l.c.twimeOrders[orderID] = state
	if unpriced == 0 {
		info.LeavesQty = int64(value.left)
	} else {
		info.LeavesQty = min(info.LeavesQty, int64(value.left))
	}
	if info.Quantity < info.CumQty+info.LeavesQty {
		info.Quantity = info.CumQty + info.LeavesQty
	}
	setTWIMEFillStatus(info)
	info.TransactTimeMs = twimeMs(fill.timestamp)
	l.c.storeTWIMEOrderLocked(info)
	var successors []types.OrderInfo
	if state.successor != 0 {
		successors = l.c.applySuccessorFillLocked(info, state, qty, px)
	}
	// A first execution may still need the original terms for a late ACK.
	if pending.kind == 0 {
		l.finishRequest(clOrdID)
	}
	snapshot := *info
	l.c.openOrdersMu.Unlock()

	if pending.kind == twimeReqNew {
		// A fill can precede NewOrderSingleResponse; whichever comes first
		// answers CreateOrder.
		l.orderCorrelator.Resolve(clOrdKey(clOrdID), orderCopy(&snapshot), nil)
	}
	for i := range predecessors {
		l.c.fanOutOrder(&predecessors[i])
	}
	l.c.fanOutOrder(&snapshot)
	for i := range successors {
		l.c.fanOutOrder(&successors[i])
	}
	return nil
}

func setTWIMEFillStatus(o *types.OrderInfo) {
	if o.Status == types.OrdStatusCanceled {
		o.LeavesQty = 0
	} else if o.LeavesQty == 0 {
		o.Status = types.OrdStatusFilled
	} else {
		o.Status = types.OrdStatusPartiallyFilled
	}
}

// Only the part charged against the existing total can price a match
// already reflected in an acknowledgement.
func (s *twimeOrderState) priceFill(o *types.OrderInfo, qty int64, px decimal.Decimal, growth int64) {
	reported := o.CumQty - s.unpriced
	o.AvgPx = averageFillPrice(o.AvgPx, reported, px, qty)
	s.unpriced = max(0, s.unpriced-(qty-growth))
	o.CumQty = reported + qty + s.unpriced
}

// The position and match key belong to the original execution. Propagate
// only its cumulative effect, never the predecessor's reported remainder.
func (c *Client) applySuccessorFillLocked(prev *types.OrderInfo, state twimeOrderState, qty int64, px decimal.Decimal) []types.OrderInfo {
	var updates []types.OrderInfo
	for state.successor != 0 {
		next := c.openOrders[state.successor]
		growth := state.successorGrowth(prev.Quantity, next.Quantity, qty)
		complete := state.completePredecessor(prev)
		state = c.twimeOrders[state.successor]
		state.cumKnown = complete
		state.priceFill(next, qty, px, growth)
		next.Side = prev.Side
		next.Quantity = max(next.Quantity+growth, next.CumQty)
		next.LeavesQty = min(next.LeavesQty, next.Quantity-next.CumQty)
		setTWIMEFillStatus(next)
		c.twimeOrders[next.OrderID] = state
		c.storeTWIMEOrderLocked(next)
		updates = append(updates, *next)
		prev = next
	}
	return updates
}

func averageFillPrice(avg decimal.Decimal, reported int64, px decimal.Decimal, qty int64) decimal.Decimal {
	return avg.Mul(decimal.NewFromInt(reported)).Add(px.Mul(decimal.NewFromInt(qty))).Div(decimal.NewFromInt(reported + qty))
}

func (l *twimeLeg) onCancel(r twime.OrderCancelResponse, reply *twimeReply) {
	p := reply.pending
	var key string
	if !r.Unsolicited() && !r.Flags.Has(twime.FlagMassCancel) {
		key = clOrdKey(r.ClOrdID)
	}
	l.c.openOrdersMu.Lock()
	info, ok := l.c.openOrders[r.OrderID]
	if !ok {
		info = &types.OrderInfo{OrderID: r.OrderID}
		if p.kind == twimeReqCancel {
			info.SecurityID, info.Symbol, info.Side, info.Account = p.securityID, p.symbol, p.side, p.account
		}
	}
	info.TradingSessionID = r.TradingSessionID
	if r.ClOrdLinkID != 0 && r.ClOrdLinkID != twime.NullInt32 {
		info.ClOrdLinkID = r.ClOrdLinkID
	}
	info.LeavesQty = 0
	if info.Quantity < info.CumQty+int64(r.OrderQty) {
		info.Quantity = info.CumQty + int64(r.OrderQty)
	}
	info.Status = types.OrdStatusCanceled
	info.TransactTimeMs = twimeMs(r.Timestamp)
	if r.Flags.Has(twime.FlagCOD) {
		info.RejectReasonText = "cancel-on-disconnect"
	} else if r.Flags.Has(twime.FlagDueToCrossCancel) {
		info.RejectReasonText = "cross-trade cancel"
	}
	if key != "" {
		if l.c.twimeCancels == nil {
			l.c.twimeCancels = make(map[uint64]cancelAck)
		}
		l.c.twimeCancels[r.ClOrdID] = cancelAck{OrderCancelResponse: r}
		info.TWIMECancelID = r.ClOrdID
		info.TWIMECancelQty = r.OrderQty
	} else {
		if l.c.twimeOrderCancels == nil {
			l.c.twimeOrderCancels = make(map[int64]orderCancelAck)
		}
		ack := orderCancelAck{OrderCancelResponse: r}
		if p.kind == twimeReqMassCancel {
			ack.request = reply.id
		}
		l.c.twimeOrderCancels[r.OrderID] = ack
		info.TWIMECancelID = 0
		info.TWIMECancelQty = 0
	}
	l.c.storeTWIMEOrderLocked(info)
	if key != "" {
		l.finishRequest(r.ClOrdID)
	} else if p.kind == twimeReqMassCancel {
		l.c.twimeRequestsMu.Lock()
		mass := l.c.twimeIntents[reply.id]
		mass.affected++
		l.c.twimeIntents[reply.id] = mass
		l.c.twimeRequestsMu.Unlock()
	}
	snapshot := *info
	l.c.openOrdersMu.Unlock()

	if p.kind == twimeReqCancel {
		l.cancelCorrelator.Resolve(key, orderCopy(&snapshot), nil)
	} else if p.kind == twimeReqReplace {
		l.orderCorrelator.Resolve(key, orderCopy(&snapshot), nil)
	}
	l.c.fanOutOrder(&snapshot)
}

type replacementAck = twime.OrderReplaceResponse

// Некоррелированное сообщение требует сверки, исход запроса неизвестен.
func (l *twimeLeg) correlationFailure(key string) {
	l.c.fillConflict.Store(true)
	if l.orderCorrelator == nil {
		return
	}
	err := moex.NewError(moex.TransportTWIME, moex.ErrorKindProtocol, "", "forts: TWIME response requires reconciliation", nil)
	l.orderCorrelator.Resolve(key, nil, err)
	l.cancelCorrelator.Resolve(key, nil, err)
	l.massCancelCorrelator.Resolve(key, massCancelResult{}, err)
}

func (l *twimeLeg) onReplace(r twime.OrderReplaceResponse, p twimePending) {
	key := clOrdKey(r.ClOrdID)
	l.c.openOrdersMu.Lock()
	old := l.c.openOrders[r.PrevOrderID]
	qty := p.qty
	if l.c.twimeReplacements == nil {
		l.c.twimeReplacements = make(map[uint64]replacementAck)
	}
	l.c.twimeReplacements[r.ClOrdID] = r
	tracked := old != nil
	newInfo := &types.OrderInfo{
		OrderID:        r.OrderID,
		ClientOrderID:  key,
		Symbol:         p.symbol,
		Side:           p.side,
		Price:          decimalFromSIMBAMantissa(r.Price),
		LeavesQty:      int64(r.OrderQty),
		Account:        p.account,
		TransactTimeMs: twimeMs(r.Timestamp),
		Status:         types.OrdStatusNew,
	}
	newInfo.SecurityID = p.securityID
	newInfo.TradingSessionID = r.TradingSessionID
	if r.ClOrdLinkID != twime.NullInt32 {
		newInfo.ClOrdLinkID = r.ClOrdLinkID
	}
	// A new working quantity cannot repair a gap in earlier executions.
	previous := l.c.twimeOrders[r.PrevOrderID]
	state := twimeOrderState{alias: p.alias, securityType: p.securityType, quantityKnown: qty > 0, cumKnown: previous.canSetTotal(old)}
	if state.securityType == 0 {
		state.securityType = previous.securityType
	}
	if r.Flags.Has(twime.FlagMultiLeg) || previous.securityType == twime.SecurityTypeMultileg {
		state.securityType = twime.SecurityTypeMultileg
	}
	if tracked {
		newInfo.SecurityID = old.SecurityID
		if newInfo.Symbol == "" {
			newInfo.Symbol = old.Symbol
		}
		if newInfo.Side == "" {
			newInfo.Side = old.Side
		}
		if newInfo.Account == "" {
			newInfo.Account = old.Account
		}
		newInfo.CumQty, newInfo.AvgPx = old.CumQty, old.AvgPx
	} else {
		// Retain the terminal identity even when the first execution of
		// an external order arrives after its replacement.
		old = &types.OrderInfo{OrderID: r.PrevOrderID, TradingSessionID: r.TradingSessionID,
			SecurityID: p.securityID, Symbol: p.symbol, Side: p.side, Account: p.account}
		previous.alias = p.alias
	}
	// Keep checking the replacement link, including zero, even when an
	// early execution established the side before this acknowledgement.
	if newInfo.Side == "" || previous.pendingSuccessor != 0 {
		state.sideRoot = previous.sideRoot
		if state.sideRoot == 0 {
			state.sideRoot = old.OrderID
		}
	}
	previous.pendingSuccessor = 0
	previous.successor, previous.replaceMode = r.OrderID, p.mode
	previous.replacedLeaves = old.LeavesQty
	l.c.twimeOrders[r.PrevOrderID] = previous
	old.LeavesQty = 0
	old.Status = types.OrdStatusCanceled
	old.RejectReasonText = "replaced by " + strconv.FormatInt(r.OrderID, 10)
	l.c.storeTWIMEOrderLocked(old)
	oldSnap := *old
	// The position already includes early trades. Join their priced volume
	// to the predecessor once, even if the ACK predates those trades.
	var reported int64
	newInfo.Quantity = newInfo.CumQty + max(qty, newInfo.LeavesQty)
	if early := l.c.openOrders[r.OrderID]; early != nil {
		reported = early.CumQty
		if !state.quantityKnown {
			newInfo.Quantity = max(newInfo.Quantity, newInfo.CumQty+early.Quantity)
		}
		newInfo.AvgPx = averageFillPrice(newInfo.AvgPx, newInfo.CumQty, early.AvgPx, reported)
		newInfo.CumQty += reported
		newInfo.LeavesQty = min(newInfo.LeavesQty, early.LeavesQty)
		if l.c.twimeOrders[r.OrderID].securityType == twime.SecurityTypeMultileg {
			state.securityType = twime.SecurityTypeMultileg
		}
		if early.Status == types.OrdStatusCanceled {
			newInfo.Status = early.Status
			newInfo.TWIMECancelID, newInfo.TWIMECancelQty = early.TWIMECancelID, early.TWIMECancelQty
			newInfo.RejectReasonText, newInfo.TransactTimeMs = early.RejectReasonText, early.TransactTimeMs
		}
	}
	state.unpriced = max(0, qty-int64(r.OrderQty)-reported)
	newInfo.CumQty += state.unpriced
	if newInfo.Status == types.OrdStatusCanceled {
		newInfo.LeavesQty = 0
	} else if newInfo.LeavesQty == 0 {
		newInfo.Status = types.OrdStatusFilled
	} else if reported > 0 || state.unpriced > 0 || (p.mode == twime.ReplaceModeFixStyleReplace && newInfo.CumQty > 0) {
		newInfo.Status = types.OrdStatusPartiallyFilled
	}
	l.c.twimeOrders[r.OrderID] = state
	l.c.storeTWIMEOrderLocked(newInfo)
	l.c.clOrdToOrder[key] = r.OrderID
	l.finishRequest(r.ClOrdID)
	snapshot := *newInfo
	l.c.openOrdersMu.Unlock()

	l.orderCorrelator.Resolve(key, orderCopy(&snapshot), nil)
	if tracked {
		l.c.fanOutOrder(&oldSnap)
	}
	l.c.fanOutOrder(&snapshot)
}

// onReject answers whichever call is waiting on clOrdID with err. For a
// rejected new order the watchers also get a Rejected OrderInfo, matching
// what the FIX leg emits.
func (l *twimeLeg) onReject(clOrdID uint64, err error) {
	key := clOrdKey(clOrdID)
	p, _ := l.responseTerms(clOrdID)
	l.c.openOrdersMu.RLock()
	bound := l.c.clOrdToOrder[key]
	_, canceled := l.c.twimeCancels[clOrdID]
	_, replaced := l.c.twimeReplacements[clOrdID]
	_, summary := l.c.twimeMassSummaries[clOrdID]
	l.c.openOrdersMu.RUnlock()
	if bound != 0 || canceled || replaced || summary || p.affected > 0 {
		l.correlationFailure(key)
		return
	}
	l.finishRequest(clOrdID)
	if p.kind == 0 {
		return
	}
	if response, valid := err.(*moex.Error); valid && p.kind == twimeReqNew {
		if reject, typed := response.Cause.(*types.TWIMEBusinessReject); typed && reject.ClOrdID == clOrdID {
			reject.NewOrder = true
		}
	}
	if !l.orderCorrelator.Resolve(key, nil, err) {
		if !l.cancelCorrelator.Resolve(key, nil, err) {
			l.massCancelCorrelator.Resolve(key, massCancelResult{}, err)
		}
	}
	if p.kind == twimeReqNew {
		l.c.fanOutOrder(&types.OrderInfo{
			ClientOrderID:    key,
			Symbol:           p.symbol,
			Side:             p.side,
			Price:            decimalFromSIMBAMantissa(p.price),
			Quantity:         p.qty,
			Account:          p.account,
			Status:           types.OrdStatusRejected,
			RejectReasonText: err.Error(),
		})
	}
}

// onEmptyBook — main clearing started: the exchange has removed every
// order of the trading session; mirror that locally (the FIX leg would
// see individual Execution Reports, TWIME sends one EmptyBook).
func (l *twimeLeg) onEmptyBook(r twime.EmptyBook) {
	var gone []*types.OrderInfo
	l.c.openOrdersMu.Lock()
	for _, o := range l.c.openOrders {
		// Очистка прошлой сессии может прийти при восстановлении. Без
		// точного совпадения сессии оставляем заявку для сверки.
		if r.TradingSessionID <= 0 || o.TradingSessionID != r.TradingSessionID {
			continue
		}
		if o.Status == types.OrdStatusFilled || o.Status == types.OrdStatusCanceled || o.Status == types.OrdStatusRejected {
			continue
		}
		o.LeavesQty = 0
		delete(l.c.workingTWIME, o.OrderID)
		o.Status = types.OrdStatusCanceled
		o.RejectReasonText = "clearing (EmptyBook)"
		o.TransactTimeMs = twimeMs(r.Timestamp)
		s := *o
		gone = append(gone, &s)
	}
	l.c.openOrdersMu.Unlock()
	l.c.logger.Warn("forts: TWIME EmptyBook — clearing started, open orders dropped",
		moex.Int("trading_session_id", int64(r.TradingSessionID)), moex.Int("orders", int64(len(gone))))
	for _, o := range gone {
		l.c.fanOutOrder(o)
	}
}

// TWIMEState описывает только локальную сессию и её бюджет.
// Connected не гарантирует завершение сверки счёта или допуск к торговле.
type TWIMEState struct {
	Connected, Closing, Recovering bool
	InitialNext, Next              uint64
	// ServerNext retains the highest valid server position after disconnect.
	// Next then identifies the first unconfirmed reply (Applied + 1).
	ServerNext uint64
	// Inclusive progress. Only Applied + 1 is safe for automatic recovery.
	Received, Decoded, Applied uint64
	// Err retains the end reason until a new connection succeeds.
	Err           error
	PendingBudget int
	Penalty       time.Duration
	Waits         uint64
}

// TWIMEState reports current progress or the last retired session.
func (c *Client) TWIMEState() TWIMEState {
	c.twimeMu.Lock()
	defer c.twimeMu.Unlock()
	// SequenceState can wait behind a stalled write during recovery.
	// Keep Close and protective cancellations able to reach the session.
	var l *twimeLeg
	var progress twime.Progress
	var next uint64
	var recovering bool
	for {
		l = c.twimeLeg
		if l == nil {
			return c.twimeLast
		}
		closing := l.closing
		c.twimeMu.Unlock()
		progress, next, recovering = l.sess.SequenceState()
		c.twimeMu.Lock()
		if c.twimeLeg == l && l.closing == closing {
			break
		}
	}
	state := TWIMEState{ServerNext: next, Next: next, Received: progress.Received, Decoded: progress.Decoded, Applied: progress.Applied}
	state.Closing = l.closing
	state.InitialNext = l.sess.InitialNextSeqNo()
	select {
	case <-l.sess.Done():
		return l.retiredState()
	default:
	}
	state.Connected = !l.closing
	state.Recovering = recovering
	p := l.sess.Pacer()
	state.PendingBudget = p.InFlight()
	state.Penalty = p.Penalty()
	state.Waits = p.Waits()
	return state
}

// TWIMEExecution содержит поля конкретного отчёта, а не среднюю цену заявки.
type TWIMEExecution struct {
	ClientID            uint64
	LinkID              int32
	Side                types.Side
	Price               decimal.Decimal
	Quantity, Remaining int64
}

// TWIMEExecution возвращает только уже полученный однозначный отчёт
// по полному ключу. Отсутствие результата не исключает сделку.
func (c *Client) TWIMEExecution(session, security int32, order, match int64) (TWIMEExecution, bool) {
	if session <= 0 || security <= 0 || order <= 0 || match <= 0 {
		return TWIMEExecution{}, false
	}
	c.openOrdersMu.Lock()
	defer c.openOrdersMu.Unlock()
	v, ok := c.twimeFills[twimeFillKey{order, match, session, security}]
	if !ok || c.fillConflict.Load() || v.qty == 0 || (v.side != twime.SideBuy && v.side != twime.SideSell) {
		return TWIMEExecution{}, false
	}
	return TWIMEExecution{ClientID: v.client, LinkID: v.link, Side: sideFromTWIME(v.side), Price: decimalFromSIMBAMantissa(v.price), Quantity: int64(v.qty), Remaining: int64(v.left)}, true
}
