/*
FILE: forts/twime.go

DESCRIPTION:
Order entry over TWIME SPECTRA — the second (and preferred) leg of
TradingClient next to FIX Gate. The public API is identical; underneath
the differences are:

  - Instruments are addressed by numeric SecurityID, not Symbol. The leg
    resolves Symbol -> SecurityID from the Client cache, filling it from
    the SIMBA Instruments feed when configured (MarketData().
    ResolveSecurityID) or from Client.SetSecurityID seeds otherwise.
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
	"sync"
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

	pendingMu sync.Mutex
	pending   map[uint64]twimePending
}

type twimeReqKind uint8

const (
	twimeReqNew twimeReqKind = iota + 1
	twimeReqCancel
	twimeReqReplace
	twimeReqMassCancel
)

type twimePending struct {
	kind               twimeReqKind
	securityID, linkID int32
	symbol             string
	side               types.Side
	account            string
	price              decimal.Decimal
	qty                int64
	orderID            int64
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
	leg := &twimeLeg{c: c, pending: make(map[uint64]twimePending), retired: make(chan struct{}),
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
		SendGuard:          c.twimeGuard,
		Addr:               tc.Addr,
		Credentials:        tc.Credentials,
		KeepaliveInterval:  tc.KeepaliveInterval,
		DialTimeout:        tc.DialTimeout,
		EstablishTimeout:   tc.EstablishTimeout,
		TradingRate:        tc.TradingRate,
		NextSeqNo:          c.twimeNextSeq,
		PreviousServerNext: c.twimeLast.ServerNext,
		MaxRecoverMessages: tc.MaxRecoverMessages,
		Handler:            leg.handleReject,
		Logger:             c.logger,
		Metrics:            c.cfg.Metrics,
	}
	if c.twimeApply == nil {
		cfg.OnApplication = leg.handleApplication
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
		if errors.As(err, &ee) {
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
	fail := moex.NewError(moex.TransportTWIME, moex.ErrorKindNetwork, "", "forts: TWIME session ended before the reply arrived", err)
	l.orderCorrelator.failAll(fail)
	l.cancelCorrelator.failAll(fail)
	l.massCancelCorrelator.failAll(fail)
	l.pendingMu.Lock()
	l.pending = make(map[uint64]twimePending)
	l.pendingMu.Unlock()
	// Publish retirement after all waiter and request metadata cleanup.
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
	err := l.sess.Terminate(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		return nil // socket was closed by Terminate's fallback.
	}
	return err
}

func (l *twimeLeg) notConnected() error {
	return moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: TWIME not connected — call Client.Connect(ctx) before using Trading()", nil)
}

// --- request side --------------------------------------------------------

func (l *twimeLeg) nextClOrdID(requested string) (uint64, error) {
	if requested == "" {
		return l.c.twimeClOrdID.Add(1), nil
	}
	id, err := strconv.ParseUint(requested, 10, 64)
	if err != nil || id == twime.NullUint64 {
		return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", fmt.Sprintf("forts: ClientOrderID %q is not a valid TWIME ClOrdID (decimal uint64)", requested), nil)
	}
	return id, nil
}

func clOrdKey(id uint64) string { return strconv.FormatUint(id, 10) }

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

func (l *twimeLeg) securityID(ctx context.Context, symbol string) (int32, error) {
	if symbol == "" {
		return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: Symbol is required", nil)
	}
	if id, ok := l.c.SecurityIDFor(symbol); ok {
		return id, nil
	}
	if l.c.cfg.SIMBA.InstrumentsGroupA != "" {
		return l.c.market.ResolveSecurityID(ctx, symbol)
	}
	return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", fmt.Sprintf("forts: SecurityID for %q is unknown — seed it with Client.SetSecurityID or configure Config.SIMBA.InstrumentsGroupA", symbol), nil)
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
	return twime.TimestampOf(t.Add(24*time.Hour - time.Second)), nil
}

func (l *twimeLeg) sendErr(err error) error {
	var be *twime.BudgetError
	switch {
	case errors.Is(err, twime.ErrSendRevoked):
		return moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "SendRevoked", "forts: TWIME not sent", err)
	case errors.Is(err, twime.ErrJournalBlocked):
		return moex.NewError(moex.TransportTWIME, moex.ErrorKindProtocol, "JournalBlocked", "forts: TWIME not sent", err)
	case errors.Is(err, twime.ErrBatchTooLarge), errors.As(err, &be):
		return moex.NewError(moex.TransportTWIME, moex.ErrorKindRateLimit, "", "forts: TWIME trading budget", err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	}
	return moex.NewError(moex.TransportTWIME, moex.ErrorKindNetwork, "", "forts: TWIME send", err)
}

func (l *twimeLeg) takePending(id uint64) (twimePending, bool) {
	l.pendingMu.Lock()
	defer l.pendingMu.Unlock()
	p, ok := l.pending[id]
	if ok {
		delete(l.pending, id)
	}
	return p, ok
}

// Managed orders can be replayed after the old leg and its waiters are
// gone. Consuming the terms never releases an uncertain request ID.
func (l *twimeLeg) orderTerms(id uint64, consume bool) (twimePending, bool) {
	if l.c.twimeApply != nil {
		l.c.twimeRequestsMu.Lock()
		p, ok := l.c.twimeIntents[id]
		if consume {
			delete(l.c.twimeIntents, id)
		}
		l.c.twimeRequestsMu.Unlock()
		if ok {
			if consume {
				l.takePending(id)
			}
			return p, true
		}
	}
	if consume {
		return l.takePending(id)
	}
	l.pendingMu.Lock()
	defer l.pendingMu.Unlock()
	p, ok := l.pending[id]
	return p, ok
}

func (l *twimeLeg) createOrder(ctx context.Context, req types.CreateOrderRequest) (*types.OrderInfo, error) {
	if l.c.TWIMEFillConflict() {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "TWIME execution conflict requires reconciliation", nil)
	}
	if req.ClOrdLinkID == twime.NullInt32 {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: reserved TWIME ClOrdLinkID", nil)
	}

	if l.sess == nil {
		return nil, l.notConnected()
	}
	sid, err := l.securityID(ctx, req.Symbol)
	if err != nil {
		return nil, err
	}
	if req.ExpectedSecurityID != 0 && req.ExpectedSecurityID != sid {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: TWIME SecurityID differs from binding", nil)
	}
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
	if req.Quantity > int64(twime.NullUint32-1) {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: Quantity exceeds uint32", nil)
	}
	clOrdID, err := l.nextClOrdID(req.ClientOrderID)
	if err != nil {
		return nil, err
	}
	msg := twime.NewOrderSingle{
		ClOrdID:      clOrdID,
		ExpireDate:   expire,
		Price:        mantissaFromDecimal(req.Price),
		SecurityID:   sid,
		ClOrdLinkID:  req.ClOrdLinkID,
		OrderQty:     uint32(req.Quantity),
		ComplianceID: twime.ComplianceID(l.c.cfg.TWIME.ComplianceID),
		TimeInForce:  tif,
		Side:         side,
		Account:      account,
	}
	return sendTWIMERequest(ctx, l, l.orderCorrelator, clOrdID, msg, twimePending{kind: twimeReqNew, securityID: sid, linkID: req.ClOrdLinkID, symbol: req.Symbol, side: req.Side, account: account, price: req.Price, qty: req.Quantity})
}

// orderByRequest — locate the tracked order for a cancel/modify request.
func (l *twimeLeg) orderByRequest(orderID int64, origClOrdID string) (*types.OrderInfo, int64, error) {
	l.c.openOrdersMu.RLock()
	defer l.c.openOrdersMu.RUnlock()
	if orderID == 0 && origClOrdID != "" {
		id, ok := l.c.clOrdToOrder[origClOrdID]
		if !ok {
			return nil, 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", fmt.Sprintf("forts: OrigClientOrderID %q is not a known order — TWIME cancels by OrderID; pass OrderID for orders placed by another process", origClOrdID), nil)
		}
		orderID = id
	}
	if orderID == 0 {
		return nil, 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: request requires OrderID or OrigClientOrderID", nil)
	}
	if o := l.c.openOrders[orderID]; o != nil {
		snapshot := *o
		return &snapshot, orderID, nil
	}
	return nil, orderID, nil
}

func (l *twimeLeg) cancelOrder(ctx context.Context, req types.CancelOrderRequest) (*types.OrderInfo, error) {
	if l.sess == nil {
		return nil, l.notConnected()
	}
	known, orderID, err := l.orderByRequest(req.OrderID, req.OrigClientOrderID)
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
	sid, err := l.securityID(ctx, symbol)
	if err != nil {
		return nil, err
	}
	if account, err = l.account(account); err != nil {
		return nil, err
	}
	clOrdID, err := l.nextClOrdID(req.ClientOrderID)
	if err != nil {
		return nil, err
	}
	msg := twime.OrderCancelRequest{ClOrdID: clOrdID, OrderID: orderID, SecurityID: sid, Account: account}
	return sendTWIMERequest(ctx, l, l.cancelCorrelator, clOrdID, msg, twimePending{kind: twimeReqCancel, symbol: symbol, side: req.Side, account: account, orderID: orderID})
}

func (l *twimeLeg) modifyOrder(ctx context.Context, req types.ModifyOrderRequest) (*types.OrderInfo, error) {
	if l.c.TWIMEFillConflict() {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "TWIME execution conflict requires reconciliation", nil)
	}
	if req.ClOrdLinkID == twime.NullInt32 {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: reserved TWIME ClOrdLinkID", nil)
	}

	if l.sess == nil {
		return nil, l.notConnected()
	}
	known, orderID, err := l.orderByRequest(req.OrderID, req.OrigClientOrderID)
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
	sid, err := l.securityID(ctx, symbol)
	if err != nil {
		return nil, err
	}
	if account, err = l.account(account); err != nil {
		return nil, err
	}
	if orderID <= 0 || req.NewQuantity < 0 || !decimalFromSIMBAMantissa(mantissaFromDecimal(req.NewPrice)).Equal(req.NewPrice) ||
		(known != nil && (known.LeavesQty <= 0 || known.Symbol != symbol || (known.SecurityID != 0 && known.SecurityID != sid) || (req.Side != "" && known.Side != req.Side))) {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: invalid replacement terms or target", nil)
	}
	if req.NewPrice.IsZero() {
		return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: ModifyOrderRequest.NewPrice is required", nil)
	}
	mode := twime.ReplaceModeDontChangeOrderQty
	qty := uint32(0)
	if req.NewQuantity > 0 {
		if req.NewQuantity > int64(twime.NullUint32-1) {
			return nil, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: NewQuantity exceeds uint32", nil)
		}
		mode = twime.ReplaceModeChangeOrderQty
		qty = uint32(req.NewQuantity)
	}
	clOrdID, err := l.nextClOrdID(req.ClientOrderID)
	if err != nil {
		return nil, err
	}
	msg := twime.OrderReplaceRequest{
		ClOrdID:      clOrdID,
		OrderID:      orderID,
		Price:        mantissaFromDecimal(req.NewPrice),
		OrderQty:     qty,
		ClOrdLinkID:  req.ClOrdLinkID,
		SecurityID:   sid,
		ComplianceID: twime.ComplianceID(l.c.cfg.TWIME.ComplianceID),
		Mode:         mode,
		Account:      account,
	}
	return sendTWIMERequest(ctx, l, l.orderCorrelator, clOrdID, msg, twimePending{kind: twimeReqReplace, securityID: sid, linkID: req.ClOrdLinkID, symbol: symbol, side: req.Side, account: account, price: req.NewPrice, qty: req.NewQuantity, orderID: orderID})
}

func (l *twimeLeg) cancelAll(ctx context.Context, symbol string, side types.Side, account string) error {
	if l.sess == nil {
		return l.notConnected()
	}
	sid := twime.NullInt32
	if symbol != "" {
		id, err := l.securityID(ctx, symbol)
		if err != nil {
			return err
		}
		sid = id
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
	_, err = l.cancelGroup(ctx, symbol, side, account, sid, ts, twime.SecurityTypeFuture|twime.SecurityTypeOption|twime.SecurityTypeMultileg)
	return err
}

// CancelFutures снимает все фьючерсные заявки обоих направлений на одном
// явно указанном разделе TWIME. Число из ответа не заменяет сверку остатков.
func (tc *TradingClient) CancelFutures(ctx context.Context, account string) (int64, error) {
	leg := tc.c.twime()
	if leg == nil || len(account) != twime.AccountLen || account != tc.c.cfg.TWIME.Account {
		return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: explicit configured TWIME account required", nil)
	}
	for _, c := range []byte(account) {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
			return 0, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "", "forts: invalid TWIME account for futures cancellation", nil)
		}
	}
	if leg.sess == nil {
		return 0, leg.notConnected()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return leg.cancelGroup(ctx, "", "", account, twime.NullInt32, twime.SideAllOrders, twime.SecurityTypeFuture)
}

func (l *twimeLeg) cancelGroup(ctx context.Context, symbol string, side types.Side, account string, sid int32, ts twime.Side, kind twime.SecurityType) (int64, error) {
	clOrdID, err := l.nextClOrdID("")
	if err != nil {
		return 0, err
	}
	msg := twime.OrderMassCancelRequest{
		ClOrdID:      clOrdID,
		ClOrdLinkID:  0,
		SecurityID:   sid,
		SecurityType: kind,
		Side:         ts,
		Account:      account,
	}
	res, err := sendTWIMERequest(ctx, l, l.massCancelCorrelator, clOrdID, msg, twimePending{kind: twimeReqMassCancel, symbol: symbol, side: side, account: account})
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
// populated field. Duplicate means this execution key and its economics
// have already been applied locally. Its sequence still needs confirmation.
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
// the original automatic mode.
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
	fill := applicationFill(&a)
	if err := l.validateApplication(&event, &fill); err != nil {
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
		l.commitApplication(&a, &fill)
	}
	if l.c.TWIMEFillConflict() {
		return ErrTWIMEApply
	}
	return nil
}

func (l *twimeLeg) handleApplication(a twime.Application) {
	fill := applicationFill(&a)
	l.commitApplication(&a, &fill)
}

func (l *twimeLeg) commitApplication(a *twime.Application, fill *twimeFill) {
	switch a.TemplateID {
	case twime.TemplateNewOrderSingleResponse:
		l.onNewOrder(a.NewOrder)
	case twime.TemplateExecutionSingleReport, twime.TemplateExecutionMultilegReport:
		l.onFill(fill)
	case twime.TemplateOrderCancelResponse:
		l.onCancel(a.Cancel)
	case twime.TemplateOrderReplaceResponse:
		l.onReplace(a.Replace)
	case twime.TemplateOrderMassCancelResponse:
		r := a.MassCancel
		l.takePending(r.ClOrdID)
		l.massCancelCorrelator.Resolve(clOrdKey(r.ClOrdID), massCancelResult{Accepted: true, TotalAffectedOrders: int64(r.TotalAffectedOrders)}, nil)
	case twime.TemplateEmptyBook:
		l.onEmptyBook(a.EmptyBook)
	case twime.TemplateSystemEvent:
		r := a.SystemEvent
		l.c.logger.Info("forts: TWIME system event", moex.Str("event", r.TradSesEvent.String()),
			moex.Int("trading_session_id", int64(r.TradingSessionID)))
	default:
		l.c.logger.Debug("forts: unhandled TWIME frame", moex.Str("template", twime.TemplateName(a.TemplateID)))
	}
}

func (l *twimeLeg) validateApplication(a *TWIMEApplication, fill *twimeFill) error {
	switch a.TemplateID {
	case twime.TemplateExecutionSingleReport, twime.TemplateExecutionMultilegReport:
		return l.validateFill(a, fill)
	case twime.TemplateNewOrderSingleResponse:
		if a.NewOrder.OrderQty == twime.NullUint32 {
			return fmt.Errorf("%w: missing new order quantity", ErrTWIMEApply)
		}
	case twime.TemplateOrderCancelResponse:
		if a.Cancel.OrderQty == twime.NullUint32 {
			return fmt.Errorf("%w: missing cancel quantity", ErrTWIMEApply)
		}
	case twime.TemplateOrderMassCancelResponse:
		if a.MassCancel.TotalAffectedOrders < 0 {
			return fmt.Errorf("%w: invalid mass cancellation count", ErrTWIMEApply)
		}
	case twime.TemplateNewOrderIcebergResponse:
		return fmt.Errorf("%w: unsupported iceberg response", ErrTWIMEApply)
	}
	return nil
}

func (l *twimeLeg) validateFill(a *TWIMEApplication, fill *twimeFill) error {
	key, value := fill.key, fill.value
	if key.order <= 0 || key.order == twime.NullInt64 || key.match <= 0 || key.match == twime.NullInt64 ||
		key.security <= 0 || key.security == twime.NullInt32 || key.session <= 0 || key.session == twime.NullInt32 ||
		value.qty == 0 || value.qty == twime.NullUint32 || value.left == twime.NullUint32 || sideFromTWIME(value.side) == "" {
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
	qty := int64(value.qty)
	symbol := c.symbolFor(key.security)
	fill.symbol = symbol
	fill.pending, _ = l.orderTerms(value.client, false)
	if p := &fill.pending; p.kind == twimeReqNew {
		if p.securityID != key.security || p.symbol != symbol || p.side != sideFromTWIME(value.side) ||
			(p.linkID != 0 && p.linkID != value.link) || qty+int64(value.left) > p.qty {
			return fmt.Errorf("%w: execution does not match pending order", ErrTWIMEApply)
		}
	}
	if o := c.openOrders[key.order]; o != nil {
		if o.Symbol != symbol || o.Side != sideFromTWIME(value.side) ||
			o.SecurityID != key.security || o.TradingSessionID != key.session {
			return fmt.Errorf("%w: execution does not match order", ErrTWIMEApply)
		}
		if o.CumQty > math.MaxInt64-qty-int64(value.left) {
			return fmt.Errorf("%w: order quantity overflow", ErrTWIMEApply)
		}
	}
	if symbol == "" {
		return fmt.Errorf("%w: unknown execution instrument", ErrTWIMEApply)
	}
	c.positions.mu.Lock()
	defer c.positions.mu.Unlock()
	if !c.positions.canFillLocked(symbol, sideFromTWIME(value.side), qty) {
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

func (l *twimeLeg) onNewOrder(r twime.NewOrderSingleResponse) {
	key := clOrdKey(r.ClOrdID)
	p, ok := l.orderTerms(r.ClOrdID, true)
	if ok && p.kind != twimeReqNew {
		l.correlationFailure(key)
		return
	}
	symbol := l.c.symbolFor(r.SecurityID)
	if symbol == "" {
		symbol = p.symbol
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
	var reported int64
	if prev := l.c.openOrders[r.OrderID]; prev != nil && prev.TradingSessionID == r.TradingSessionID && prev.SecurityID == r.SecurityID {
		reported = prev.CumQty - l.c.twimeUnpriced[r.OrderID]
		info.AvgPx = prev.AvgPx
		info.Quantity = max(info.Quantity, prev.Quantity)
		info.CumQty = max(info.CumQty, prev.CumQty)
		info.LeavesQty = info.Quantity - info.CumQty
		if prev.Status == types.OrdStatusCanceled {
			info.Status = prev.Status
			info.LeavesQty = 0
		}
	}
	if info.CumQty > reported {
		if l.c.twimeUnpriced == nil {
			l.c.twimeUnpriced = make(map[int64]int64)
		}
		l.c.twimeUnpriced[r.OrderID] = info.CumQty - reported
	} else {
		delete(l.c.twimeUnpriced, r.OrderID)
	}
	if info.Status != types.OrdStatusCanceled {
		if info.LeavesQty == 0 {
			info.Status = types.OrdStatusFilled
		} else if info.CumQty > 0 {
			info.Status = types.OrdStatusPartiallyFilled
		}
	}
	l.c.openOrders[r.OrderID] = info
	l.c.clOrdToOrder[key] = r.OrderID
	snapshot := *info
	l.c.openOrdersMu.Unlock()
	l.orderCorrelator.Resolve(key, orderCopy(&snapshot), nil)
	l.c.fanOutOrder(&snapshot)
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
	key       twimeFillKey
	value     twimeFillValue
	timestamp uint64
	// Managed bindings captured before calling the owner.
	symbol  string
	pending twimePending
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

// TWIMEFillConflict требует внешней сверки. Отмена остаётся доступной.
func (c *Client) TWIMEFillConflict() bool { return c.fillConflict.Load() }

func (l *twimeLeg) onFill(fill *twimeFill) {
	key, value := fill.key, fill.value
	orderID, clOrdID := key.order, value.client
	px := decimalFromSIMBAMantissa(value.price)
	qty := int64(value.qty)
	if l.c.twimeApply == nil {
		fill.pending, _ = l.orderTerms(clOrdID, false)
		fill.symbol = l.c.symbolFor(key.security)
	}
	pending, symbol := &fill.pending, fill.symbol
	l.c.openOrdersMu.Lock()
	// Повтор сделки при восстановлении не должен менять позицию второй раз.
	// Без номера нельзя отличить повтор от двух одинаковых исполнений.
	if key.match != 0 && key.match != twime.NullInt64 {
		if old, ok := l.c.twimeFills[key]; ok {
			if old != value {
				l.c.fillConflict.Store(true)
			}
			l.c.openOrdersMu.Unlock()
			return
		}
		if l.c.twimeApply != nil {
			// A startup seed can change the position during the owner callback.
			// Recheck and apply under one lock before recording any local effect.
			if !l.c.positions.tryApplyFill(symbol, sideFromTWIME(value.side), qty, px, twimeMs(fill.timestamp)) {
				l.c.fillConflict.Store(true)
				l.c.openOrdersMu.Unlock()
				return
			}
		}
		if l.c.twimeFills == nil {
			l.c.twimeFills = make(map[twimeFillKey]twimeFillValue)
		}
		l.c.twimeFills[key] = value
	}
	info, ok := l.c.openOrders[orderID]
	if !ok {
		info = &types.OrderInfo{OrderID: orderID, Symbol: symbol, Side: sideFromTWIME(value.side)}
		if pending.kind == twimeReqNew {
			info.Account, info.Price, info.Quantity = pending.account, pending.price, pending.qty
		}
		if clOrdID != twime.NullUint64 {
			info.ClientOrderID = clOrdKey(clOrdID)
			l.c.clOrdToOrder[info.ClientOrderID] = orderID
		}
		l.c.openOrders[orderID] = info
	}
	info.SecurityID = key.security
	info.TradingSessionID = key.session
	if value.link != twime.NullInt32 {
		info.ClOrdLinkID = value.link
	}
	unpriced := l.c.twimeUnpriced[orderID]
	reported := info.CumQty - unpriced
	if reported+qty > 0 {
		info.AvgPx = info.AvgPx.Mul(decimal.NewFromInt(reported)).Add(px.Mul(decimal.NewFromInt(qty))).Div(decimal.NewFromInt(reported + qty))
	}
	info.CumQty = max(info.CumQty, reported+qty)
	if unpriced > qty {
		l.c.twimeUnpriced[orderID] = unpriced - qty
	} else {
		delete(l.c.twimeUnpriced, orderID)
	}
	if unpriced == 0 {
		info.LeavesQty = int64(value.left)
	} else {
		info.LeavesQty = min(info.LeavesQty, int64(value.left))
	}
	if info.Quantity < info.CumQty+info.LeavesQty {
		info.Quantity = info.CumQty + info.LeavesQty
	}
	if info.LeavesQty == 0 {
		info.Status = types.OrdStatusFilled
	} else {
		info.Status = types.OrdStatusPartiallyFilled
	}
	info.TransactTimeMs = twimeMs(fill.timestamp)
	snapshot := *info
	l.c.openOrdersMu.Unlock()

	if l.c.twimeApply == nil {
		l.c.positions.ApplyFill(snapshot.Symbol, snapshot.Side, qty, px, snapshot.TransactTimeMs)
	}
	if clOrdID != twime.NullUint64 && pending.kind == twimeReqNew {
		// A fill can precede NewOrderSingleResponse; whichever comes first
		// answers CreateOrder.
		l.orderCorrelator.Resolve(clOrdKey(clOrdID), orderCopy(&snapshot), nil)
	}
	l.c.fanOutOrder(&snapshot)
}

func (l *twimeLeg) onCancel(r twime.OrderCancelResponse) {
	var key string
	var p twimePending
	if !r.Unsolicited() {
		key = clOrdKey(r.ClOrdID)
		var ok bool
		p, ok = l.takePending(r.ClOrdID)
		if ok && (p.kind != twimeReqCancel || p.orderID != r.OrderID) {
			l.correlationFailure(key)
			return
		}
	}
	l.c.openOrdersMu.Lock()
	info, ok := l.c.openOrders[r.OrderID]
	if !ok {
		info = &types.OrderInfo{OrderID: r.OrderID, Symbol: p.symbol, Side: p.side, Account: p.account}
		l.c.openOrders[r.OrderID] = info
	}
	info.TradingSessionID = r.TradingSessionID
	if r.ClOrdLinkID != twime.NullInt32 {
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
		info.TWIMECancelID = r.ClOrdID
		info.TWIMECancelQty = r.OrderQty
	} else {
		info.TWIMECancelID = 0
		info.TWIMECancelQty = 0
	}
	snapshot := *info
	l.c.openOrdersMu.Unlock()

	if key != "" {
		if !l.cancelCorrelator.Resolve(key, orderCopy(&snapshot), nil) {
			// Replace with Mode CheckOrderQtyAndCancelOrder / FixStyleReplace
			// may end in a cancel; answer the modify call too.
			l.orderCorrelator.Resolve(key, orderCopy(&snapshot), nil)
		}
	}
	l.c.fanOutOrder(&snapshot)
}

type replacementAck = twime.OrderReplaceResponse

// Некоррелированное сообщение требует сверки, исход запроса неизвестен.
func (l *twimeLeg) correlationFailure(key string) {
	l.c.fillConflict.Store(true)
	err := moex.NewError(moex.TransportTWIME, moex.ErrorKindProtocol, "", "forts: TWIME response requires reconciliation", nil)
	l.orderCorrelator.Resolve(key, nil, err)
	l.cancelCorrelator.Resolve(key, nil, err)
	l.massCancelCorrelator.Resolve(key, massCancelResult{}, err)
}

func (l *twimeLeg) onReplace(r twime.OrderReplaceResponse) {
	key := clOrdKey(r.ClOrdID)
	p, ok := l.orderTerms(r.ClOrdID, true)
	l.c.openOrdersMu.Lock()
	if prev, seen := l.c.twimeReplacements[r.ClOrdID]; seen && prev == r && !ok {
		l.c.openOrdersMu.Unlock()
		return
	}
	old := l.c.openOrders[r.PrevOrderID]
	// При режиме сохранения количества используем остаток на момент ответа.
	qty := p.qty
	if qty == 0 && old != nil {
		qty = old.LeavesQty
	}
	if !ok || p.kind != twimeReqReplace || p.orderID != r.PrevOrderID || r.OrderID <= 0 ||
		r.OrderID == r.PrevOrderID || l.c.openOrders[r.OrderID] != nil || l.c.clOrdToOrder[key] != 0 ||
		r.Price != mantissaFromDecimal(p.price) || r.ClOrdLinkID != p.linkID || r.OrderQty == twime.NullUint32 ||
		(qty > 0 && int64(r.OrderQty) > qty) || (old != nil && (old.LeavesQty <= 0 || old.TradingSessionID != r.TradingSessionID || l.c.twimeUnpriced[r.PrevOrderID] != 0)) {
		l.c.openOrdersMu.Unlock()
		l.correlationFailure(key)
		return
	}
	if l.c.twimeReplacements == nil {
		l.c.twimeReplacements = make(map[uint64]replacementAck)
	}
	l.c.twimeReplacements[r.ClOrdID] = r
	var oldSnap *types.OrderInfo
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
	if old != nil {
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
		old.LeavesQty = 0
		old.Status = types.OrdStatusCanceled
		old.RejectReasonText = "replaced by " + strconv.FormatInt(r.OrderID, 10)
		s := *old
		oldSnap = &s
	}
	if qty > newInfo.LeavesQty {
		gap := qty - newInfo.LeavesQty
		if l.c.twimeUnpriced == nil {
			l.c.twimeUnpriced = make(map[int64]int64)
		}
		l.c.twimeUnpriced[r.OrderID] = gap
		newInfo.CumQty += gap
		newInfo.Status = types.OrdStatusPartiallyFilled
	}
	newInfo.Quantity = newInfo.CumQty + newInfo.LeavesQty
	if newInfo.LeavesQty == 0 {
		newInfo.Status = types.OrdStatusFilled
	}
	l.c.openOrders[r.OrderID] = newInfo
	l.c.clOrdToOrder[key] = r.OrderID
	snapshot := *newInfo
	l.c.openOrdersMu.Unlock()

	l.orderCorrelator.Resolve(key, orderCopy(&snapshot), nil)
	if oldSnap != nil {
		l.c.fanOutOrder(oldSnap)
	}
	l.c.fanOutOrder(&snapshot)
}

// onReject answers whichever call is waiting on clOrdID with err. For a
// rejected new order the watchers also get a Rejected OrderInfo, matching
// what the FIX leg emits.
func (l *twimeLeg) onReject(clOrdID uint64, err error) {
	key := clOrdKey(clOrdID)
	p, ok := l.orderTerms(clOrdID, true)
	if response, valid := err.(*moex.Error); valid && ok && p.kind == twimeReqNew {
		if reject, typed := response.Cause.(*types.TWIMEBusinessReject); typed && reject.ClOrdID == clOrdID {
			reject.NewOrder = true
		}
	}
	if !l.orderCorrelator.Resolve(key, nil, err) {
		if !l.cancelCorrelator.Resolve(key, nil, err) {
			l.massCancelCorrelator.Resolve(key, massCancelResult{}, err)
		}
	}
	if ok && p.kind == twimeReqNew {
		l.c.fanOutOrder(&types.OrderInfo{
			ClientOrderID:    key,
			Symbol:           p.symbol,
			Side:             p.side,
			Price:            p.price,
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
	l := c.twimeLeg
	if l == nil {
		return c.twimeLast
	}
	progress, next, recovering := l.sess.SequenceState()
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
