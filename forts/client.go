/*
FILE: forts/client.go

DESCRIPTION:
FORTS (Derivatives market — futures) section client. Owns the transports
(ISS, FIX Gate or TWIME for order entry, SIMBA) and the shared state that
ties them together: open-order cache, position tracker, per-instrument
order-book engines. Registers itself with the root moex.Client via
moex.RegisterFortsFactory in init() — see client.go in the repository
root for why this indirection exists (avoids an import cycle).

CONNECTION LIFECYCLE:
  - ISS is stateless HTTP — the iss.Client is created eagerly in NewClient.
  - Order entry requires an explicit Client.Connect(ctx) call before any
    TradingClient method works — Logon/Establish is a network operation
    that can fail, so it is never triggered implicitly from a lazy getter
    (unlike go-okx's Swap()/Spot(), which don't need a handshake at all).
    Connect picks TWIME when Config.TWIME.Addr is set, FIX Gate otherwise;
    the TradingClient API is the same on both (see forts/twime.go for what
    differs underneath).
  - SIMBA listeners are started per-instrument by
    MarketDataClient.WatchOrderBook, not eagerly — a process that only
    trades without market data has no reason to join any multicast group.
*/
package forts

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/types"
	"github.com/tonymontanov/go-moex/internal/fix"
	"github.com/tonymontanov/go-moex/internal/iss"
	"github.com/tonymontanov/go-moex/internal/twime"
	"github.com/tonymontanov/go-moex/orderbook"
)

func init() {
	moex.RegisterFortsFactory(func(c *moex.Client) any { return NewClient(c) })
}

// Client — FORTS section client.
type Client struct {
	root   *moex.Client
	cfg    moex.Config
	logger moex.Logger

	issClient *iss.Client

	fixMu      sync.RWMutex
	fixSession *fix.Session
	clOrdIDGen *clOrdIDGenerator

	// Serialize managed local commits with both retirement paths. Acquire
	// before twimeMu so a logger can still inspect TWIMEState during commit.
	twimeCommitMu   sync.Mutex
	twimeMu         sync.Mutex
	twimeLeg        *twimeLeg
	twimeGuard      TWIMESendGuard
	twimeApply      TWIMEApply
	twimeLast       TWIMEState // retained progress and error after retirement
	twimeRequestsMu sync.Mutex
	twimeRequests   map[uint64]struct{}     // IDs reserved or already used on this client
	twimeHistoryIDs map[uint64]struct{}     // Send reservations only. Late replies can still bind the order.
	twimeUncertain  []uint64                // Append once per indeterminate send, under twimeRequestsMu.
	twimeIntents    map[uint64]twimePending // request terms, protected by twimeRequestsMu
	twimeNextSeq    uint64                  // carried across TWIME sessions for recovery.
	twimeRestored   bool
	twimeClOrdID    atomic.Uint64 // last ClOrdID issued on TWIME.
	closerOnce      sync.Once

	orderCorrelator      *correlator[*types.OrderInfo]
	cancelCorrelator     *correlator[*types.OrderInfo]
	massCancelCorrelator *correlator[massCancelResult]

	// Под openOrdersMu, сохраняется между переподключениями того же клиента.
	twimeCancels       map[uint64]cancelAck
	twimeOrderCancels  map[int64]orderCancelAck // Mass and unsolicited cancels are keyed by order.
	twimeMassSummaries map[uint64]twime.OrderMassCancelResponse
	twimeReplacements  map[uint64]replacementAck
	twimeFills         map[twimeFillKey]twimeFillValue
	twimeOrders        map[int64]twimeOrderState // Additional evidence for entries in openOrders.
	fillConflict       atomic.Bool
	openOrdersMu       sync.RWMutex
	openOrders         map[int64]*types.OrderInfo
	workingTWIME       map[int64]*types.OrderInfo // Subset with leaves, for bounded mass cancel checks.
	clOrdToOrder       map[string]int64           // ClOrdID -> OrderID, once known.

	orderWatchMu  sync.Mutex
	orderWatchers []chan *types.OrderInfo

	positions *positionTracker

	simbaMu            sync.Mutex
	engines            map[int32]*orderbook.Engine
	symbolToSecurityID map[string]int32
	securityIDToSymbol map[int32]securityNames
	pendingInstrument  *restoredInstrument // Until a directory confirms both names.

	market  *MarketDataClient
	trading *TradingClient
	account *AccountClient
}

// NewClient constructs the FORTS client from the root moex.Client. Exposed
// (rather than only reachable via moex.Client.Forts()) so tests and
// advanced users can construct it directly against a *moex.Client without
// a type assertion.
func NewClient(root *moex.Client) *Client {
	var cfg moex.Config = root.Config()
	var logger moex.Logger = root.Logger()

	var issClient *iss.Client
	var err error
	issClient, err = iss.NewClient(iss.Config{
		BaseURL:             cfg.ISS.BaseURL,
		Login:               cfg.ISS.Login,
		Password:            cfg.ISS.Password,
		RequestTimeout:      cfg.ISS.RequestTimeout,
		MaxIdleConns:        cfg.ISS.MaxIdleConns,
		MaxIdleConnsPerHost: cfg.ISS.MaxIdleConnsPerHost,
		IdleConnTimeout:     cfg.ISS.IdleConnTimeout,
		RequestsPerSecond:   cfg.ISS.RequestsPerSecond,
		UserAgent:           cfg.UserAgent,
		Logger:              logger,
		Metrics:             cfg.Metrics,
	})
	if err != nil {
		// iss.NewClient only fails on cookiejar construction, which never
		// happens with a nil PublicSuffixList — kept as an error return for
		// API hygiene, degrade to a nil client + logged error rather than
		// panicking a lazily-constructed sub-client.
		logger.Error("forts: failed to construct ISS client", moex.Err(err))
	}

	var c *Client = &Client{
		root:                 root,
		cfg:                  cfg,
		logger:               logger,
		issClient:            issClient,
		clOrdIDGen:           newClOrdIDGenerator("GM"),
		orderCorrelator:      newCorrelator[*types.OrderInfo](),
		cancelCorrelator:     newCorrelator[*types.OrderInfo](),
		massCancelCorrelator: newCorrelator[massCancelResult](),
		openOrders:           make(map[int64]*types.OrderInfo),
		workingTWIME:         make(map[int64]*types.OrderInfo),
		twimeOrders:          make(map[int64]twimeOrderState),
		clOrdToOrder:         make(map[string]int64),
		positions:            newPositionTracker(),
		engines:              make(map[int32]*orderbook.Engine),
		symbolToSecurityID:   make(map[string]int32),
		securityIDToSymbol:   make(map[int32]securityNames),
	}
	// TWIME ClOrdID must be unique per login for the trading session (and
	// for the life of a multi-day order). Seeding from the clock keeps ids
	// unique across process restarts within a day without persistence.
	c.twimeClOrdID.Store(uint64(time.Now().UnixMicro()))
	c.market = &MarketDataClient{c: c}
	c.trading = &TradingClient{c: c, resolveSIMBA: func(ctx context.Context, symbol string) (int32, error) {
		return c.market.lookupSecurityID(ctx, symbol, nil)
	}}
	c.account = &AccountClient{c: c}
	return c
}

// MarketData returns the reference-data/candles/order-book sub-client.
func (c *Client) MarketData() *MarketDataClient { return c.market }

// Trading returns the order-entry sub-client. Panics-free but every method
// returns ErrorKindInvalidRequest until Connect has succeeded.
func (c *Client) Trading() *TradingClient { return c.trading }

// Account returns the position-tracking sub-client (see
// forts/types/position-info.go for its accuracy caveat).
func (c *Client) Account() *AccountClient { return c.account }

// OrderEntryTransport — which transport Trading() uses: TransportTWIME
// when Config.TWIME.Addr is set, TransportFIX otherwise.
func (c *Client) OrderEntryTransport() moex.Transport { return c.orderEntryTransport() }

func (c *Client) orderEntryTransport() moex.Transport {
	if c.cfg.TWIME.Enabled() {
		return moex.TransportTWIME
	}
	return moex.TransportFIX
}

type securityNames struct {
	symbol, alias string
	seeded        bool
}

// SetSecurityID seeds the Symbol <-> SecurityID mapping. TWIME addresses
// instruments by the numeric SecurityID only; the SDK learns ids from the
// SIMBA Instruments feed when Config.SIMBA is set (MarketData().
// ResolveSecurityID) — without colocation multicast the consumer seeds
// them here (from its own reference data) before placing orders. Without
// a futures directory this explicit binding is required for mass cancellation
// by symbol. A conflicting feed update revokes it.
func (c *Client) SetSecurityID(symbol string, securityID int32) {
	c.cacheSecurityID(symbol, securityID, true)
}

// SecurityIDFor — cached SecurityID for symbol, if known.
func (c *Client) SecurityIDFor(symbol string) (int32, bool) {
	c.simbaMu.Lock()
	defer c.simbaMu.Unlock()
	id, ok := c.symbolToSecurityID[symbol]
	return id, ok
}

func (c *Client) rememberSecurityID(symbol string, securityID int32) {
	c.cacheSecurityID(symbol, securityID, false)
}

func (c *Client) cacheSecurityID(symbol string, id int32, seeded bool) {
	c.simbaMu.Lock()
	defer c.simbaMu.Unlock()
	if old, ok := c.symbolToSecurityID[symbol]; ok && old == id {
		// A single-name observation must not discard a confirmed alias.
		if seeded {
			names := c.securityIDToSymbol[id]
			names.seeded = true
			c.securityIDToSymbol[id] = names
		}
		return
	}
	c.bindSecurityLocked(id, securityNames{symbol: symbol, seeded: seeded})
}

// Keep both directions in sync, including when a name or ID is reused.
func (c *Client) bindSecurityLocked(id int32, names securityNames) {
	if old, ok := c.securityIDToSymbol[id]; ok {
		if old == names {
			return
		}
		c.forgetSecurityLocked(id)
	}
	if old, ok := c.symbolToSecurityID[names.symbol]; ok {
		c.forgetSecurityLocked(old)
	}
	if names.alias != "" {
		if old, ok := c.symbolToSecurityID[names.alias]; ok {
			c.forgetSecurityLocked(old)
		}
		c.symbolToSecurityID[names.alias] = id
	}
	c.symbolToSecurityID[names.symbol] = id
	c.securityIDToSymbol[id] = names
}

func (c *Client) forgetSecurityLocked(id int32) {
	old := c.securityIDToSymbol[id]
	delete(c.symbolToSecurityID, old.symbol)
	if old.alias != "" {
		delete(c.symbolToSecurityID, old.alias)
	}
	delete(c.securityIDToSymbol, id)
}

func (c *Client) symbolFor(securityID int32) string {
	c.simbaMu.Lock()
	defer c.simbaMu.Unlock()
	// A reply without local request terms takes its name from this cache.
	// A later directory change must not move it during the owner's callback.
	c.freezePositionKeyLocked(securityID)
	return c.securityIDToSymbol[securityID].symbol
}

// Caller holds simbaMu through the position read or write so recovery
// cannot move the entry between resolving its name and using it.
func (c *Client) positionKeyLocked(symbol string) string {
	// Both lines may have completed since SetFuturesDirectory.
	if c.pendingInstrument != nil {
		c.bindRestoredLocked(c.trading.futures.Load())
	}
	if id, ok := c.symbolToSecurityID[symbol]; ok {
		names := c.securityIDToSymbol[id]
		return names.symbol
	}
	return symbol
}

// Connect dials the order-entry session used by Trading(): TWIME
// (Establish) when configured, FIX Gate (Logon) otherwise. Safe to call
// once; subsequent calls return nil while the session is alive. After a
// TWIME session ends (gateway Terminate, network failure) Connect may be
// called again: the new session recovers the server messages missed in
// between (see moex.TWIMEConfig.MaxRecoverMessages); respect
// twime.MinReconnectInterval (1s) between attempts.
func (c *Client) Connect(ctx context.Context) error {
	if c.cfg.TWIME.Enabled() {
		return c.connectTWIME(ctx)
	}
	return c.connectFIX(ctx)
}

func (c *Client) connectFIX(ctx context.Context) error {
	c.fixMu.Lock()
	defer c.fixMu.Unlock()
	if c.fixSession != nil {
		return nil
	}
	if c.cfg.FIX.SenderCompID == "" {
		return moex.NewError(moex.TransportFIX, moex.ErrorKindInvalidRequest, "", "forts: Config.FIX.SenderCompID is required to connect (see moex.FIXConfig doc)", nil)
	}

	var session *fix.Session
	var err error
	session, err = fix.Dial(fix.Config{
		Host:                    c.cfg.FIX.Host,
		Port:                    c.cfg.FIX.Port,
		SenderCompID:            c.cfg.FIX.SenderCompID,
		TargetCompID:            c.cfg.FIX.TargetCompID,
		HeartBtInt:              c.cfg.FIX.HeartBtInt,
		ResetSeqNumFlag:         c.cfg.FIX.ResetSeqNumFlag,
		DialTimeout:             c.cfg.FIX.DialTimeout,
		ReconnectInitialBackoff: c.cfg.FIX.ReconnectInitialBackoff,
		ReconnectMaxBackoff:     c.cfg.FIX.ReconnectMaxBackoff,
		ReconnectJitter:         c.cfg.FIX.ReconnectJitter,
	})
	if err != nil {
		return moex.NewError(moex.TransportFIX, moex.ErrorKindNetwork, "", "forts: dial FIX Gate", err)
	}
	session.SetAppHandler(c.handleFIXAppMessage)

	if err = session.Logon(ctx); err != nil {
		_ = session.Close()
		return moex.NewError(moex.TransportFIX, moex.ErrorKindNetwork, "", "forts: FIX Logon", err)
	}

	c.fixSession = session
	c.registerCloser()
	return nil
}

func (c *Client) registerCloser() {
	c.closerOnce.Do(func() { c.root.RegisterCloser(c.Close) })
}

// Close shuts down the order-entry session (best-effort FIX Logout or
// TWIME Terminate handshake). SIMBA listeners started by WatchOrderBook
// are stopped via their own ctx cancellation, not here — see stream.go.
func (c *Client) Close() error {
	var err error
	c.fixMu.Lock()
	if c.fixSession != nil {
		err = c.fixSession.Close()
		c.fixSession = nil
	}
	c.fixMu.Unlock()

	c.twimeMu.Lock()
	leg := c.twimeLeg
	if leg != nil {
		leg.closing = true
	}
	c.twimeMu.Unlock()
	if leg != nil {
		if terr := leg.close(); terr != nil && err == nil {
			err = terr
		}
		<-leg.retired
	}
	return err
}

func (c *Client) session() (*fix.Session, error) {
	c.fixMu.RLock()
	defer c.fixMu.RUnlock()
	if c.fixSession == nil {
		return nil, moex.NewError(moex.TransportFIX, moex.ErrorKindInvalidRequest, "", "forts: not connected — call Client.Connect(ctx) before using Trading()", nil)
	}
	return c.fixSession, nil
}

// twime returns the live TWIME leg, or nil when order entry goes over FIX.
// When TWIME is configured but the session is not (or no longer) up, the
// returned stub distinguishes a closing session from a disconnected one.
func (c *Client) twime() *twimeLeg {
	if !c.cfg.TWIME.Enabled() {
		return nil
	}
	c.twimeMu.Lock()
	defer c.twimeMu.Unlock()
	if c.twimeLeg == nil || c.twimeLeg.closing {
		return &twimeLeg{c: c, closing: c.twimeLeg != nil}
	}
	return c.twimeLeg
}
