/*
FILE: forts/stream.go

DESCRIPTION:
Market-data entry points of MarketDataClient over SIMBA SPECTRA:
ResolveSecurityID (symbol -> SecurityID via the Instruments feed) and
WatchOrderBook (channel adapter over BookSession for one instrument).
The synchronisation logic itself lives in booksession.go.

Requires exchange colocation — see moex.SIMBAConfig doc and
docs/handoff.md "Open questions".
*/
package forts

import (
	"context"
	"fmt"
	"time"

	"github.com/shopspring/decimal"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/internal/simba"
	"github.com/tonymontanov/go-moex/orderbook"
	rootTypes "github.com/tonymontanov/go-moex/types"
)

// OrderBookUpdate — a snapshot-on-change notification delivered by
// WatchOrderBook. Levels are already converted to decimal.Decimal (the
// consumer should not need to know about the underlying Decimal5
// mantissa/exponent encoding). State tells whether the book is in sync
// with the exchange (BookLive) or being rebuilt (BookCollecting — Bids/
// Asks are empty then).
type OrderBookUpdate struct {
	Symbol string
	State  BookState
	Bids   []rootTypes.OrderBookLevel
	Asks   []rootTypes.OrderBookLevel
}

// NewBookSession returns a session bound to this client's SIMBA config
// and logger. Subscribe instruments, then Run.
func (mc *MarketDataClient) NewBookSession(onBook func(securityID int32, engine *orderbook.Engine), onState func(securityID int32, state BookState)) *BookSession {
	return NewBookSession(BookSessionConfig{
		SIMBA:   mc.c.cfg.SIMBA,
		OnBook:  onBook,
		OnState: onState,
		Logger:  mc.c.logger,
	})
}

// BySymbol resolves a unique symbol or exchange alias in the requested
// session. Never use the first match or the client's lifetime cache as
// evidence of uniqueness. Both lines participate in ambiguity detection.
func (d *FuturesDirectory) BySymbol(session int32, symbol string, at time.Time, maxAge time.Duration, reference *plaza.FuturesDirectory) (Future, error) {
	if symbol == "" {
		return Future{}, ErrInvalidFuture
	}
	return d.lookup(session, 0, symbol, at, maxAge, reference)
}

func (d *FuturesDirectory) symbolIDLocked(symbol string) (int32, error) {
	var id int32
	for i := range d.lines {
		for key, record := range d.lines[i].records {
			v := record.view
			if string(v.Symbol()) != symbol && (v.SecurityAltIDSource() != '8' || string(v.SecurityAltID()) != symbol) {
				continue
			}
			if id != 0 && id != key {
				return 0, ErrAmbiguousSymbol
			}
			id = key
		}
	}
	return id, nil
}

// ResolveSecurityID maps a human symbol to the numeric SecurityID SIMBA
// keys on, by briefly listening to the "Instruments" multicast feed for a
// matching SecurityDefinition message (template 21 on schema version 8,
// 27 on version 9 and 29 on version 10). Requires
// Config.SIMBA.InstrumentsGroupA to be set; results are cached for the
// lifetime of the Client. Use FuturesDirectory.BySymbol for agreement
// across both lines and detection of ambiguous names.
func (mc *MarketDataClient) ResolveSecurityID(ctx context.Context, symbol string) (int32, error) {
	if id, ok := mc.c.SecurityIDFor(symbol); ok {
		return id, nil
	}
	return mc.lookupSecurityID(ctx, symbol, mc.c.rememberSecurityID)
}

// Order validation observes the feed without publishing definitions from
// an unaccepted request. Market-data callers still cache every observation.
func (mc *MarketDataClient) lookupSecurityID(ctx context.Context, symbol string, observe func(string, int32)) (int32, error) {
	var cfg moex.SIMBAConfig = mc.c.cfg.SIMBA
	if cfg.InstrumentsGroupA == "" {
		return 0, moex.NewError(moex.TransportSIMBA, moex.ErrorKindInvalidRequest, "", "forts: Config.SIMBA.InstrumentsGroupA is not set — cannot resolve SecurityID without colocation multicast access", nil)
	}

	var listener *simba.Listener
	var err error
	listener, err = simba.Listen(simba.ListenerConfig{
		GroupAddr: cfg.InstrumentsGroupA,
		SourceIP:  cfg.SourceIPA,
		Interface: cfg.NetworkInterface,
		Logger:    mc.c.logger,
	})
	if err != nil {
		return 0, moex.NewError(moex.TransportSIMBA, moex.ErrorKindNetwork, "", "forts: join Instruments multicast group", err)
	}
	defer listener.Close()

	var runCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var found int32 = -1
	var runErr error = listener.Run(runCtx, func(buf []byte) {
		var p simba.Packet
		var perr error
		p, perr = simba.ParsePacket(buf, 0)
		if perr != nil {
			return
		}
		for {
			var m simba.Message
			var ok bool
			m, ok, perr = p.Next()
			if perr != nil || !ok {
				return
			}
			var sd simba.SecurityDefinitionPrefix
			sd, ok = m.SecurityDefinition()
			if !ok {
				continue
			}
			var sym string = sd.SymbolString()
			if observe != nil {
				observe(sym, sd.SecurityID)
			}
			if sym == symbol {
				found = sd.SecurityID
				cancel()
				return
			}
		}
	})
	_ = runErr // context deadline/cancel is the expected exit path, not an error to surface.

	if found < 0 {
		return 0, moex.NewError(moex.TransportSIMBA, moex.ErrorKindInvalidRequest, "", fmt.Sprintf("forts: SecurityID for %q not found on the Instruments feed within the timeout", symbol), nil)
	}
	return found, nil
}

// Preserve custom labels. Only a confirmed name of this exact instrument
// can be replaced by its primary symbol.
func (mc *MarketDataClient) bookSymbol(securityID int32, label string) string {
	c := mc.c
	c.simbaMu.Lock()
	defer c.simbaMu.Unlock()
	if source := c.trading.futures.Load(); source != nil {
		if r := c.pendingInstrument; r != nil && r.security == securityID {
			c.bindRestoredLocked(source)
			if c.pendingInstrument != nil {
				return label
			}
		}
		// The cache does not prove uniqueness in the current generation.
		confirmed, generation, ok := source.positionNames(source.session, securityID, label)
		if !ok || !source.current(securityID, generation) ||
			!c.futureMatchesLocked(source, confirmed.symbol, confirmed.alias, securityID, 0, true) {
			return label
		}
		return confirmed.symbol
	}
	if names := c.securityIDToSymbol[securityID]; names.alias != "" && names.matches(label) {
		return names.symbol
	}
	return label
}

// WatchOrderBook maintains the book of securityID (snapshot-synchronised
// via BookSession) and streams depth-limited updates until ctx is
// canceled. depth <= 0 streams the full book on every change. The channel
// coalesces intermediate snapshots. A revocation discards queued Live
// data. A slow reader receives Collecting before the latest recovery.
func (mc *MarketDataClient) WatchOrderBook(ctx context.Context, securityID int32, symbolLabel string, depth int) (<-chan OrderBookUpdate, error) {
	var cfg moex.SIMBAConfig = mc.c.cfg.SIMBA
	if cfg.IncrementalGroupA == "" || cfg.SnapshotGroupA == "" {
		return nil, moex.NewError(moex.TransportSIMBA, moex.ErrorKindInvalidRequest, "", "forts: Config.SIMBA.IncrementalGroupA and SnapshotGroupA are not set — market data requires exchange colocation, see docs/handoff.md", nil)
	}

	var stream = newBookStream(mc.bookSymbol(securityID, symbolLabel), depth)
	var session = mc.NewBookSession(stream.onBook, stream.onState)
	session.Subscribe(securityID)

	go func() {
		defer close(stream.updates)
		var err error = session.Run(ctx)
		if err != nil {
			mc.c.logger.Warn("forts: SIMBA book session stopped", moex.Err(err))
		}
	}()
	return stream.out, nil
}

// The dispatcher alone owns pending notifications. An unbuffered
// output lets it withdraw unsent Live data without racing the reader
// for a queued Collecting notification. It always accepts new input,
// even while the reader is stalled.
type bookStream struct {
	updates chan OrderBookUpdate
	out     chan OrderBookUpdate
	symbol  string
	depth   int
	live    bool
	scratch []orderbook.Level
}

func newBookStream(symbol string, depth int) *bookStream {
	var w = &bookStream{updates: make(chan OrderBookUpdate), out: make(chan OrderBookUpdate), symbol: symbol, depth: depth}
	go w.dispatch()
	return w
}

func (w *bookStream) dispatch() {
	defer close(w.out)
	var latest OrderBookUpdate
	var revoked, pending bool
	for {
		var send chan OrderBookUpdate
		var next OrderBookUpdate
		if revoked {
			send, next = w.out, OrderBookUpdate{Symbol: w.symbol, State: BookCollecting}
		} else if pending {
			send, next = w.out, latest
		}
		select {
		case u, ok := <-w.updates:
			if !ok {
				return
			}
			latest, pending = u, u.State == BookLive
			revoked = revoked || !pending
		case send <- next:
			if revoked {
				revoked = false
			} else {
				latest, pending = OrderBookUpdate{}, false
			}
		}
	}
}

func (w *bookStream) onState(_ int32, state BookState) {
	w.live = state == BookLive
	if !w.live {
		w.updates <- OrderBookUpdate{Symbol: w.symbol, State: BookCollecting}
	}
}

func (w *bookStream) onBook(_ int32, e *orderbook.Engine) {
	if w.live {
		w.updates <- OrderBookUpdate{
			Symbol: w.symbol, State: BookLive,
			Bids: w.decimalLevels(e, orderbook.SideBid),
			Asks: w.decimalLevels(e, orderbook.SideAsk),
		}
	}
}

func (w *bookStream) decimalLevels(e *orderbook.Engine, side orderbook.Side) []rootTypes.OrderBookLevel {
	// BookSession serializes callbacks. Only the converted slice escapes to the reader.
	w.scratch = e.TopN(side, w.depth, w.scratch)
	return levelsToDecimal(w.scratch)
}

func sideFromMDEntryType(t simba.MDEntryType) orderbook.Side {
	if t == simba.MDEntryTypeBid {
		return orderbook.SideBid
	}
	return orderbook.SideAsk
}

func levelsToDecimal(levels []orderbook.Level) []rootTypes.OrderBookLevel {
	var out []rootTypes.OrderBookLevel = make([]rootTypes.OrderBookLevel, len(levels))
	for i, l := range levels {
		out[i] = rootTypes.OrderBookLevel{Price: decimalFromSIMBAMantissa(l.PriceMantissa), Size: decimal.NewFromInt(l.Size)}
	}
	return out
}
