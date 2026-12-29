/*
FILE: forts/mapping.go

DESCRIPTION:
Wire <-> domain type conversions shared by trading.go/market.go/stream.go:
  - FIX Price16.5 (a plain decimal string on the wire) <-> decimal.Decimal.
  - SIMBA Decimal5 (int64 mantissa, implicit 1e-5 exponent) <-> decimal.Decimal.
  - FIX UTCTimestamp <-> Unix milliseconds.

Order entry uses the same fixed-point checks for new and replacement orders.
*/
package forts

import (
	"context"
	"math/big"
	"time"

	"github.com/shopspring/decimal"
	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// simbaDecimal5Exponent — Decimal5's fixed exponent per the SIMBA SPECTRA
// schema (composite Decimal5/Decimal5NULL: exponent is a wire constant,
// always -5 — see internal/simba/types.go doc).
const simbaDecimal5Exponent = -5

// decimalFromSIMBAMantissa converts a raw Decimal5(NULL) mantissa to
// decimal.Decimal. Callers must check the mantissa against
// simba.NullDecimalMantissa themselves before calling this (a null price
// has no meaningful decimal representation).
func decimalFromSIMBAMantissa(mantissa int64) decimal.Decimal {
	return decimal.New(mantissa, simbaDecimal5Exponent)
}

// mantissaFromDecimal accepts exactly representable Price16.5 values.
// Bound the exponent before scaling, including for untrusted decimal input.
func mantissaFromDecimal(d decimal.Decimal) (int64, bool) {
	const limit int64 = 9_999_999_999_999_999
	if d.IsZero() {
		return 0, true
	}
	shift := int64(d.Exponent()) - simbaDecimal5Exponent
	if shift > 15 {
		return 0, false
	}
	n := d.Coefficient()
	if shift < 0 {
		// Extra fractional places are legal only when all are zeros.
		// A power larger than the input cannot divide it exactly.
		if -shift > int64(n.BitLen()) {
			return 0, false
		}
		var divisor, remainder big.Int
		divisor.Exp(big.NewInt(10), big.NewInt(-shift), nil)
		n.QuoRem(n, &divisor, &remainder)
		if remainder.Sign() != 0 {
			return 0, false
		}
	}
	if !n.IsInt64() {
		return 0, false
	}
	m := n.Int64()
	for ; shift > 0; shift-- {
		if m < -limit/10 || m > limit/10 {
			return 0, false
		}
		m *= 10
	}
	return m, m >= -limit && m <= limit
}

// Apply the Recovery price bounds to TWIME limits and executions.
// Decimal5 encoding alone does not establish that signed prices are tradable.
func validTWIMEPrice(price int64) bool {
	return price > 0 && price != twime.NullInt64
}

// Keep zero valid in acknowledgement and leg fields, never in LastPx.
func validTWIMEReportedPrice(price int64) bool {
	return price == 0 || validTWIMEPrice(price)
}

type orderParams struct {
	symbol, alias         string
	price, quantity       int64
	securityID, sessionID int32
	source                *orderDirectory
	generation            uint64
	repairID              int32
	observed              bool
}

// The primary exchange symbol is the accounting key. Only an exchange
// alias can identify the same contract under a second name.
func (f *Future) positionKey() securityNames {
	in := &f.A.Instrument
	names := securityNames{symbol: in.Symbol}
	if in.SecurityAltIDSource == '8' {
		names.alias = in.SecurityAltID
	}
	return names
}

func (names securityNames) matches(symbol string) bool {
	return symbol != "" && (symbol == names.symbol || symbol == names.alias)
}

// Recovery and book subscriptions need the same unambiguous exchange
// names as order entry, without validating order terms or repairing IDs.
func (source *orderDirectory) positionNames(session, id int32, symbol string) (securityNames, uint64, bool) {
	if source.directory == nil || source.session != session || source.maxAge <= 0 {
		return securityNames{}, 0, false
	}
	f, err := source.directory.Lookup(session, id, time.Now(), source.maxAge, nil)
	names := f.positionKey()
	if err != nil || !names.matches(symbol) || source.checkPositionKey(&f) != nil {
		return securityNames{}, 0, false
	}
	return names, f.Generation, true
}

func (tc *TradingClient) orderParams(ctx context.Context, symbol string, expected int32, price decimal.Decimal, quantity int64, replace bool) (orderParams, error) {
	transport := tc.c.orderEntryTransport()
	m, ok := mantissaFromDecimal(price)
	if !ok || m == 0 {
		return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: non-zero exact Price16.5 required", nil)
	}
	if transport == moex.TransportTWIME && !validTWIMEPrice(m) {
		return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: positive TWIME price required", nil)
	}
	// Only TWIME has an explicit keep-quantity mode. FIX uses Int64.
	if quantity < 0 || (quantity == 0 && !(replace && transport == moex.TransportTWIME)) ||
		(transport == moex.TransportTWIME && quantity >= int64(twime.NullUint32)) {
		return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: invalid order quantity", nil)
	}
	params := orderParams{symbol: symbol, price: m, quantity: quantity}
	kind := twimeReqNew
	if replace {
		kind = twimeReqReplace
	}
	return tc.resolveInstrument(ctx, params, expected, kind)
}

// Resolve once per command. A configured directory is authoritative even
// when it cannot supply a usable definition. Never fall back to SIMBA then.
func (tc *TradingClient) resolveInstrument(ctx context.Context, params orderParams, expected int32, kind twimeReqKind) (orderParams, error) {
	transport := tc.c.orderEntryTransport()
	symbol := params.symbol
	source := tc.futures.Load()
	if source == nil {
		if transport == moex.TransportTWIME {
			id, observed, err := tc.c.cachedSecurityID(ctx, symbol, kind == twimeReqMassCancel)
			if err != nil {
				return orderParams{}, err
			}
			if expected != 0 && expected != id {
				return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: TWIME SecurityID differs from binding", nil)
			}
			params.securityID, params.observed = id, observed
		}
		return params, nil
	}
	if source.directory == nil || !validTWIMEID(source.session) || source.maxAge <= 0 {
		return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: invalid futures directory settings", ErrDirectoryIncomplete)
	}
	// A pinned ID selects a definition directly. Still require the
	// same exchange symbol or alias.
	var future Future
	var err error
	if expected != 0 {
		future, err = source.directory.Lookup(source.session, expected, time.Now(), source.maxAge, nil)
		if err == nil && !future.positionKey().matches(symbol) {
			err = ErrDefinitionMismatch
		}
	} else {
		future, err = source.directory.BySymbol(source.session, symbol, time.Now(), source.maxAge, nil)
	}
	if err != nil {
		return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: unconfirmed futures terms", err)
	}
	in := &future.A.Instrument
	if kind == twimeReqNew || kind == twimeReqReplace {
		step, ok := mantissaFromDecimal(in.MinPriceIncrement)
		if !ok || step <= 0 || params.price%step != 0 {
			return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: invalid price increment or off-tick price", nil)
		}
	}
	// Use one position key for both exchange names. Keep the alias for
	// targeting the order even after the directory becomes unavailable.
	if transport == moex.TransportTWIME {
		if err := source.checkPositionKey(&future); err != nil {
			return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: unconfirmed position symbol", err)
		}
	}
	names := future.positionKey()
	params.symbol, params.alias = names.symbol, names.alias
	params.securityID, params.sessionID = in.SecurityID, source.session
	params.source, params.generation = source, future.Generation
	if transport == moex.TransportTWIME && !tc.c.checkFuture(symbol, &params, kind) {
		return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: conflicting TWIME SecurityID", ErrDefinitionMismatch)
	}
	return params, nil
}

// Finish a deferred recovery before an order captures its name. Only a
// confirmed submission may repair a stale primary ID.
func (c *Client) checkFuture(requested string, p *orderParams, kind twimeReqKind) bool {
	c.simbaMu.Lock()
	defer c.simbaMu.Unlock()
	order := kind == twimeReqNew || kind == twimeReqReplace
	if r := c.pendingInstrument; r != nil && r.security == p.securityID {
		c.bindRestoredLocked(p.source)
	}
	if kind == twimeReqCancel && p.alias != "" {
		// A late execution can use the order created by an external cancel
		// ACK. Keep the existing accounting name on that order as well.
		c.positions.mu.Lock()
		_, tracked := c.positions.positions[p.alias]
		c.positions.mu.Unlock()
		if tracked || c.securityIDToSymbol[p.securityID].symbol == p.alias {
			p.symbol, p.alias = p.alias, p.symbol
		}
	}
	if order && p.alias != "" && requested == p.alias {
		p.repairID = c.symbolToSecurityID[p.symbol]
	}
	return c.futureMatchesLocked(p.source, p.symbol, p.alias, p.securityID, p.repairID, order)
}

func (c *Client) futureMatchesLocked(source *orderDirectory, symbol, alias string, id, repairID int32, order bool) bool {
	if !validTWIMEID(id) || symbol == "" || c.trading.futures.Load() != source {
		return false
	}
	if old, ok := c.securityIDToSymbol[id]; ok && old.symbol != symbol && old.symbol != alias {
		return false
	}
	if cached, ok := c.symbolToSecurityID[symbol]; ok && cached != id && (repairID == 0 || cached != repairID) {
		return false
	}
	if alias != "" && alias != symbol {
		if cached, ok := c.symbolToSecurityID[alias]; ok && cached != id {
			return false
		}
		if order {
			// Even a flat position can carry realized P&L under the old key.
			c.positions.mu.Lock()
			_, exists := c.positions.positions[alias]
			c.positions.mu.Unlock()
			if exists {
				return false
			}
		}
	}
	return true
}

// Only a confirmed submission may publish the canonical names. Do not
// overwrite a newer cache or directory while waiting for the reply.
func (c *Client) publishInstrument(p orderParams) {
	if p.observed {
		c.simbaMu.Lock()
		defer c.simbaMu.Unlock()
		if c.observationMatchesLocked(p.symbol, p.securityID) {
			if _, ok := c.symbolToSecurityID[p.symbol]; !ok {
				c.bindSecurityLocked(p.securityID, securityNames{symbol: p.symbol})
			}
		}
		return
	}
	if p.source == nil || !p.source.current(p.securityID, p.generation) {
		return
	}
	c.simbaMu.Lock()
	defer c.simbaMu.Unlock()
	if c.futureMatchesLocked(p.source, p.symbol, p.alias, p.securityID, p.repairID, true) {
		c.bindSecurityLocked(p.securityID, securityNames{symbol: p.symbol, alias: p.alias})
	}
}

func (c *Client) observationMatchesLocked(symbol string, id int32) bool {
	cached, known := c.symbolToSecurityID[symbol]
	names, bound := c.securityIDToSymbol[id]
	return c.trading.futures.Load() == nil && ((!known && !bound) || (cached == id && names.symbol == symbol))
}

func (source *orderDirectory) current(id int32, generation uint64) bool {
	pair, err := source.directory.pair(source.session, id, "", time.Now(), source.maxAge)
	return err == nil && pair.generation == generation
}

// Lookup by ID does not prove that either exchange name is unique.
// The two replay lines are immutable within a complete generation. Cache
// only successful checks to avoid scanning both lines on every order.
func (source *orderDirectory) checkPositionKey(f *Future) error {
	in := &f.A.Instrument
	if generation, ok := source.unique.Load(in.SecurityID); ok && generation == f.Generation {
		return nil
	}
	d := source.directory
	d.mu.RLock()
	defer d.mu.RUnlock()
	if !d.complete || d.lines[0].generation != f.Generation {
		return ErrDirectoryIncomplete
	}
	names := f.positionKey()
	id, err := d.symbolIDLocked(names.symbol)
	if err != nil {
		return err
	}
	if id != in.SecurityID {
		return ErrDefinitionMismatch
	}
	if names.alias != "" {
		aliasID, err := d.symbolIDLocked(names.alias)
		if err != nil {
			return err
		}
		if aliasID != id {
			return ErrDefinitionMismatch
		}
	}
	source.unique.Store(id, f.Generation)
	return nil
}

// fixTimestampLayout — FIX UTCTimestamp with millisecond precision, per
// spectra_fixgate_en.pdf §2.1 "Data types".
const fixTimestampLayout = "20060102-15:04:05.000"

// parseFIXTimestampMs parses a FIX UTCTimestamp string into Unix
// milliseconds. Returns 0 on parse failure (callers treat 0 as "not
// present", matching the FIX spec's own convention of omitting tag 60 in
// several Execution Report scenarios — see forts/types/order-info.go).
func parseFIXTimestampMs(s string) int64 {
	if s == "" {
		return 0
	}
	var t time.Time
	var err error
	t, err = time.Parse(fixTimestampLayout, s)
	if err != nil {
		// FIX Gate may omit the sub-second fraction entirely for some
		// messages; retry without it before giving up.
		t, err = time.Parse("20060102-15:04:05", s)
		if err != nil {
			return 0
		}
	}
	return t.UTC().UnixMilli()
}
