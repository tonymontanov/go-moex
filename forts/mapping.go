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

type orderParams struct {
	symbol, alias         string
	price, quantity       int64
	securityID, sessionID int32
}

func (tc *TradingClient) orderParams(symbol string, expected int32, price decimal.Decimal, quantity int64, replace bool) (orderParams, error) {
	transport := tc.c.orderEntryTransport()
	m, ok := mantissaFromDecimal(price)
	if !ok || m == 0 {
		return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: non-zero exact Price16.5 required", nil)
	}
	// Only TWIME has an explicit keep-quantity mode. FIX uses Int64.
	if quantity < 0 || (quantity == 0 && !(replace && transport == moex.TransportTWIME)) ||
		(transport == moex.TransportTWIME && quantity >= int64(twime.NullUint32)) {
		return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: invalid order quantity", nil)
	}
	params := orderParams{symbol: symbol, price: m, quantity: quantity}
	source := tc.futures.Load()
	if source == nil {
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
		in := &future.A.Instrument
		if err == nil && (symbol == "" || (symbol != in.Symbol && (in.SecurityAltIDSource != '8' || symbol != in.SecurityAltID))) {
			err = ErrDefinitionMismatch
		}
	} else {
		future, err = source.directory.BySymbol(source.session, symbol, time.Now(), source.maxAge, nil)
	}
	if err != nil {
		return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: unconfirmed futures terms", err)
	}
	in := &future.A.Instrument
	step, ok := mantissaFromDecimal(in.MinPriceIncrement)
	if !ok || step <= 0 || m%step != 0 {
		return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: invalid price increment or off-tick price", nil)
	}
	// Use one position key for both exchange names. Keep the alias for
	// targeting the order even after the directory becomes unavailable.
	if transport == moex.TransportTWIME && (expected != 0 || symbol != in.Symbol) {
		if err := source.checkPositionKey(&future); err != nil {
			return orderParams{}, moex.NewError(transport, moex.ErrorKindInvalidRequest, "", "forts: unconfirmed position symbol", err)
		}
	}
	params.symbol = in.Symbol
	if in.SecurityAltIDSource == '8' {
		params.alias = in.SecurityAltID
	}
	params.securityID, params.sessionID = in.SecurityID, source.session
	return params, nil
}

// Lookup by ID or alias does not prove that the primary symbol is unique.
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
	id, err := d.symbolIDLocked(in.Symbol)
	if err != nil {
		return err
	}
	if id != in.SecurityID {
		return ErrDefinitionMismatch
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
