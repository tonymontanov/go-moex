package astsfast

import (
	"math"

	"github.com/shopspring/decimal"
)

// Definition содержит параметры инструмента. У разных режимов одной бумаги
// могут быть свои лоты, делители и текущие статусы.
type Definition struct {
	Total                        int64
	Currency, SettlementCurrency string
	Tick                         decimal.Decimal
	Rules                        []Rule
}

type Rule struct {
	Board, Period string
	Status        int64
	RoundLot      decimal.Decimal
	LotDivider    int64
}

// У byteVector длина nullable, содержимое может быть произвольным UTF-8.
func (d *decoder) skipVector() {
	n := d.optional(false)
	if n < 0 {
		return
	}
	if n > int64(len(d.data)) {
		d.err = ErrInvalid
		return
	}
	d.data = d.data[n:]
}

func (d *decoder) group() int64 {
	n := d.optional(false)
	if d.err != nil || n > int64(len(d.data)) {
		d.err = ErrInvalid
		return 0
	}
	return n
}

func (d *decoder) reference(m *Message) {
	switch m.Template {
	case Heartbeat:
		return
	case SecurityStatus:
		m.Symbol = d.text()
		m.Board = d.text()
		m.Period = d.text()
		m.SecurityStatus = d.optional(true)
		m.Auction = d.optional(false)
		if m.Symbol == "" {
			d.err = ErrInvalid
		}
	case SessionStatus:
		m.TradingStatus = int64(d.number(true))
		d.text()           // Text
		m.Board = d.text() // Для h это имя рынка, а не режим инструмента.
		if m.TradingStatus < 0 || m.TradingStatus > math.MaxInt32 || m.Board == "" {
			d.err = ErrInvalid
		}
	case SecurityDefinition:
		def := &Definition{Total: d.optional(true)}
		m.Definition = def
		m.Symbol = d.text()
		if def.Total <= 0 || m.Symbol == "" {
			d.err = ErrInvalid
			return
		}
		d.skipVector()   // SecurityID
		d.skipVector()   // SecurityIDSource
		d.optional(true) // Product
		for range 3 {
			d.optional(false)
		} // EveningSession, MorningSession, WeekendSession
		d.text()          // QualifiedInvestor
		d.number(true)    // ComplexProduct (int64)
		d.skipVector()    // Asset
		d.optional(false) // Subordbond
		d.skipVector()    // GcPoolId
		d.optional(false) // HighRisk
		d.optional(false) // CouponStartDate
		d.skipVector()    // CFICode
		d.skipVector()    // SecurityType
		d.optional(false) // MaturityDate
		d.optional(false) // SettlDate
		d.text()          // SettleType
		var ignored decimal.Decimal
		d.readDecimal(&ignored) // OrigIssueAmt
		d.optional(false)       // CouponPaymentDate
		d.readDecimal(&ignored) // CouponRate
		d.optional(false)       // SettlFixingDate
		d.readDecimal(&ignored) // DividendNetPx
		for range 3 {
			d.skipVector()
		} // SecurityDesc, EncodedSecurityDesc, QuoteText
		for range d.group() {
			d.number(true)
			d.skipVector()
			if d.err != nil {
				return
			}
		}
		def.Currency = d.text()
		for range d.group() {
			var rule Rule
			d.readDecimal(&rule.RoundLot)
			rule.LotDivider = d.optional(false)
			for range d.group() {
				rule.Board = d.text()
				rule.Period = d.text()
				rule.Status = d.optional(true)
				d.optional(true) // OrderNote
				if rule.Board == "" || d.err != nil {
					d.err = ErrInvalid
					return
				}
				def.Rules = append(def.Rules, rule)
			}
			if d.err != nil {
				return
			}
		}
		def.SettlementCurrency = d.text()
		d.optional(true) // PriceType
		for range 3 {
			d.skipVector()
		} // StateSecurityID, EncodedShortSecurityDesc, MarketCode
		d.readDecimal(&def.Tick)
		for range 8 {
			d.readDecimal(&ignored)
		} // MktShareLimit … BuyBackPx
		d.optional(false) // BuyBackDate
		for range 3 {
			d.readDecimal(&ignored)
		} // NoSharesIssued, HighLimit, LowLimit
		d.optional(true) // NumOfDaysToMaturity
	}
}
