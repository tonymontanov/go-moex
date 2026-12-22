package main

import (
	"errors"
	"time"

	"github.com/tonymontanov/go-moex/forts"
	"github.com/tonymontanov/go-moex/forts/plaza"
)

// Offline policy for survey and prefix checks, measured at the archive end.
// Allow about two observed FUT-INFO cycles. Live callers set their own age.
const defaultDefinitionAge = 16 * time.Second

// Keep the survey JSON names. ExpirationDay historically means clearing
// day, which does not by itself establish an expiration time.
type surveyTerms struct {
	Quote, SettleCurrency, UnderlyingCurrency, Underlying       string
	QuoteSource, SettleCurrencySource, UnderlyingCurrencySource string
	BaseCurrency, BaseCurrencySource                            string
	PriceTick, TickValue, ContractSize                          string
	TradeMode, BaseContractID                                   int32
	TradingSession, Segment                                     uint8
	LastTradingDay, ExpirationDay, ClearingDay                  uint32
	ExpirationTime                                              uint64
	ExactTime                                                   bool
	Status                                                      string
	MarginBuy, MarginSell, Low, High                            int64
	SecurityType, CFICode                                       string
	SecurityAltIDSource                                         byte
	Generation                                                  uint64
	RefData                                                     *plaza.FuturesReference `json:",omitempty"`
}

func (c *candidate) confirmDefinition(f forts.Future, err error) {
	c.Terms = nil
	if err != nil {
		switch {
		case errors.Is(err, forts.ErrDirectoryIncomplete):
			c.Result = "definition_incomplete"
		case errors.Is(err, forts.ErrDefinitionStale):
			c.Result = "definition_stale"
		case errors.Is(err, forts.ErrRefDataMismatch):
			c.Result = "refdata_mismatch"
		default:
			c.Result = "definition_mismatch"
		}
		return
	}
	in := &f.A.Instrument
	c.DefinitionNS = [2]uint64{uint64(f.A.Received.UnixNano()), uint64(f.B.Received.UnixNano())}
	c.DefinitionSentNS = [2]uint64{f.A.SendingTime, f.B.SendingTime}
	c.Status = in.TradingStatus.String()
	c.Terms = &surveyTerms{
		Generation: f.Generation, RefData: f.RefData,
		SecurityType: in.SecurityType, CFICode: in.CFICode, SecurityAltIDSource: in.SecurityAltIDSource,
		Quote: f.QuoteCurrency.Code, QuoteSource: f.QuoteCurrency.Source,
		SettleCurrency: f.SettlementCurrency.Code, SettleCurrencySource: f.SettlementCurrency.Source,
		UnderlyingCurrency: f.UnderlyingCurrency.Code, UnderlyingCurrencySource: f.UnderlyingCurrency.Source,
		BaseCurrency: f.BaseCurrency.Code, BaseCurrencySource: f.BaseCurrency.Source,
		PriceTick: in.MinPriceIncrement.String(), TickValue: in.MinPriceIncrementAmount.String(),
		ContractSize: in.ContractMultiplierExact.String(), TradeMode: in.TradeModeID, BaseContractID: in.BaseContractID,
		TradingSession: in.TradingSessionID, Segment: in.MarketSegmentID, Status: c.Status,
		LastTradingDay: f.LastTradingDay, ClearingDay: f.ClearingDay, ExpirationDay: f.ClearingDay,
		ExactTime: f.ExpirationTime != 0, ExpirationTime: f.ExpirationTime,
		MarginBuy: c.MarginBuy, MarginSell: c.MarginSell, Low: c.low, High: c.high,
	}
	if len(in.Underlyings) == 1 {
		c.Terms.Underlying = in.Underlyings[0].Symbol
	}
}

// Prefix validation and survey use the same result from the archive scan.
func (c *candidate) agreeTerms() bool { return c.Terms != nil }
