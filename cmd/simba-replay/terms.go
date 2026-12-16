package main

import (
	"strconv"
	"time"

	"github.com/shopspring/decimal"
	"github.com/tonymontanov/go-moex/internal/simba"
)

// Параметры публичного справочника для выбора инструмента. Дата клиринга
// не даёт точного времени экспирации или разрешения на отправку приказа.
type surveyTerms struct {
	Quote, SettleCurrency, UnderlyingCurrency, Underlying string
	PriceTick, TickValue, ContractSize                    string
	TradeMode, BaseContractID                             int32
	TradingSession, Segment                               uint8
	LastTradingDay, ExpirationDay                         uint32
	ExpirationTime                                        uint64
	ExactTime                                             bool
	Status                                                string
	MarginBuy, MarginSell, Low, High                      int64
}

func definitionTerms(v simba.SecurityDefinitionView) surveyTerms {
	size, ok := v.ContractMultiplierDecimal8()
	if !ok || size <= 0 || size == simba.NullDecimalMantissa ||
		v.MinPriceIncrement() <= 0 || v.MinPriceIncrement() == simba.NullDecimalMantissa ||
		v.MinPriceIncrementAmount() <= 0 || v.MinPriceIncrementAmount() == simba.NullDecimalMantissa {
		return surveyTerms{}
	}
	t := surveyTerms{
		Quote: string(v.Currency()), SettleCurrency: string(v.SettlCurrency()), UnderlyingCurrency: string(v.UnderlyingCurrency()),
		PriceTick: decimal.New(v.MinPriceIncrement(), -5).String(), TickValue: decimal.New(v.MinPriceIncrementAmount(), -5).String(),
		ContractSize: decimal.New(size, -8).String(), TradeMode: v.TradeModeID(), BaseContractID: v.BaseContractID(),
		TradingSession: v.TradingSessionID(), Segment: v.MarketSegmentID(), ExactTime: v.Flags()&0x80000 != 0,
		Status: v.TradingStatus().String(), MarginBuy: v.InitialMarginOnBuy(), MarginSell: v.InitialMarginOnSell(), Low: v.LowLimitPx(), High: v.HighLimitPx(),
	}
	if v.UnderlyingsLen() == 1 {
		t.Underlying = string(v.Underlying(0).UnderlyingSymbol)
	}
	for i := 0; i < v.EventsLen(); i++ {
		e := v.Event(i)
		if e.EventType != 7 && e.EventType != 101 {
			continue
		}
		if _, err := time.Parse("20060102", strconv.FormatUint(uint64(e.EventDate), 10)); err != nil {
			return surveyTerms{}
		}
		switch e.EventType {
		case 7:
			if t.LastTradingDay != 0 {
				return surveyTerms{}
			}
			t.LastTradingDay = e.EventDate
		case 101:
			if t.ExpirationDay != 0 {
				return surveyTerms{}
			}
			t.ExpirationDay = e.EventDate
			if t.ExactTime {
				t.ExpirationTime = e.EventTime
			}
		}
	}
	return t
}

func (c *candidate) agreeTerms() bool {
	c.Terms = nil
	if c.terms[0] != c.terms[1] {
		return false
	}
	if c.terms[0].PriceTick != "" {
		c.Terms = &c.terms[0]
	}
	return true
}
