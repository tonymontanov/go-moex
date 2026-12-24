package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"time"

	"github.com/shopspring/decimal"
	"github.com/tonymontanov/go-moex/internal/sbe"
	"github.com/tonymontanov/go-moex/internal/twime"
)

const ordersUsage = "t1-cert --t1 ACCOUNT orders NEW_LOG_FILE --future-id N --future-price P --option-id N --option-price P --replace-price P --expire-date YYYY-MM-DD\n" +
	"P is a decimal price (1.23456 = 123456 on the wire). Expiry is in Moscow time. Use a dedicated test account: orders cancels all its futures and options orders."

type orderParams struct {
	account                                string
	futureID, optionID                     int32
	futurePrice, optionPrice, replacePrice int64
	expireDate                             uint64
}

var decimal5Input = regexp.MustCompile(`^[+-]?[0-9]{1,11}(\.[0-9]{1,5})?$`)

func parseOrders(args []string, now time.Time) (orderParams, error) {
	var p orderParams
	flags := flag.NewFlagSet("orders", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	security := func(dst *int32) func(string) error {
		return func(raw string) error {
			id, err := strconv.ParseInt(raw, 10, 32)
			if err != nil || id <= 0 || id == int64(twime.NullInt32) || *dst != 0 {
				return errors.New("expected a single positive SecurityID")
			}
			*dst = int32(id)
			return nil
		}
	}
	price := func(dst *int64) func(string) error {
		return func(raw string) error {
			if !decimal5Input.MatchString(raw) || *dst != 0 {
				return errors.New("expected a single Decimal5 price")
			}
			d, err := decimal.NewFromString(raw)
			if err != nil || d.IsZero() {
				return errors.New("expected a nonzero Decimal5 price")
			}
			*dst = d.Shift(-sbe.Decimal5Exponent).IntPart()
			return nil
		}
	}
	flags.Func("future-id", "", security(&p.futureID))
	flags.Func("option-id", "", security(&p.optionID))
	flags.Func("future-price", "", price(&p.futurePrice))
	flags.Func("option-price", "", price(&p.optionPrice))
	flags.Func("replace-price", "", price(&p.replacePrice))
	// Match the FORTS client's end-of-day convention, regardless of host TZ.
	flags.Func("expire-date", "", func(raw string) error {
		msk := time.FixedZone("MSK", 3*3600)
		day, err := time.ParseInLocation(time.DateOnly, raw, msk)
		if err != nil || !day.After(now) || p.expireDate != 0 {
			return errors.New("expected a single future Moscow date (YYYY-MM-DD)")
		}
		expiry := day.Add(24*time.Hour - time.Second)
		p.expireDate = twime.TimestampOf(expiry)
		if !twime.TimeOf(p.expireDate).Equal(expiry) {
			return errors.New("date outside TWIME timestamp range")
		}
		return nil
	})
	if err := flags.Parse(args); err != nil {
		return orderParams{}, fmt.Errorf("%w\n%s", err, ordersUsage)
	}
	if flags.NArg() != 0 || flags.NFlag() != 6 {
		return orderParams{}, errors.New(ordersUsage)
	}
	if p.futureID == p.optionID || p.replacePrice == p.optionPrice {
		return orderParams{}, errors.New("use distinct SecurityIDs and a different replacement price")
	}
	return p, nil
}
