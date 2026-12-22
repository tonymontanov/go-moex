package forts

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/internal/simba"
)

const (
	futureSession    = 7562
	alumID           = 7727697
	futureGeneration = 1778828347467646566
	definitionDelay  = 500 * time.Millisecond
)

var futureNow = time.Unix(0, futureGeneration).Add(5*time.Second + definitionDelay)

// Restore a synthetic four-report cycle from the filtered v8 capture.
// Packet zero is SequenceReset, followed by a spread and three outrights.
func futureFrames(t *testing.T, line byte, generation uint64) []SIMBAPacket {
	t.Helper()
	raw := loadInfoFixture(t)[:5]
	var frames []SIMBAPacket
	for i, data := range raw {
		sent := generation
		if i != 0 {
			sent += uint64(definitionDelay) + uint64(i)*100 + uint64(line-'A')
			binary.LittleEndian.PutUint32(data[24:], 4)
		}
		binary.LittleEndian.PutUint64(data[8:], sent)
		frames = append(frames, SIMBAPacket{
			Channel: SIMBAInstruments, Line: line, Received: time.Unix(0, int64(sent)+int64(line)), Data: data,
		})
	}
	return frames
}

func feedFuture(t *testing.T, d *FuturesDirectory, frames ...SIMBAPacket) {
	t.Helper()
	for _, frame := range frames {
		if err := d.HandlePacket(frame); err != nil {
			t.Fatal(err)
		}
	}
}

func requireDirectoryError(t *testing.T, d *FuturesDirectory, want error) {
	t.Helper()
	got, err := d.Lookup(futureSession, alumID, futureNow, 6*time.Second, nil)
	if !errors.Is(err, want) || got.Generation != 0 || got.A.Instrument.SecurityID != 0 || got.B.Instrument.SecurityID != 0 {
		t.Fatalf("got generation %d, err %v, want %v", got.Generation, err, want)
	}
}

func TestFuturesDirectoryIndependentDefinitions(t *testing.T) {
	var d FuturesDirectory
	a, b := futureFrames(t, 'A', futureGeneration), futureFrames(t, 'B', futureGeneration)
	feedFuture(t, &d, a...)
	requireDirectoryError(t, &d, ErrDirectoryIncomplete)
	feedFuture(t, &d, b...)
	if _, err := d.Lookup(futureSession, alumID, b[4].Received.Add(-time.Nanosecond), 5*time.Second, nil); !errors.Is(err, ErrDirectoryIncomplete) {
		t.Fatal("look-ahead to the final packet", err)
	}
	// Simulate reuse of both receive buffers and a later incremental.
	clear(a[3].Data)
	clear(b[3].Data)
	feedFuture(t, &d, SIMBAPacket{Channel: SIMBAInstrumentsIncremental, Line: 'B', Received: futureNow})
	f, err := d.BySymbol(futureSession, "ALUM-9.26", futureNow, 5*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	in := f.A.Instrument
	if f.Generation != futureGeneration || f.TotNumReports != 4 || f.A.Received != a[3].Received || f.B.Received != b[3].Received ||
		f.A.SendingTime != futureGeneration+uint64(definitionDelay)+300 || f.B.SendingTime != f.A.SendingTime+1 || f.A.MsgSeqNum != 3 ||
		f.B.Instrument.UpdatedAtNs != f.B.SendingTime || f.B.Instrument.SecurityID != alumID || in.SecurityID != alumID ||
		in.ExchangeTradingSessionID != futureSession || in.TradingSessionID != 3 || in.Symbol != "ANU6" || in.SecurityAltID != "ALUM-9.26" ||
		f.A.Present.StrikePrice || f.B.Present.StrikePrice || in.CFICode != "FCXCSX" || in.ContractMultiplierExact.String() != "100" || in.MinPriceIncrement.String() != "0.5" ||
		in.MinPriceIncrementAmount.String() != "3.65693" || f.LastTradingDay != 20260915 || f.ClearingDay != 20260915 ||
		f.ExpirationTime != 20260915110000000 || f.QuoteCurrency != (CurrencyEvidence{"USD", "SIMBA.Currency"}) ||
		f.SettlementCurrency != (CurrencyEvidence{}) || f.RefData != nil {
		t.Fatalf("incomplete evidence %+v", f)
	}
	f.A.Instrument.Events[0].Date = 0
	f.B.Instrument.Underlyings[0].Symbol = "changed"
	again, err := d.Lookup(futureSession, alumID, futureNow, 5*time.Second, nil)
	if err != nil || f.B.Instrument.Events[0].Date == 0 || again.A.Instrument.Events[0].Date == 0 ||
		f.A.Instrument.Underlyings[0].Symbol == "changed" || again.B.Instrument.Underlyings[0].Symbol == "changed" {
		t.Fatal("shared mutable definition", err)
	}
	head, err := d.BySymbol(futureSession, "HDM6", futureNow, 5*time.Second, nil)
	if err != nil || head.ExpirationTime != 0 || head.LastTradingDay != 20260618 || head.ClearingDay != 20260619 {
		t.Fatal("unconfirmed time or conflated dates", err, head)
	}
	if _, err := d.Lookup(futureSession, 7824845, futureNow, 5*time.Second, nil); !errors.Is(err, ErrInvalidFuture) {
		t.Fatal("spread accepted", err)
	}
	if _, err := d.Lookup(futureSession+1, alumID, futureNow, 5*time.Second, nil); !errors.Is(err, ErrDirectoryIncomplete) {
		t.Fatal("wrong session accepted", err)
	}
}

func TestFuturesDirectoryIncomplete(t *testing.T) {
	for name, damage := range map[string]func([]SIMBAPacket) []SIMBAPacket{
		"no reset":       func(b []SIMBAPacket) []SIMBAPacket { return b[1:] },
		"missing last":   func(b []SIMBAPacket) []SIMBAPacket { return b[:4] },
		"missing middle": func(b []SIMBAPacket) []SIMBAPacket { return append(b[:1], b[2:]...) },
		"duplicate ID": func(b []SIMBAPacket) []SIMBAPacket {
			binary.LittleEndian.PutUint32(b[4].Data[24+29:], alumID)
			return b
		},
		"different ID set": func(b []SIMBAPacket) []SIMBAPacket {
			binary.LittleEndian.PutUint32(b[4].Data[24+29:], 99)
			return b
		},
		"wrong total": func(b []SIMBAPacket) []SIMBAPacket {
			binary.LittleEndian.PutUint32(b[4].Data[24:], 3)
			return b
		},
		"mixed sessions": func(b []SIMBAPacket) []SIMBAPacket {
			binary.LittleEndian.PutUint32(b[1].Data[24+87:], futureSession+1)
			return b
		},
		"different reset boundary": func(b []SIMBAPacket) []SIMBAPacket {
			binary.LittleEndian.PutUint32(b[0].Data[24:], 2)
			for i := 1; i < len(b); i++ {
				binary.LittleEndian.PutUint32(b[i].Data, uint32(i+1))
			}
			return b
		},
	} {
		t.Run(name, func(t *testing.T) {
			var d FuturesDirectory
			feedFuture(t, &d, futureFrames(t, 'A', futureGeneration)...)
			feedFuture(t, &d, damage(futureFrames(t, 'B', futureGeneration))...)
			requireDirectoryError(t, &d, ErrDirectoryIncomplete)
		})
	}
	// The legacy Ready heuristic must never certify a filtered capture.
	var d FuturesDirectory
	for _, data := range loadInfoFixture(t) {
		if binary.LittleEndian.Uint16(data[6:])&simba.FlagIncrementalPacket != 0 {
			continue
		}
		for _, line := range []byte{'A', 'B'} {
			feedFuture(t, &d, SIMBAPacket{Channel: SIMBAInstruments, Line: line, Received: futureNow, Data: data})
		}
	}
	requireDirectoryError(t, &d, ErrDirectoryIncomplete)
}

func TestFuturesDirectoryGeneration(t *testing.T) {
	var d FuturesDirectory
	for _, line := range []byte{'A', 'B'} {
		feedFuture(t, &d, futureFrames(t, line, futureGeneration)...)
	}
	if _, err := d.Lookup(futureSession, alumID, futureNow, 6*time.Second, nil); err != nil {
		t.Fatal(err)
	}
	const next = futureGeneration + 1000000000
	feedFuture(t, &d, futureFrames(t, 'A', next)...)
	requireDirectoryError(t, &d, ErrDirectoryIncomplete)
	b := futureFrames(t, 'B', next)
	feedFuture(t, &d, b[:4]...)
	requireDirectoryError(t, &d, ErrDirectoryIncomplete)
	feedFuture(t, &d, b[4])
	if got, err := d.Lookup(futureSession, alumID, futureNow, 6*time.Second, nil); err != nil || got.Generation != next {
		t.Fatal(got, err)
	}
	bad := b[4]
	bad.Data = bytes.Clone(bad.Data[:20])
	if err := d.HandlePacket(bad); err == nil {
		t.Fatal("malformed packet accepted")
	}
	requireDirectoryError(t, &d, ErrDirectoryIncomplete)
}

func TestFuturesDirectoryStaleB(t *testing.T) {
	for _, mode := range []string{"received", "sent", "future"} {
		t.Run(mode, func(t *testing.T) {
			var d FuturesDirectory
			feedFuture(t, &d, futureFrames(t, 'A', futureGeneration)...)
			b := futureFrames(t, 'B', futureGeneration)
			// Keep each clock monotonic while only one of the two ages fails.
			for i := range b {
				switch mode {
				case "received":
					b[i].Received = b[i].Received.Add(-100 * time.Millisecond)
				case "sent":
					if i != 0 {
						sent := binary.LittleEndian.Uint64(b[i].Data[8:])
						binary.LittleEndian.PutUint64(b[i].Data[8:], sent-uint64(100*time.Millisecond))
					}
				case "future":
					b[i].Received = b[i].Received.Add(6 * time.Second)
				}
			}
			feedFuture(t, &d, b...)
			got, err := d.Lookup(futureSession, alumID, futureNow, 5*time.Second, nil)
			if !errors.Is(err, ErrDefinitionStale) || got.Generation != 0 {
				t.Fatal("accepted invalid age", got.Generation, err)
			}
		})
	}
}

func TestFuturesDirectoryMismatch(t *testing.T) {
	for _, off := range []int{4, 33, 58, 63, 77, 81, 82, 86, 115, 123, 179, 190, 242, 298, 314} {
		var d FuturesDirectory
		feedFuture(t, &d, futureFrames(t, 'A', futureGeneration)...)
		b := futureFrames(t, 'B', futureGeneration)
		b[3].Data[24+off] ^= 1
		feedFuture(t, &d, b...)
		requireDirectoryError(t, &d, ErrDefinitionMismatch)
	}
}

func TestFuturesDirectoryAmbiguousSymbol(t *testing.T) {
	var d FuturesDirectory
	for _, line := range []byte{'A', 'B'} {
		frames := futureFrames(t, line, futureGeneration)
		copy(frames[4].Data[24+4:], "ANU6")
		feedFuture(t, &d, frames...)
	}
	if _, err := d.BySymbol(futureSession, "ANU6", futureNow, 6*time.Second, nil); !errors.Is(err, ErrAmbiguousSymbol) {
		t.Fatal(err)
	}
	for _, id := range []int32{alumID, 7727694} {
		if got, err := d.Lookup(futureSession, id, futureNow, 6*time.Second, nil); err != nil || got.B.Instrument.SecurityID != id {
			t.Fatal(id, err)
		}
	}
}

func TestFuturesDirectoryReference(t *testing.T) {
	ref := plaza.FuturesDirectory{
		Life: 8, Online: futureNow,
		Contracts: []plaza.FuturesTerms{{Revision: 7, Session: futureSession, Instrument: alumID,
			Short: "ANU6", Symbol: "ALUM-9.26", Base: "ALUM", Tick: "0.50000", TickValue: "3.65693",
			TickCurrent: "1.00000", TickClearing: "2.00000", Size: "100.00000000", Mode: 1, LastTrade: "2026-09-15T00:00:00.000"}},
		Bases: []plaza.FuturesBase{{Revision: 2, Code: "ALUM", Currency: "USD", Rate: 6}},
	}
	for _, settle := range []string{"", "EUR"} {
		var d FuturesDirectory
		for _, line := range []byte{'A', 'B'} {
			frames := futureFrames(t, line, futureGeneration)
			copy(frames[3].Data[24+242:], settle)
			copy(frames[3].Data[24+179:], "CNY")
			feedFuture(t, &d, frames...)
		}
		f, err := d.Lookup(futureSession, alumID, futureNow, 6*time.Second, &ref)
		if err != nil || f.RefData == nil || f.RefData.Life != 8 || f.RefData.Contract != ref.Contracts[0] || f.RefData.Base != ref.Bases[0] ||
			f.BaseCurrency != (CurrencyEvidence{"USD", "REFDATA.fut_vcb.curr"}) || f.UnderlyingCurrency != (CurrencyEvidence{"CNY", "SIMBA.UnderlyingCurrency"}) ||
			f.SettlementCurrency.Code != settle || settle == "" && f.SettlementCurrency.Source != "" ||
			settle != "" && f.SettlementCurrency.Source != "SIMBA.SettlCurrency(120)" {
			t.Fatal("settlement must only come from its own field", f, err)
		}
		later := ref
		later.Online = futureNow.Add(time.Nanosecond)
		if _, err := d.Lookup(futureSession, alumID, futureNow, 6*time.Second, &later); !errors.Is(err, ErrRefDataMismatch) {
			t.Fatal("future REFDATA", err)
		}
		for i, change := range []func(*plaza.FuturesTerms){
			func(r *plaza.FuturesTerms) { r.Tick = "5e-1" },
			func(r *plaza.FuturesTerms) { r.TickValue = "1e2147483647" },
			func(r *plaza.FuturesTerms) { r.Size = "1E-2147483647" },
			func(r *plaza.FuturesTerms) { r.Tick = "0.500000" },
			func(r *plaza.FuturesTerms) { r.TickValue = "3.656930" },
			func(r *plaza.FuturesTerms) { r.Size = "100.000000000" },
			func(r *plaza.FuturesTerms) { r.Size = "000000100" },
			func(r *plaza.FuturesTerms) { r.Session++ }, func(r *plaza.FuturesTerms) { r.Instrument++ },
			func(r *plaza.FuturesTerms) { r.Short += "X" }, func(r *plaza.FuturesTerms) { r.Symbol += "Y" },
			func(r *plaza.FuturesTerms) { r.Mode++ }, func(r *plaza.FuturesTerms) { r.Tick = "0.50001" },
			func(r *plaza.FuturesTerms) { r.TickValue = "3.65692" }, func(r *plaza.FuturesTerms) { r.Size = "100.00000001" },
			func(r *plaza.FuturesTerms) { r.LastTrade = "2026-09-16T00:00:00.000" }, func(r *plaza.FuturesTerms) { r.Base = "missing" },
		} {
			bad := ref
			bad.Contracts = []plaza.FuturesTerms{ref.Contracts[0]}
			change(&bad.Contracts[0])
			got, err := d.Lookup(futureSession, alumID, futureNow, 6*time.Second, &bad)
			if !errors.Is(err, ErrRefDataMismatch) || got.Generation != 0 {
				t.Fatal("accepted inconsistent REFDATA", i, err)
			}
		}
	}
}

func TestFuturesDirectoryConcurrentRollover(t *testing.T) {
	var d FuturesDirectory
	a := futureFrames(t, 'A', futureGeneration)
	b := futureFrames(t, 'B', futureGeneration)
	feedFuture(t, &d, a...)
	feedFuture(t, &d, b...)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 200 {
			f, err := d.BySymbol(futureSession, "ANU6", futureNow, 6*time.Second, nil)
			if errors.Is(err, ErrDirectoryIncomplete) {
				continue
			}
			if err != nil || f.A.SendingTime != f.Generation+uint64(definitionDelay)+300 || f.B.SendingTime != f.A.SendingTime+1 {
				t.Errorf("mixed generation %d, A=%d B=%d err=%v", f.Generation, f.A.SendingTime, f.B.SendingTime, err)
				return
			}
		}
	}()
	for range 20 {
		for _, frames := range [][]SIMBAPacket{a, b} {
			for i := range frames {
				data := frames[i].Data
				binary.LittleEndian.PutUint64(data[8:], binary.LittleEndian.Uint64(data[8:])+1)
				frames[i].Received = frames[i].Received.Add(time.Nanosecond)
			}
			feedFuture(t, &d, frames...)
		}
	}
	<-done
	if got, err := d.Lookup(futureSession, alumID, futureNow, 6*time.Second, nil); err != nil || got.Generation != futureGeneration+20 {
		t.Fatal(got.Generation, err)
	}
}

// Keep the exchange timestamps and packet numbers from two actual resets.
// Only TotNumReports changes, to match the four retained definitions.
func TestFuturesDirectoryLostReset(t *testing.T) {
	raw := loadInfoFixture(t)
	le := binary.LittleEndian
	var cycles [][]SIMBAPacket
	for i, data := range raw {
		if le.Uint16(data[18:]) != simba.TemplateSequenceReset {
			continue
		}
		var cycle []SIMBAPacket
		for j, packet := range raw[i : i+5] {
			if j > 0 {
				le.PutUint32(packet[24:], 4)
			}
			sent := le.Uint64(packet[8:])
			cycle = append(cycle, SIMBAPacket{Channel: SIMBAInstruments, Received: time.Unix(0, int64(sent)), Data: packet})
		}
		cycles = append(cycles, cycle)
	}
	if len(cycles) < 3 {
		t.Fatal("expected three captured cycles")
	}
	at := cycles[1][4].Received
	t.Logf("reset interval %v", cycles[1][0].Received.Sub(cycles[0][0].Received))
	for split := 1; split <= 4; split++ {
		var d FuturesDirectory
		for _, line := range []byte{'A', 'B'} {
			for i, p := range cycles[0] {
				if i >= split {
					p = cycles[1][i]
				}
				p.Line = line
				feedFuture(t, &d, p)
			}
		}
		if f, err := d.Lookup(futureSession, alumID, at, 16*time.Second, nil); !errors.Is(err, ErrDirectoryIncomplete) {
			t.Errorf("split %d accepted generation %d: %v", split, f.Generation, err)
		}
		for _, p := range cycles[2] {
			for _, line := range []byte{'A', 'B'} {
				p.Line = line
				feedFuture(t, &d, p)
			}
		}
		f, err := d.Lookup(futureSession, alumID, cycles[2][4].Received, 16*time.Second, nil)
		if err != nil || f.Generation != uint64(cycles[2][0].Received.UnixNano()) {
			t.Fatal("failed to recover at next reset", err)
		}
	}
}

func TestFuturesDirectoryPacketGap(t *testing.T) {
	for _, clock := range []string{"sent", "received"} {
		for _, gap := range []time.Duration{-1, 0, time.Second, time.Second + 1} {
			var d FuturesDirectory
			feedFuture(t, &d, futureFrames(t, 'A', futureGeneration)...)
			b := futureFrames(t, 'B', futureGeneration)
			last, next := b[3], b[4]
			if clock == "sent" {
				sent := int64(binary.LittleEndian.Uint64(last.Data[8:]))
				binary.LittleEndian.PutUint64(next.Data[8:], uint64(sent+int64(gap)))
			} else {
				b[4].Received = last.Received.Add(gap)
			}
			feedFuture(t, &d, b...)
			got, err := d.Lookup(futureSession, alumID, futureNow, 6*time.Second, nil)
			if gap < 0 || gap > time.Second {
				if !errors.Is(err, ErrDirectoryIncomplete) || got.Generation != 0 {
					t.Fatalf("%s gap %v: got generation %d, err %v", clock, gap, got.Generation, err)
				}
			} else if err != nil {
				t.Fatalf("%s gap %v: %v", clock, gap, err)
			}
		}
	}
}

func TestFuturesDirectoryDecimalPresence(t *testing.T) {
	for _, present := range []bool{false, true} {
		var d FuturesDirectory
		for _, line := range []byte{'A', 'B'} {
			packets := futureFrames(t, line, futureGeneration)
			body := packets[3].Data[24:]
			var mantissa, price uint64
			if !present {
				mantissa = uint64(simba.NullDecimalMantissa)
				price = math.Float64bits(math.NaN()) // v8 SettlPrice
			}
			for _, offset := range []int{69, 91, 99, 107, 131, 139, 147, 155, 163, 171} {
				binary.LittleEndian.PutUint64(body[offset:], mantissa)
			}
			binary.LittleEndian.PutUint64(body[290:], price)
			feedFuture(t, &d, packets...)
		}
		f, err := d.Lookup(futureSession, alumID, futureNow, 6*time.Second, nil)
		if err != nil {
			t.Fatal(err)
		}
		want := FutureDecimalPresence{
			StrikePrice: present, ContractMultiplierExact: true, Volatility: present,
			HighLimitPx: present, LowLimitPx: present, MinPriceIncrement: true, MinPriceIncrementAmount: true,
			InitialMarginOnBuy: present, InitialMarginOnSell: present, InitialMarginSyntetic: present,
			TheorPrice: present, TheorPriceLimit: present, UnderlyingQty: present, SettlPrice: present,
		}
		for _, leg := range []FutureDefinition{f.A, f.B} {
			in := leg.Instrument
			if leg.Present != want || !in.StrikePrice.IsZero() || !in.HighLimitPx.IsZero() ||
				!in.InitialMarginOnBuy.IsZero() || !in.SettlPrice.IsZero() || !in.UnderlyingQty.IsZero() {
				t.Fatalf("present=%v: flags %+v", present, leg.Present)
			}
		}
	}
}

func TestReferenceDecimalBounds(t *testing.T) {
	for _, tc := range []struct {
		scale                         int
		maximum, overWidth, overScale string
	}{
		{5, "99999999999.99999", "000000000001", "1.000000"},
		{8, "99999999.99999999", "000000001", "1.000000000"},
	} {
		if !matchesReferenceDecimal(tc.maximum, tc.scale, decimal.RequireFromString(tc.maximum)) {
			t.Fatal("rejected maximum", tc.maximum)
		}
		for _, bad := range []string{tc.overWidth, tc.overScale, "", "1.", "1..0", ".1", "+1", " 1", "1E0", "1e-2147483647", "000000000000000001"} {
			if matchesReferenceDecimal(bad, tc.scale, decimal.NewFromInt(1)) {
				t.Fatal("accepted", bad, tc.scale)
			}
		}
	}
}
