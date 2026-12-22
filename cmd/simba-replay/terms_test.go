package main

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/internal/simba"
)

func surveyDefinition() []byte {
	const root = 346
	le := binary.LittleEndian
	p := append(replayWire(1, 150, 0, 29), make([]byte, root+15+32+4)...)
	le.PutUint16(p[4:], uint16(len(p)))
	le.PutUint16(p[16:], root)
	body := p[24:]
	le.PutUint32(body, 1)
	copy(body[4:], "Si-12.26")
	le.PutUint32(body[29:], 42)
	copy(body[33:], "SiZ6")
	body[58] = '8'
	copy(body[59:], "FUT")
	copy(body[63:], "FFXXSX")
	le.PutUint64(body[77:], 123456789)
	body[85] = byte(simba.TradingStatusReadyToTrade)
	copy(body[86:], "RUB")
	body[89], body[90] = 'F', 3
	le.PutUint32(body[91:], 7)
	le.PutUint64(body[119:], 100)
	le.PutUint64(body[127:], 100000)
	copy(body[183:], "USD")
	le.PutUint64(body[186:], 0x80000)
	le.PutUint32(body[294:], 1)
	copy(body[root:], []byte{33, 0, 0, 37, 0, 0, 33, 0, 0, 35, 0, 0, 16, 0, 2})
	events := body[root+15:]
	le.PutUint32(events, 7)
	le.PutUint32(events[4:], 20261217)
	le.PutUint32(events[16:], 101)
	le.PutUint32(events[20:], 20261218)
	le.PutUint64(events[24:], 20261217190000000)
	return p
}

func scanDefinitions(t *testing.T, a, b []byte, ref *plaza.FuturesDirectory, end uint64) *candidate {
	t.Helper()
	le := binary.LittleEndian
	reset := append(replayWire(3, 100, 0, simba.TemplateSequenceReset), 1, 0, 0, 0)
	le.PutUint16(reset[4:], uint16(len(reset)))
	le.PutUint16(reset[16:], 4)
	var archive bytes.Buffer
	write := func(group, line byte, at uint64, packet []byte) {
		var h [12]byte
		h[0], h[1] = group, line
		le.PutUint16(h[2:], uint16(len(packet)))
		le.PutUint64(h[4:], at)
		archive.Write(h[:])
		archive.Write(packet)
	}
	write(83, 'A', 110, reset)
	write(83, 'B', 120, reset)
	write(83, 'A', 170, a)
	if b != nil {
		write(83, 'B', 180, b)
	}
	write(81, 'A', end, replayWire(21, end, 7, 1))
	r := surveyReport{Instruments: map[int32]*candidate{}, reference: ref}
	if err := r.scan(&archive, 81); err != nil {
		t.Fatal(err)
	}
	return r.get(42)
}

func TestSurveyAgreesOnBothDefinitions(t *testing.T) {
	a, b := surveyDefinition(), surveyDefinition()
	binary.LittleEndian.PutUint64(b[8:], 151)
	c := scanDefinitions(t, a, b, nil, 200)
	if !c.agreeTerms() || c.Terms == nil || c.DefinitionNS != [2]uint64{170, 180} || c.DefinitionSentNS != [2]uint64{150, 151} ||
		c.Terms.Generation != 100 || c.Terms.ContractSize != "1.23456789" || c.Terms.PriceTick != "0.001" ||
		c.Terms.TickValue != "1" || c.Terms.LastTradingDay != 20261217 || c.Terms.ExpirationDay != 20261218 ||
		c.Terms.ClearingDay != 20261218 || !c.Terms.ExactTime || c.Terms.ExpirationTime != 20261217190000000 ||
		c.Terms.SecurityType != "FUT" || c.Terms.Quote != "RUB" || c.Terms.SettleCurrency != "" || c.Terms.SettleCurrencySource != "" {
		t.Fatal(c, c.Terms)
	}
	for name, offset := range map[string]int{
		"contract size": 77, "tick value": 127, "clearing day": 346 + 15 + 20, "settlement": 238, "status": 85,
		"type": 59, "CFI": 63, "expiration time": 346 + 15 + 24, "quote": 86, "underlying currency": 183,
	} {
		t.Run(name, func(t *testing.T) {
			b := bytes.Clone(a)
			b[24+offset] ^= 1
			c := scanDefinitions(t, a, b, nil, 200)
			if c.agreeTerms() || c.Terms != nil || c.Result != "definition_mismatch" {
				t.Fatal("accepted inconsistent directory", c)
			}
		})
	}
}

func TestSurveyRejectsUnconfirmedDefinitions(t *testing.T) {
	a := surveyDefinition()
	incomplete := bytes.Clone(a)
	binary.LittleEndian.PutUint32(incomplete[24:], 2)
	invalid := bytes.Clone(a)
	binary.LittleEndian.PutUint64(invalid[24+119:], uint64(simba.NullDecimalMantissa))
	for _, tc := range []struct {
		a, b []byte
		end  uint64
		want string
	}{
		{a, nil, 200, "definition_incomplete"},
		{incomplete, incomplete, 200, "definition_incomplete"},
		{invalid, invalid, 200, "definition_mismatch"},
		{a, a, uint64(defaultDefinitionAge) + 171, "definition_stale"},
	} {
		c := scanDefinitions(t, tc.a, tc.b, nil, tc.end)
		if c.agreeTerms() || c.Terms != nil || c.Result != tc.want {
			t.Fatal(c, tc.want)
		}
	}
}

func TestSurveyReference(t *testing.T) {
	ref := &plaza.FuturesDirectory{
		Life: 1, Online: time.Unix(0, 120),
		Contracts: []plaza.FuturesTerms{{Revision: 5, Session: 7, Instrument: 42, Symbol: "Si-12.26", Short: "SiZ6",
			Base: "Si", Mode: 1, Size: "1.23456789", Tick: "0.001", TickValue: "1"}},
		Bases: []plaza.FuturesBase{{Revision: 6, Code: "Si", Currency: "RUB"}},
	}
	a := surveyDefinition()
	c := scanDefinitions(t, a, a, ref, 200)
	if !c.agreeTerms() || c.Terms.RefData == nil || c.Terms.BaseCurrency != "RUB" || c.Terms.SettleCurrency != "" {
		t.Fatal(c)
	}
	for _, revisions := range [][2]int64{{0, 6}, {5, 0}, {-1, 6}, {5, -1}} {
		ref.Contracts[0].Revision, ref.Bases[0].Revision = revisions[0], revisions[1]
		bad := scanDefinitions(t, a, a, ref, 200)
		if bad.Terms != nil || bad.Result != "refdata_mismatch" {
			t.Errorf("accepted revisions %v", revisions)
		}
	}
	ref.Contracts[0].Revision, ref.Bases[0].Revision = 5, 6
	ref.Contracts[0].Size = "1.23456788"
	c = scanDefinitions(t, a, a, ref, 200)
	if c.agreeTerms() || c.Terms != nil || c.Result != "refdata_mismatch" {
		t.Fatal(c)
	}
}
