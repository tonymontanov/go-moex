package twime_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestCertificationRedaction(t *testing.T) {
	m := twime.Establish{Credentials: "HIDDEN", Timestamp: 123, KeepaliveInterval: 1000}
	f, err := twime.NewReader(bytes.NewReader(m.Append(nil))).ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	line, err := twime.CertificationLine(f, m)
	if err != nil || line != "Establish (blockLength=32, templateId=5000, schemaId=19781, version=7, Timestamp=123, KeepaliveInterval=1000, Credentials='<redacted>')" {
		t.Fatal("unexpected establish format")
	}
	m.Timestamp++
	if line, err = twime.CertificationLine(f, m); err == nil || line != "" {
		t.Fatal("mismatch accepted")
	}
	f.Header.Version++
	m.Timestamp--
	if line, err = twime.CertificationLine(f, m); err == nil || line != "" {
		t.Fatal("wrong version accepted")
	}
}

// Модель сценария 2-1…2-5. Локальные инструменты, цены и дата условны.
func TestCertificationOrderFlow(t *testing.T) {
	g := twimetest.New(t)
	// Только локальная модель. Храним остатки по разделу и типу, включая
	// стороннюю заявку, которую ни одна команда затрагивать не должна.
	type key struct {
		account string
		kind    twime.SecurityType
	}
	foreign := key{"7654321", twime.SecurityTypeFuture}
	active := map[key]int32{foreign: 1}
	g.SetScript(func(g *twimetest.Gateway, f twime.Frame) bool {
		switch f.Template() {
		case twime.TemplateNewOrderSingle:
			kind := twime.SecurityTypeFuture
			if binary.LittleEndian.Uint32(f.Body[24:28]) == 227271 {
				kind = twime.SecurityTypeOption
			}
			active[key{string(f.Body[40:47]), kind}]++
		case twime.TemplateOrderMassCancelRequest:
			k := key{string(f.Body[18:25]), twime.SecurityType(f.Body[16])}
			n := active[k]
			delete(active, k)
			if active[foreign] != 1 || twime.Side(f.Body[17]) != twime.SideAllOrders {
				n = -1
			}
			g.Push(twime.OrderMassCancelResponse{ClOrdID: twimetest.ClOrdID(f), TotalAffectedOrders: n})
			return true
		}
		if f.Template() != twime.TemplateOrderCancelRequest {
			return false
		}
		id := twimetest.ClOrdID(f)
		if id == 108 {
			g.Push(twime.BusinessMessageReject{ClOrdID: id, OrdRejReason: 42})
		} else {
			active[key{string(f.Body[21:28]), twime.SecurityTypeFuture}]--
			g.Push(twime.OrderCancelResponse{ClOrdID: id, OrderID: int64(binary.LittleEndian.Uint64(f.Body[8:16])), OrderQty: 6, TradingSessionID: 6543})
		}
		return true
	})
	var wire, replay certWire
	var expected []twime.Marshaler
	s, l := dialTest(t, g, twime.Config{Dialer: wire.dial, KeepaliveInterval: time.Minute})
	g.Expect(twime.TemplateEstablish, time.Second)
	logLine := func(f twime.Frame, m twime.Marshaler) {
		t.Helper()
		line, err := twime.CertificationLine(f, m)
		if err != nil || strings.Contains(line, "5000061") {
			t.Fatal("unsafe or mismatched journal line", err)
		}
		if m.Template() != twime.TemplateRetransmitRequest {
			expected = append(expected, m)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var original []twime.Frame
	exchange := func(m twime.Marshaler, want uint16) twime.Frame {
		t.Helper()
		if err := s.Send(ctx, m); err != nil {
			t.Fatal(err)
		}
		logLine(g.Expect(m.Template(), time.Second), m)
		f := l.next(t, time.Second)
		var seq uint64
		if !twime.IsSessionTemplate(want) {
			original = append(original, f)
			seq = uint64(len(original))
		}
		if f.Template() != want || f.SeqNo != seq || f.Retransmitted {
			t.Fatalf("unexpected template %d at %d", f.Template(), f.SeqNo)
		}
		return f
	}
	place := func(m twime.NewOrderSingle) int64 {
		t.Helper()
		f := exchange(m, twime.TemplateNewOrderSingleResponse)
		a, err := f.NewOrderSingleResponse()
		if err != nil || a.OrderID <= 0 || a.ClOrdID != m.ClOrdID || a.SecurityID != m.SecurityID || a.Price != m.Price || a.Side != m.Side || a.OrderQty != m.OrderQty || a.ExpireDate != m.ExpireDate {
			t.Fatal("new order response", err)
		}
		logLine(f, a)
		return a.OrderID
	}
	future := nos(101)
	future.OrderQty = 5
	place(future)
	future.ClOrdID = 102
	future.OrderQty = 6
	future.TimeInForce = twime.TimeInForceGTD
	future.ExpireDate = twime.TimestampOf(time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC))
	id := place(future)
	c := twime.OrderCancelRequest{ClOrdID: 103, OrderID: id, SecurityID: future.SecurityID, Account: future.Account}
	f := exchange(c, twime.TemplateOrderCancelResponse)
	a, err := f.OrderCancelResponse()
	if err != nil || a.ClOrdID != c.ClOrdID || a.OrderID != id || a.OrderQty != future.OrderQty {
		t.Fatal("cancel response", err)
	}
	logLine(f, a)
	option := nos(104)
	option.SecurityID = 227271
	place(option)
	option.ClOrdID = 105
	option.OrderQty = 10
	prev := place(option)
	r := twime.OrderReplaceRequest{ClOrdID: 106, OrderID: prev, Price: option.Price + 100, OrderQty: option.OrderQty, SecurityID: option.SecurityID, Account: option.Account, ComplianceID: option.ComplianceID, Mode: twime.ReplaceModeDontChangeOrderQty}
	f = exchange(r, twime.TemplateOrderReplaceResponse)
	b, err := f.OrderReplaceResponse()
	if err != nil || b.ClOrdID != r.ClOrdID || b.PrevOrderID != prev || b.OrderID <= 0 || b.OrderID == prev || b.OrderQty != option.OrderQty || b.Price != r.Price {
		t.Fatal("replace response", err)
	}
	logLine(f, b)
	c.ClOrdID = 108
	f = exchange(c, twime.TemplateBusinessMessageReject)
	reject, err := f.BusinessMessageReject()
	if err != nil || reject.ClOrdID != c.ClOrdID || reject.OrdRejReason != 42 {
		t.Fatal("reject", err)
	}
	logLine(f, reject)
	if s.NextSeqNo() != g.NextSeq() || s.NextSeqNo() != uint64(len(original))+1 {
		t.Fatal("reject changed sequence")
	}
	for i, kind := range []twime.SecurityType{twime.SecurityTypeFuture, twime.SecurityTypeOption, twime.SecurityTypeFuture, twime.SecurityTypeOption} {
		m := twime.OrderMassCancelRequest{ClOrdID: 109 + uint64(i), SecurityID: twime.NullInt32, SecurityType: kind, Side: twime.SideAllOrders, Account: future.Account}
		f = exchange(m, twime.TemplateOrderMassCancelResponse)
		response, err := f.OrderMassCancelResponse()
		if err != nil || response.ClOrdID != m.ClOrdID || response.TotalAffectedOrders != [4]int32{1, 2, 0, 0}[i] {
			t.Fatalf("mass cancel %d: %+v %v", i, response, err)
		}
		logLine(f, response)
	}
	if err := s.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	g.Expect(twime.TemplateTerminate, time.Second)
	wire.verify(t, expected)
	expected = nil
	// После переподключения запрашиваем последние пять ответов, включая
	// замену и четыре массовых снятия. Отказ уровня сессии в этот диапазон не входит.
	from := g.NextSeq() - 5
	recovered, frames := dialTest(t, g, twime.Config{Dialer: replay.dial, NextSeqNo: from, KeepaliveInterval: time.Minute})
	g.Expect(twime.TemplateEstablish, time.Second)
	request := g.Expect(twime.TemplateRetransmitRequest, time.Second)
	logLine(request, twime.RetransmitRequest{Timestamp: binary.LittleEndian.Uint64(request.Body), FromSeqNo: from, Count: 5})
	for _, want := range original[from-1:] {
		got := frames.next(t, time.Second)
		if !got.Retransmitted || got.SeqNo != want.SeqNo || got.Header != want.Header || !bytes.Equal(got.Body, want.Body) {
			t.Fatalf("replay mismatch at %d", want.SeqNo)
		}
		switch got.Template() {
		case twime.TemplateOrderReplaceResponse:
			response, err := got.OrderReplaceResponse()
			if err != nil {
				t.Fatal(err)
			}
			logLine(got, response)
		case twime.TemplateOrderMassCancelResponse:
			response, err := got.OrderMassCancelResponse()
			if err != nil {
				t.Fatal(err)
			}
			logLine(got, response)
		default:
			t.Fatal("unexpected replay template")
		}
	}
	select {
	case <-recovered.Recovered():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if recovered.NextSeqNo() != g.NextSeq() {
		t.Fatal("cursor mismatch after replay")
	}
	if err := recovered.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	replay.verify(t, expected)
}
