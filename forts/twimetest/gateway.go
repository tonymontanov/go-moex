/*
FILE: forts/twimetest/gateway.go

DESCRIPTION:
A scriptable in-process TWIME gateway for tests (internal/twime and
forts/). It speaks the session layer the way the spec describes: answers
Establish with EstablishmentAck (or a configured EstablishmentReject),
numbers application messages from NextSeq, keeps a log for
RetransmitRequest (chunks of at most twime.MaxRetransmitCount), answers
client heartbeats with its own Sequence, answers Terminate with
Terminate(Finished) and closes. Trading requests get the obvious
response (NewOrderSingle → NewOrderSingleResponse with OrderID =
ClOrdID*10, cancel → OrderCancelResponse, replace →
OrderReplaceResponse, mass cancel → OrderMassCancelResponse) unless a
Script hook overrides it.

Not a matching engine: no book, no fills unless the test pushes them
with Push.
*/
package twimetest

import (
	"encoding/binary"
	"maps"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/internal/sbe"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// Frame lets external tests install scripts without importing internal/twime.
type Frame = twime.Frame

// ExecutionSingleReport is the same 7019 encoder used by the gateway.
// Use Push for live delivery or Record for a missed response.
type ExecutionSingleReport = twime.ExecutionSingleReport

// Sequence announces the next live number, including a gap after Record.
type Sequence = twime.Sequence

// Script and execution constants from the gateway schema.
const (
	SideBuy                       = twime.SideBuy
	SideSell                      = twime.SideSell
	TemplateEstablish             = twime.TemplateEstablish
	TemplateRetransmitRequest     = twime.TemplateRetransmitRequest
	TemplateNewOrderSingle        = twime.TemplateNewOrderSingle
	TemplateExecutionSingleReport = twime.TemplateExecutionSingleReport
)

// Script — optional per-request override. Return true to suppress the
// default response; use g.Push / g.Write to answer yourself.
type Script func(g *Gateway, f twime.Frame) (handled bool)

// Gateway — one listening fake gateway.
type Gateway struct {
	t        testing.TB
	ln       net.Listener
	stopOnce sync.Once
	stopErr  error
	stopping bool
	done     chan struct{}

	wire       sync.Mutex
	periodic   bool
	mu         sync.Mutex
	conn       net.Conn
	nextSeq    uint64
	log        map[uint64][]byte
	keepalive  uint32
	reject     *twime.EstablishmentRejectCode
	silent     bool
	floodEach  int
	tradingN   int
	script     Script
	observeNew func(AcceptedOrder) bool
	orders     map[int64]gatewayOrder

	inbound     chan twime.Frame
	established chan struct{}
	closed      chan struct{}
}

type gatewayOrder struct {
	total     int64
	remaining uint32
	link      int32
}

// Zero leaves on a successful calculation select 7017 instead of 7018.
func replacementLeaves(mode twime.ReplaceMode, requested, remaining uint32, filled int64) (uint32, bool) {
	if requested == twime.NullUint32 || filled < 0 {
		return 0, false
	}
	switch mode {
	case twime.ReplaceModeDontChangeOrderQty:
		return remaining, remaining > 0
	case twime.ReplaceModeChangeOrderQty:
		return requested, requested > 0
	case twime.ReplaceModeFixStyleReplace:
		return uint32(max(0, int64(requested)-filled)), requested > 0 && remaining > 0
	default:
		return 0, false
	}
}

// AcceptedOrder содержит значения полученного по TCP сообщения после приёма имитатором.
type AcceptedOrder struct {
	Account            string
	ClientID           uint64
	OrderID            int64
	LinkID, SecurityID int32
	Side               uint8
	PriceMantissa      int64
	Quantity           uint32
}

// OnAccepted наблюдает постановки в порядке приёма. Возврат false оставляет
// подтверждение в журнале TWIME Recovery без доставки в текущую сессию.
func (g *Gateway) OnAccepted(fn func(AcceptedOrder) bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.observeNew = fn
}

// New starts a gateway on 127.0.0.1:0 (closed on test cleanup).
func New(t testing.TB) *Gateway {
	t.Helper()
	g, err := newGateway(t)
	if err != nil {
		t.Fatal(err)
	}
	go g.acceptLoop()
	t.Cleanup(func() { _ = g.Close() })
	return g
}

func newGateway(t testing.TB) (*Gateway, error) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	return initGateway(t, ln), nil
}

// NewPipe connects one client to the normal gateway over an in-memory
// stream. Inbound still observes frames before any script or filtering.
func NewPipe(t testing.TB) (*Gateway, net.Conn) {
	t.Helper()
	g := initGateway(t, nil)
	return g, g.startPipe()
}

// RecoveryPipe serves a snapshot of the recorded frames over a fresh
// in-memory connection. Trading state and scripts stay on the original gateway.
func (g *Gateway) RecoveryPipe(t testing.TB) (*Gateway, net.Conn) {
	t.Helper()
	next := initGateway(t, nil)
	g.mu.Lock()
	next.log, next.nextSeq = maps.Clone(g.log), g.nextSeq
	g.mu.Unlock()
	return next, next.startPipe()
}

func (g *Gateway) startPipe() net.Conn {
	client, server := net.Pipe()
	g.conn = server
	go func() {
		defer close(g.done)
		g.serve(server)
		g.closed <- struct{}{}
	}()
	g.t.Cleanup(func() { _ = g.Close() })
	return client
}

func initGateway(t testing.TB, ln net.Listener) *Gateway {
	return &Gateway{
		t: t, ln: ln, nextSeq: 1, log: map[uint64][]byte{}, keepalive: 1000, done: make(chan struct{}),
		inbound: make(chan twime.Frame, 4096), established: make(chan struct{}, 1), closed: make(chan struct{}, 16),
	}
}

// Close останавливает приём и дожидается закрытия активной сессии.
func (g *Gateway) Close() error {
	g.stopOnce.Do(func() {
		g.mu.Lock()
		g.stopping = true
		c := g.conn
		g.mu.Unlock()
		if g.ln != nil {
			g.stopErr = g.ln.Close()
		}
		if c != nil {
			_ = c.Close()
		}
		<-g.done
	})
	return g.stopErr
}

// Addr — host:port to dial.
func (g *Gateway) Addr() string {
	if g.ln == nil {
		return "pipe"
	}
	return g.ln.Addr().String()
}

// SetNextSeq — the sequence number the next application message gets
// (and what EstablishmentAck announces).
func (g *Gateway) SetNextSeq(n uint64) { g.mu.Lock(); g.nextSeq = n; g.mu.Unlock() }

// NextSeq — current value.
func (g *Gateway) NextSeq() uint64 { g.mu.Lock(); defer g.mu.Unlock(); return g.nextSeq }

// SetKeepalive — KeepaliveInterval (ms) announced in EstablishmentAck.
func (g *Gateway) SetKeepalive(ms uint32) { g.mu.Lock(); g.keepalive = ms; g.mu.Unlock() }

// RejectEstablish — answer Establish with the given code.
func (g *Gateway) RejectEstablish(code twime.EstablishmentRejectCode) {
	g.mu.Lock()
	g.reject = &code
	g.mu.Unlock()
}

// SetSilent — stop answering heartbeats (simulates a dead gateway).
func (g *Gateway) SetSilent(v bool) { g.mu.Lock(); g.silent = v; g.mu.Unlock() }

// SetFloodEach — every n-th trading message is answered with FloodReject
// (PenaltyRemain 300 ms); 0 disables.
func (g *Gateway) SetFloodEach(n int) { g.mu.Lock(); g.floodEach = n; g.mu.Unlock() }

// SetScript — install a per-request hook.
func (g *Gateway) SetScript(s Script) { g.mu.Lock(); g.script = s; g.mu.Unlock() }

// Inbound — every client frame (Body copied), including heartbeats.
func (g *Gateway) Inbound() <-chan twime.Frame { return g.inbound }

// Closed — signalled when a client connection ends.
func (g *Gateway) Closed() <-chan struct{} { return g.closed }

func (g *Gateway) acceptLoop() {
	defer close(g.done)
	for {
		c, err := g.ln.Accept()
		if err != nil {
			return
		}
		g.mu.Lock()
		if g.stopping {
			g.mu.Unlock()
			_ = c.Close()
			return
		}
		g.conn = c
		g.mu.Unlock()
		g.serve(c)
		select {
		case g.closed <- struct{}{}:
		default:
		}
	}
}

// Write sends raw bytes to the connected client.
func (g *Gateway) Write(b []byte) {
	g.mu.Lock()
	c := g.conn
	g.mu.Unlock()
	if c != nil {
		_, _ = c.Write(b)
	}
}

// Push records and delivers a frame. Session messages have no sequence.
func (g *Gateway) Push(m twime.Marshaler) uint64 {
	return g.publish(m, true)
}

// Record имитирует недоставленный ответ. Сессионный отказ невозможно
// получить при восстановлении, поэтому для него возвращаем 0.
func (g *Gateway) Record(m twime.Marshaler) uint64 {
	return g.publish(m, false)
}

func (g *Gateway) publish(m twime.Marshaler, deliver bool) uint64 {
	if twime.IsSessionTemplate(m.Template()) {
		if deliver {
			g.Write(m.Append(nil))
		}
		return 0
	}
	frame := m.Append(nil)
	g.wire.Lock()
	defer g.wire.Unlock()
	g.mu.Lock()
	seq := g.nextSeq
	g.log[seq] = frame
	g.nextSeq++
	// Use the reported remainder so a repeated fill cannot count twice.
	if m.Template() == twime.TemplateExecutionSingleReport && len(g.orders) != 0 && len(frame) >= sbe.HeaderSize {
		if r, err := twime.DecodeExecutionSingleReport(frame[sbe.HeaderSize:]); err == nil {
			if o, ok := g.orders[r.OrderID]; ok && r.OrderQty < o.remaining {
				o.remaining = r.OrderQty
				g.orders[r.OrderID] = o
			}
		}
	}
	c := g.conn
	g.mu.Unlock()
	if deliver && c != nil {
		_, _ = c.Write(frame)
	}
	return seq
}

// Drop closes the client connection without a Terminate.
func (g *Gateway) Drop() {
	g.mu.Lock()
	c := g.conn
	g.mu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

// Expect waits for the next client frame of the given template, skipping
// heartbeats and failing on anything else.
func (g *Gateway) Expect(template uint16, timeout time.Duration) twime.Frame {
	g.t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case f := <-g.inbound:
			if f.Template() == template {
				return f
			}
			if f.Template() == twime.TemplateSequence {
				continue
			}
			g.t.Fatalf("gateway got %s, want %s", twime.TemplateName(f.Template()), twime.TemplateName(template))
		case <-deadline:
			g.t.Fatalf("gateway timed out waiting for %s", twime.TemplateName(template))
		}
	}
}

// ClOrdID — the ClOrdID field of any client application frame (always
// at offset 0 in the schema).
func ClOrdID(f twime.Frame) uint64 { return binary.LittleEndian.Uint64(f.Body[0:8]) }

// Формируем ответ целиком под одной блокировкой. Если в журнале нет
// хотя бы одного сообщения, нельзя обещать клиенту полный Count.
func (g *Gateway) retransmit(request twime.RetransmitRequest) []byte {
	from, count := request.FromSeqNo, request.Count
	g.mu.Lock()
	defer g.mu.Unlock()
	if from == 0 || count == 0 || count > twime.MaxRetransmitCount || from >= g.nextSeq || uint64(count) > g.nextSeq-from {
		return nil
	}
	out := twime.Retransmission{NextSeqNo: from, RequestTimestamp: request.Timestamp, Count: count}.Append(nil)
	for i := uint64(0); i < uint64(count); i++ {
		msg := g.log[from+i]
		if len(msg) == 0 {
			return nil
		}
		out = append(out, msg...)
	}
	return out
}

// Курсор и запись Sequence образуют одну операцию относительно Push.
// Сокет относится к конкретному входу, поздний тик не попадёт в новый сеанс.
func (g *Gateway) sequence(c net.Conn, stop <-chan struct{}) {
	g.wire.Lock()
	defer g.wire.Unlock()
	select {
	case <-stop:
		return
	default:
	}
	g.mu.Lock()
	silent, next := g.silent, g.nextSeq
	g.mu.Unlock()
	if !silent {
		_, _ = c.Write(twime.Sequence{NextSeqNo: next}.Append(nil))
	}
}

func (g *Gateway) serve(c net.Conn) {
	var wg sync.WaitGroup
	defer wg.Wait()
	stop := make(chan struct{})
	end := sync.OnceFunc(func() { close(stop) })
	defer end()
	started := false
	defer c.Close()
	rd := twime.NewReader(c)
	for {
		f, err := rd.ReadFrame()
		if err != nil {
			return
		}
		switch f.Template() {
		case twime.TemplateEstablish:
			if len(f.Body) < twime.BlockLengthEstablish {
				return
			}
		case twime.TemplateRetransmitRequest:
			if len(f.Body) < twime.BlockLengthRetransmitRequest {
				return
			}
		case twime.TemplateNewOrderSingle:
			if len(f.Body) < twime.BlockLengthNewOrderSingle {
				return
			}
		case twime.TemplateOrderCancelRequest, twime.TemplateOrderIcebergCancelRequest:
			if len(f.Body) < twime.BlockLengthOrderCancelRequest {
				return
			}
		case twime.TemplateOrderReplaceRequest:
			if len(f.Body) < twime.BlockLengthOrderReplaceRequest {
				return
			}
		default:
			if twime.IsTradingTemplate(f.Template()) && len(f.Body) < 8 {
				return
			}
		}
		cp := f
		cp.Body = append([]byte(nil), f.Body...)
		select {
		case g.inbound <- cp:
		default:
		}
		g.mu.Lock()
		script := g.script
		g.mu.Unlock()
		if script != nil && script(g, cp) {
			continue
		}
		switch f.Template() {
		case twime.TemplateEstablish:
			ts := binary.LittleEndian.Uint64(f.Body[0:8])
			g.mu.Lock()
			rej := g.reject
			next := g.nextSeq
			ka := g.keepalive
			g.mu.Unlock()
			if rej != nil {
				g.Write(twime.EstablishmentReject{RequestTimestamp: ts, Code: *rej}.Append(nil))
				return
			}
			g.Write(twime.EstablishmentAck{RequestTimestamp: ts, KeepaliveInterval: ka, NextSeqNo: next}.Append(nil))
			if g.periodic && !started && ka > 0 {
				started = true
				wg.Add(1)
				go func() {
					defer wg.Done()
					tick := time.NewTicker(time.Duration(ka) * time.Millisecond / 2)
					defer tick.Stop()
					for {
						select {
						case <-stop:
							return
						case <-tick.C:
							g.sequence(c, stop)
						}
					}
				}()
			}
			select {
			case g.established <- struct{}{}:
			default:
			}
		case twime.TemplateSequence:
			g.sequence(c, stop)
		case twime.TemplateRetransmitRequest:
			out := g.retransmit(twime.RetransmitRequest{
				Timestamp: binary.LittleEndian.Uint64(f.Body),
				FromSeqNo: binary.LittleEndian.Uint64(f.Body[8:16]),
				Count:     binary.LittleEndian.Uint32(f.Body[16:20]),
			})
			if out == nil {
				g.Write(twime.Terminate{Code: twime.TerminationReRequestOutOfBounds}.Append(nil))
				return
			}
			g.Write(out)
		case twime.TemplateTerminate:
			end()
			wg.Wait()
			g.Write(twime.Terminate{Code: twime.TerminationFinished}.Append(nil))
			return
		default:
			if !twime.IsTradingTemplate(f.Template()) {
				continue
			}
			g.mu.Lock()
			g.tradingN++
			flood := g.floodEach > 0 && g.tradingN%g.floodEach == 0
			g.mu.Unlock()
			clOrdID := ClOrdID(cp)
			if flood {
				g.Write(twime.FloodReject{ClOrdID: clOrdID, QueueSize: 31, PenaltyRemain: 300_000}.Append(nil))
				continue
			}
			g.defaultResponse(cp, clOrdID)
		}
	}
}

func (g *Gateway) defaultResponse(f twime.Frame, clOrdID uint64) {
	now := twime.TimestampOf(time.Now())
	switch f.Template() {
	case twime.TemplateNewOrderSingle:
		b := f.Body
		ack := twime.NewOrderSingleResponse{
			ClOrdID:          clOrdID,
			Timestamp:        now,
			ExpireDate:       binary.LittleEndian.Uint64(b[8:16]),
			OrderID:          int64(clOrdID) * 10,
			Flags:            twime.FlagDay,
			Price:            int64(binary.LittleEndian.Uint64(b[16:24])),
			SecurityID:       int32(binary.LittleEndian.Uint32(b[24:28])),
			OrderQty:         binary.LittleEndian.Uint32(b[32:36]),
			TradingSessionID: 6543,
			ClOrdLinkID:      int32(binary.LittleEndian.Uint32(b[28:32])),
			Side:             twime.Side(b[38]),
			ComplianceID:     twime.ComplianceID(b[36]),
		}
		g.mu.Lock()
		if g.orders == nil {
			g.orders = make(map[int64]gatewayOrder)
		}
		g.orders[ack.OrderID] = gatewayOrder{total: int64(ack.OrderQty), remaining: ack.OrderQty, link: ack.ClOrdLinkID}
		observe := g.observeNew
		g.mu.Unlock()
		if observe != nil && !observe(AcceptedOrder{Account: string(b[40:47]), ClientID: ack.ClOrdID, OrderID: ack.OrderID, LinkID: ack.ClOrdLinkID, SecurityID: ack.SecurityID, Side: uint8(ack.Side), PriceMantissa: ack.Price, Quantity: ack.OrderQty}) {
			g.Record(ack)
		} else {
			g.Push(ack)
		}
	case twime.TemplateOrderCancelRequest, twime.TemplateOrderIcebergCancelRequest:
		g.Push(twime.OrderCancelResponse{ClOrdID: clOrdID, Timestamp: now,
			OrderID: int64(binary.LittleEndian.Uint64(f.Body[8:16])), Flags: twime.FlagCancel, OrderQty: 1,
			TradingSessionID: 6543})
	case twime.TemplateOrderReplaceRequest:
		b := f.Body
		prev := int64(binary.LittleEndian.Uint64(b[8:16]))
		requested := binary.LittleEndian.Uint32(b[24:28])
		link := int32(binary.LittleEndian.Uint32(b[28:32]))
		g.mu.Lock()
		old := g.orders[prev]
		filled := old.total - int64(old.remaining)
		qty, ok := replacementLeaves(twime.ReplaceMode(b[37]), requested, old.remaining, filled)
		if !ok {
			g.mu.Unlock()
			g.Push(twime.BusinessMessageReject{ClOrdID: clOrdID, Timestamp: now, OrdRejReason: 1})
			return
		}
		delete(g.orders, prev)
		if qty == 0 {
			g.mu.Unlock()
			g.Push(twime.OrderCancelResponse{ClOrdID: clOrdID, Timestamp: now, OrderID: prev, Flags: twime.FlagCancel,
				OrderQty: old.remaining, TradingSessionID: AccountSession, ClOrdLinkID: old.link})
			return
		}
		if g.orders == nil {
			g.orders = make(map[int64]gatewayOrder)
		}
		g.orders[prev+1] = gatewayOrder{total: filled + int64(qty), remaining: qty, link: link}
		g.mu.Unlock()
		g.Push(twime.OrderReplaceResponse{ClOrdID: clOrdID, Timestamp: now, OrderID: prev + 1, PrevOrderID: prev,
			Flags: twime.FlagReplace, Price: int64(binary.LittleEndian.Uint64(b[16:24])),
			OrderQty: qty, TradingSessionID: 6543,
			ClOrdLinkID:  link,
			ComplianceID: twime.ComplianceID(b[36])})
	case twime.TemplateOrderMassCancelRequest:
		g.Push(twime.OrderMassCancelResponse{ClOrdID: clOrdID, Timestamp: now, TotalAffectedOrders: 0})
	default:
		g.Push(twime.BusinessMessageReject{ClOrdID: clOrdID, Timestamp: now, OrdRejReason: 1})
	}
}
