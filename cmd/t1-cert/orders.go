package main

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/tonymontanov/go-moex/internal/twime"
)

const orderTimeout = 10 * time.Second

// Only one request is outstanding. Register the expected reply before Send, as the
// gateway may reply before the write returns. The reader must never wait.
type orderWait struct {
	template uint16
	id       uint64
	reply    chan orderReply
	cancels  []twime.OrderCancelResponse
}

// The reader publishes the prefix of executions through the acknowledgement
// and the individual cancels collected for this mass cancel only.
type orderReply struct {
	twime.Application
	fills   []twime.ExecutionSingleReport
	cancels []twime.OrderCancelResponse
}

type orderFlow struct {
	session *twime.Session
	journal *twime.Journal
	wait    atomic.Pointer[orderWait]
	fills   []twime.ExecutionSingleReport // append-only, owned by the reader
}

func (o *orderFlow) onApplication(a twime.Application) {
	if a.TemplateID == twime.TemplateExecutionSingleReport {
		// A fill may precede the new order acknowledgement or arrive between steps.
		o.fills = append(o.fills, a.Execution)
		return
	}
	w := o.wait.Load()
	if w == nil {
		return
	}
	if w.template == twime.TemplateOrderMassCancelResponse && a.TemplateID == twime.TemplateOrderCancelResponse {
		w.cancels = append(w.cancels, a.Cancel)
		return
	}
	if a.TemplateID != w.template {
		return
	}
	var id uint64
	switch a.TemplateID {
	case twime.TemplateNewOrderSingleResponse:
		id = a.NewOrder.ClOrdID
	case twime.TemplateOrderCancelResponse:
		id = a.Cancel.ClOrdID
	case twime.TemplateOrderReplaceResponse:
		id = a.Replace.ClOrdID
	case twime.TemplateOrderMassCancelResponse:
		id = a.MassCancel.ClOrdID
	}
	if id == w.id && o.wait.CompareAndSwap(w, nil) {
		w.reply <- orderReply{Application: a, fills: o.fills, cancels: w.cancels}
	}
}

func orderReject(f twime.Frame) error {
	switch f.Template() {
	case twime.TemplateBusinessMessageReject:
		r, err := f.BusinessMessageReject()
		if err != nil {
			return err
		}
		return fmt.Errorf("BusinessMessageReject ClOrdID=%d OrdRejReason=%d", r.ClOrdID, r.OrdRejReason)
	case twime.TemplateSessionReject:
		r, err := f.SessionReject()
		if err != nil {
			return err
		}
		return fmt.Errorf("SessionReject ClOrdID=%d RefTagID=%d Reason=%d", r.ClOrdID, r.RefTagID, r.Reason)
	case twime.TemplateFloodReject:
		r, err := f.FloodReject()
		if err != nil {
			return err
		}
		return fmt.Errorf("FloodReject ClOrdID=%d PenaltyRemain=%d", r.ClOrdID, r.PenaltyRemain)
	default:
		return fmt.Errorf("unexpected TWIME template %d", f.Template())
	}
}

func exerciseOrders(ctx context.Context, cfg twime.Config, p orderParams) (result, error) {
	out := result{Mode: "orders"}
	if !cfg.Journal.Guarded() {
		return out, errors.New("orders requires a guarded TWIME journal")
	}
	if cfg.Credentials == "" || cfg.Dialer == nil || cfg.NextSeqNo != 0 || cfg.Apply != nil || cfg.OnApplication != nil || cfg.Handler != nil {
		return out, errors.New("missing isolated TWIME configuration")
	}
	steps, reject := context.WithCancelCause(ctx)
	defer reject(nil)
	flow := orderFlow{journal: cfg.Journal}
	cfg.Addr = trade
	cfg.OnApplication = flow.onApplication
	cfg.Handler = func(f twime.Frame) { reject(orderReject(f)) }
	s, err := twime.Dial(ctx, cfg)
	if err != nil {
		return finishExercise(out, err, cfg.Journal)
	}
	out.Connections = 1
	out.First = s.InitialNextSeqNo()
	flow.session = s
	stop := context.AfterFunc(ctx, func() { _ = s.Close() })
	err = flow.run(steps, p)
	// A refused or timed-out order is never retried. Give a live session
	// its own deadline to exchange Terminate even after a step failed.
	end, cancel := context.WithTimeout(ctx, orderTimeout)
	endErr := s.Terminate(end)
	cancel()
	stop()
	_ = s.Close()
	out.Count = s.NextSeqNo() - out.First
	return finishExercise(out, errors.Join(err, endErr), cfg.Journal)
}

// A reject can arrive before Send returns. Preserve its cause while the
// session enforces the step deadline independently on the socket.
func (o *orderFlow) send(ctx context.Context, req twime.Marshaler) error {
	err := o.session.Send(ctx, req)
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}

func (o *orderFlow) exchange(ctx context.Context, req twime.Marshaler, id uint64, want uint16) (orderReply, error) {
	var empty orderReply
	// Keep protective cancels available. finishExercise still reports journal failures.
	template := req.Template()
	if template != twime.TemplateOrderCancelRequest && template != twime.TemplateOrderMassCancelRequest {
		if _, err := o.journal.Snapshot(); err != nil {
			return empty, err
		}
	}
	step, cancel := context.WithTimeout(ctx, orderTimeout)
	defer cancel()
	w := &orderWait{template: want, id: id, reply: make(chan orderReply, 1)}
	o.wait.Store(w)
	defer o.wait.Store(nil)
	if err := o.send(step, req); err != nil {
		return empty, fmt.Errorf("sending %s ClOrdID=%d: %w", twime.TemplateName(template), id, err)
	}
	select {
	case a := <-w.reply:
		return a, context.Cause(step)
	case <-step.Done():
		return empty, fmt.Errorf("waiting for %s ClOrdID=%d: %w", twime.TemplateName(want), id, context.Cause(step))
	case <-o.session.Done():
		return empty, errors.Join(errors.New("session ended before response"), o.session.Err(), context.Cause(step))
	}
}

// Биржа нормализует GTD ExpireDate к началу суток UTC той же даты
// (например, 28.12 23:59:59 МСК -> 28.12 00:00:00 UTC). День заявки
// возвращается как NullTimestamp.
func sameExpireDate(requested, response uint64) bool {
	if requested == twime.NullTimestamp || response == twime.NullTimestamp {
		return requested == response
	}
	return twime.TimeOf(requested).UTC().Format(time.DateOnly) ==
		twime.TimeOf(response).UTC().Format(time.DateOnly)
}

func (o *orderFlow) run(ctx context.Context, p orderParams) error {
	beat, done := context.WithTimeout(ctx, orderTimeout)
	err := o.send(beat, twime.Sequence{NextSeqNo: twime.NullUint64})
	done()
	if err != nil {
		return fmt.Errorf("Sequence: %w", err)
	}
	id := uint64(time.Now().UnixMicro())
	issued := make(map[orderKey]bool)
	place := func(security int32, price int64, qty uint32, tif twime.TimeInForce, expiry uint64) (placedOrder, error) {
		id++
		m := twime.NewOrderSingle{
			ClOrdID: id, Account: p.account, SecurityID: security, Price: price, OrderQty: qty,
			Side: twime.SideBuy, TimeInForce: tif, ExpireDate: expiry, ComplianceID: twime.ComplianceNotAvailable,
		}
		a, err := o.exchange(ctx, m, id, twime.TemplateNewOrderSingleResponse)
		if err != nil {
			return placedOrder{}, err
		}
		r := a.NewOrder
		key := orderKey{r.TradingSessionID, r.OrderID}
		if r.TradingSessionID <= 0 || r.TradingSessionID == twime.NullInt32 ||
			r.OrderID <= 0 || r.OrderID == twime.NullInt64 || issued[key] || r.SecurityID != security || r.Price != price ||
			r.OrderQty != qty || r.Side != m.Side || !sameExpireDate(expiry, r.ExpireDate) {
			return placedOrder{}, fmt.Errorf("inconsistent NewOrderSingleResponse ClOrdID=%d", id)
		}
		issued[key] = true
		return placedOrder{orderKey: key, client: id, security: security, qty: qty}, nil
	}
	day, err := place(p.futureID, p.futurePrice, 5, twime.TimeInForceDay, twime.NullTimestamp)
	if err != nil {
		return fmt.Errorf("2-1: %w", err)
	}
	future, err := place(p.futureID, p.futurePrice, 6, twime.TimeInForceGTD, p.expireDate)
	if err != nil {
		return fmt.Errorf("2-2: %w", err)
	}
	// Template 6006 has neither Side nor OrderQty. Cancel the six-lot GTD
	// buy by its assigned OrderID and check the cancelled quantity in 7017.
	id++
	cancel := twime.OrderCancelRequest{ClOrdID: id, OrderID: future.order, SecurityID: p.futureID, Account: p.account}
	a, err := o.exchange(ctx, cancel, id, twime.TemplateOrderCancelResponse)
	if err != nil {
		return fmt.Errorf("2-3: %w", err)
	}
	c := a.Cancel
	left, err := future.remainder(a.fills)
	if err != nil {
		return fmt.Errorf("2-3: %w", err)
	}
	if c.OrderID != future.order || c.TradingSessionID != future.session || c.OrderQty != future.qty || left != future.qty ||
		!c.AddressedCancel() {
		return errors.New("2-3: expected cancellation of the six-lot GTD order")
	}
	single, err := place(p.optionID, p.optionPrice, 1, twime.TimeInForceDay, twime.NullTimestamp)
	if err != nil {
		return fmt.Errorf("2-4: %w", err)
	}
	option, err := place(p.optionID, p.optionPrice, 10, twime.TimeInForceDay, twime.NullTimestamp)
	if err != nil {
		return fmt.Errorf("2-5 new: %w", err)
	}
	id++
	replace := twime.OrderReplaceRequest{
		ClOrdID: id, OrderID: option.order, SecurityID: p.optionID, Account: p.account, Price: p.replacePrice,
		OrderQty: 10, Mode: twime.ReplaceModeDontChangeOrderQty, ComplianceID: twime.ComplianceNotAvailable,
	}
	a, err = o.exchange(ctx, replace, id, twime.TemplateOrderReplaceResponse)
	if err != nil {
		return fmt.Errorf("2-5 replace: %w", err)
	}
	// Mode 0 carries the predecessor's working remainder into the new OrderID.
	// Include fills received while the replacement was in flight.
	left, err = option.remainder(a.fills)
	if err != nil {
		return fmt.Errorf("2-5: %w", err)
	}
	r := a.Replace
	key := orderKey{r.TradingSessionID, r.OrderID}
	if r.TradingSessionID != option.session || r.PrevOrderID != option.order ||
		r.OrderID <= 0 || r.OrderID == twime.NullInt64 || issued[key] ||
		r.Price != replace.Price || left == 0 || r.OrderQty != left {
		return errors.New("2-5: inconsistent OrderReplaceResponse")
	}
	// Keep both identities for late executions through the mass cancel summary.
	option.prevOrder, option.prevClient = option.order, option.client
	option.orderKey, option.client = key, r.ClOrdID
	var proofErr error
	for _, scope := range []struct {
		kind   twime.SecurityType
		orders []placedOrder
	}{
		{twime.SecurityTypeFuture, []placedOrder{day}},
		{twime.SecurityTypeOption, []placedOrder{single, option}},
	} {
		id++
		m := twime.OrderMassCancelRequest{
			ClOrdID: id, Account: p.account, Side: twime.SideAllOrders, SecurityID: twime.NullInt32,
			ClOrdLinkID: 0, SecurityType: scope.kind,
		}
		a, err = o.exchange(ctx, m, id, twime.TemplateOrderMassCancelResponse)
		if err != nil {
			return errors.Join(proofErr, fmt.Errorf("2-7 SecurityType=%d: %w", scope.kind, err))
		}
		// Still send the options cancel after an inconclusive futures summary.
		if err := a.verifyMassCancel(m, scope.orders); err != nil {
			proofErr = errors.Join(proofErr, fmt.Errorf("2-7 SecurityType=%d: %w", scope.kind, err))
		}
	}
	return proofErr
}
