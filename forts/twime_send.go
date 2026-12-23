package forts

import (
	"context"
	"errors"
	"slices"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// TWIMESendGuard runs under the session write lock immediately before
// transmission. Check epoch, deadline and revocation and consume one
// permit atomically with respect to revocation. Return false to refuse.
// Use local state only. Never wait for I/O or call into the SDK here.
// Each trading frame, including a cancel or a retry, needs its own grant.
type TWIMESendGuard = twime.SendGuard

// ErrTWIMESendRevoked indicates that the local guard refused transmission.
var ErrTWIMESendRevoked = twime.ErrSendRevoked

// ErrTWIMERequestReserved prevents reuse of a transmitted ClOrdID or
// overwriting a waiter, including across reconnects on the same client.
var ErrTWIMERequestReserved = errors.New("forts: TWIME request pending or ID already used")

// SetTWIMESendGuard installs the guard for subsequent TWIME connections.
// Configure it before Connect. A nil guard disables local authorization.
func (c *Client) SetTWIMESendGuard(guard TWIMESendGuard) error {
	c.twimeMu.Lock()
	defer c.twimeMu.Unlock()
	if c.twimeLeg != nil {
		return errors.New("forts: cannot change TWIME guard while connected")
	}
	c.twimeGuard = guard
	return nil
}

// TWIMEUncertainIDs lists requests that returned without a definitive
// outcome. Keep their exposure reserved through external reconciliation.
// These IDs remain fenced for the lifetime of this client, even if a late
// reply arrives. Reconciliation must never resubmit the same request.
func (c *Client) TWIMEUncertainIDs() []uint64 {
	c.twimeRequestsMu.Lock()
	ids := slices.Clone(c.twimeUncertain)
	c.twimeRequestsMu.Unlock()
	slices.Sort(ids)
	return ids
}

// Only cancellations may proceed after a conflict. Check both before
// consuming an external permit and after the callback returns.
func (p twimePending) canWrite(c *Client) bool {
	switch p.kind {
	case twimeReqNew, twimeReqReplace:
		return !p.authorized && !c.TWIMEFillConflict()
	case twimeReqCancel, twimeReqMassCancel:
		return !p.authorized
	default:
		return false
	}
}

// A waiter can be registered while the session is still replaying old
// responses or waiting for budget. Only expose its terms to the reader
// at the write boundary. A replay that claimed the ID first vetoes Write.
func (l *twimeLeg) authorize(ctx context.Context, template uint16, id uint64) bool {
	if l.guard != nil && (!l.c.checkTWIMEWrite(template, id, false) || !l.guard(ctx, template, id)) {
		return false
	}
	return l.c.checkTWIMEWrite(template, id, true)
}

// Use the reader's lock order. Never hold either lock across the external
// guard. Fills during recovery, pacing or the guard can invalidate mode 3.
func (c *Client) checkTWIMEWrite(template uint16, id uint64, authorize bool) bool {
	if template == twime.TemplateOrderReplaceRequest {
		c.openOrdersMu.RLock()
		defer c.openOrdersMu.RUnlock()
	}
	c.twimeRequestsMu.Lock()
	defer c.twimeRequestsMu.Unlock()
	p := c.twimeIntents[id]
	if !p.canWrite(c) {
		return false
	}
	if p.kind == twimeReqReplace && p.mode == twime.ReplaceModeFixStyleReplace &&
		(template != twime.TemplateOrderReplaceRequest || !c.twimeOrders[p.orderID].canSetTotal(c.openOrders[p.orderID])) {
		return false
	}
	if authorize {
		p.authorized = true
		c.twimeIntents[id] = p
	}
	return true
}

func (c *Client) initTWIMERequestsLocked() {
	if c.twimeRequests == nil {
		c.twimeRequests = make(map[uint64]struct{})
		c.twimeIntents = make(map[uint64]twimePending)
	}
}

func reservedTWIMERequest() error {
	return moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "RequestReserved", "forts: TWIME not sent", ErrTWIMERequestReserved)
}

type twimeRequest[T any] struct {
	leg  *twimeLeg
	corr *correlator[T]
	id   uint64
	key  string
	ch   chan result[T]
}

// Register only after claiming an ID across all request kinds and legs.
// Automatic generation retries only a local collision, never a send.
func reserveTWIMERequest[T any](l *twimeLeg, corr *correlator[T], requested string, p twimePending) (twimeRequest[T], error) {
	c := l.c
	for {
		id, err := l.nextClOrdID(requested)
		if err != nil {
			return twimeRequest[T]{}, err
		}
		key := clOrdKey(id)
		c.openOrdersMu.RLock()
		_, bound := c.clOrdToOrder[key]
		_, replaced := c.twimeReplacements[id]
		_, canceled := c.twimeCancels[id]
		c.twimeRequestsMu.Lock()
		c.openOrdersMu.RUnlock()
		if _, exists := c.twimeRequests[id]; exists || bound || replaced || canceled {
			c.twimeRequestsMu.Unlock()
			if requested != "" {
				return twimeRequest[T]{}, reservedTWIMERequest()
			}
			continue
		}
		c.initTWIMERequestsLocked()
		c.twimeRequests[id] = struct{}{}
		c.twimeIntents[id] = p
		ch := corr.Register(key)
		c.twimeRequestsMu.Unlock()
		return twimeRequest[T]{leg: l, corr: corr, id: id, key: key, ch: ch}, nil
	}
}

func (r twimeRequest[T]) send(ctx context.Context, msg twime.Marshaler) (T, error) {
	var zero T
	c := r.leg.c
	var result T
	n, err := r.leg.sess.SendTracked(ctx, msg)
	unknown := n != 0
	if err != nil {
		r.corr.Resolve(r.key, zero, nil)
		err = r.leg.sendErr(err)
	} else {
		result, err = r.corr.Wait(ctx, r.key, r.ch)
		// A matched response or explicit reject settles the request.
		// Cancellation of Wait, disconnect and correlation errors do not.
		unknown = err != nil && !moex.IsExchange(err) && !moex.IsRateLimit(err) && !moex.IsInvalidRequest(err)
	}
	if n != 0 && !unknown {
		return result, err
	}
	id := r.id
	c.twimeRequestsMu.Lock()
	// Only a proven zero-byte send releases the ID. An execution can
	// satisfy CreateOrder before the ACK consumes its terms.
	if n == 0 {
		if c.twimeIntents[id].kind == 0 {
			// A historical response claimed this ID before authorization.
			err = reservedTWIMERequest()
		} else {
			delete(c.twimeRequests, id)
			delete(c.twimeIntents, id)
		}
	} else {
		c.twimeUncertain = append(c.twimeUncertain, id)
	}
	c.twimeRequestsMu.Unlock()
	return result, err
}
