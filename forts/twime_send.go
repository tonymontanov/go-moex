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

// ErrTWIMERequestReserved prevents overwriting a waiter or repeating a
// request whose outcome is unknown, including after a reconnect.
var ErrTWIMERequestReserved = errors.New("forts: TWIME request pending or awaiting reconciliation")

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
	var ids []uint64
	for id, unknown := range c.twimeRequests {
		if unknown {
			ids = append(ids, id)
		}
	}
	c.twimeRequestsMu.Unlock()
	slices.Sort(ids)
	return ids
}

func sendTWIMERequest[T any](ctx context.Context, l *twimeLeg, corr *correlator[T], id uint64, msg twime.Marshaler, p twimePending) (T, error) {
	var zero T
	c := l.c
	c.twimeRequestsMu.Lock()
	if _, exists := c.twimeRequests[id]; exists {
		c.twimeRequestsMu.Unlock()
		return zero, moex.NewError(moex.TransportTWIME, moex.ErrorKindInvalidRequest, "RequestReserved", "forts: TWIME not sent", ErrTWIMERequestReserved)
	}
	if c.twimeRequests == nil {
		c.twimeRequests = make(map[uint64]bool)
	}
	// The next leg may receive the reply before this waiter has returned
	// from SendTracked. Publish the terms with the ID reservation.
	if c.twimeApply != nil && (p.kind == twimeReqNew || p.kind == twimeReqReplace) {
		if c.twimeIntents == nil {
			c.twimeIntents = make(map[uint64]twimePending)
		}
		c.twimeIntents[id] = p
	}
	c.twimeRequests[id] = false
	c.twimeRequestsMu.Unlock()

	// Reserve across all three correlators before publishing the waiter.
	// The session watcher may retire this leg while Write is in progress.
	key := clOrdKey(id)
	l.pendingMu.Lock()
	l.pending[id] = p
	ch := corr.Register(key)
	l.pendingMu.Unlock()

	var result T
	n, err := l.sess.SendTracked(ctx, msg)
	unknown := n != 0
	if err != nil {
		corr.Resolve(key, zero, nil)
		l.takePending(id)
		err = l.sendErr(err)
	} else {
		result, err = corr.Wait(ctx, key, ch)
		// A matched response or explicit reject settles the request.
		// Cancellation of Wait, disconnect and correlation errors do not.
		unknown = err != nil && !moex.IsExchange(err) && !moex.IsRateLimit(err) && !moex.IsInvalidRequest(err)
	}
	c.twimeRequestsMu.Lock()
	if unknown {
		c.twimeRequests[id] = true
	} else {
		delete(c.twimeRequests, id)
		delete(c.twimeIntents, id)
	}
	c.twimeRequestsMu.Unlock()
	return result, err
}
