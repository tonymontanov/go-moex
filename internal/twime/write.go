package twime

import (
	"context"
	"errors"
	"time"
)

// Bound the entire write, including lock contention, even for TrySend,
// heartbeats and recovery requests that have no caller deadline.
const writeTimeout = 10 * time.Second

// sessionLock is a binary semaphore. Senders can also queue behind a
// recovery request holding recMu, so both locks need interruptible waits.
type sessionLock chan struct{}

func (m sessionLock) Lock()   { m <- struct{}{} }
func (m sessionLock) Unlock() { <-m }

func (m sessionLock) TryLock() bool {
	select {
	case m <- struct{}{}:
		return true
	default:
		return false
	}
}

func (m sessionLock) lockUntil(ctx context.Context, deadline time.Time, closing <-chan struct{}) error {
	if m.TryLock() {
		return nil
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case m <- struct{}{}:
		return nil
	case <-closing:
		return ErrClosing
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return context.DeadlineExceeded
	}
}

func writeLimit(ctx context.Context) time.Time {
	limit := time.Now().Add(writeTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(limit) {
		return d
	}
	return limit
}

// Under writeMu. A long handshake may outlive the Establish write's own
// deadline. Rearm the first recovery write within the original login limit.
func (s *Session) armWrite(ctx context.Context, deadline time.Time) error {
	if !s.establishDeadline.IsZero() {
		if s.establishDeadline.Before(deadline) {
			deadline = s.establishDeadline
		}
		if deadline.Equal(s.writeDeadline) {
			return nil
		}
	} else if _, ok := ctx.Deadline(); !ok && deadline.Sub(s.writeDeadline) >= 0 && time.Until(s.writeDeadline) >= writeTimeout-time.Second {
		// Reuse a long deadline for short bursts after login.
		return nil
	}
	if err := s.conn.SetWriteDeadline(deadline); err != nil {
		s.writeErr = err
		return err
	}
	s.writeDeadline = deadline
	return nil
}

func (s *Session) writeControl(ctx context.Context, m Marshaler) error {
	deadline := writeLimit(ctx)
	closing := s.closing
	if m.Template() == TemplateTerminate {
		closing = s.done
	}
	if err := s.writeMu.lockUntil(ctx, deadline, closing); err != nil {
		return err
	}
	defer s.writeMu.Unlock()
	_, _, err := s.writeLockedContext(ctx, deadline, nil, m)
	return err
}

// ErrWriteTimeout identifies a socket timeout after Write was attempted.
// A caller whose deadline elapsed in the send queue never gets this error.
var ErrWriteTimeout = errors.New("twime: socket write timed out")

func (s *Session) writeError(ctx context.Context, err error) error {
	var timeout interface{ Timeout() bool }
	if !errors.As(err, &timeout) || !timeout.Timeout() {
		return err
	}
	// Socket and context timers may fire in either order. Only report an
	// elapsed caller or login deadline when it actually limited this write.
	deadline, ok := ctx.Deadline()
	callerLimit := ok && deadline.Equal(s.writeDeadline)
	loginLimit := !s.establishDeadline.IsZero() && s.establishDeadline.Equal(s.writeDeadline)
	if (callerLimit || loginLimit) && time.Until(s.writeDeadline) <= 0 {
		return errors.Join(ErrWriteTimeout, context.DeadlineExceeded, err)
	}
	return errors.Join(ErrWriteTimeout, err)
}

// A guard may still be running when shutdown begins. Record the pending
// count so fail can abort the attempt without waiting for the guard.
func (s *Session) admitJournal(msgs []Marshaler) error {
	s.outcomeMu.Lock()
	defer s.outcomeMu.Unlock()
	select {
	case <-s.done:
		return s.interruptedSendErr()
	default:
	}
	if err := s.cfg.Journal.sent(s.wbuf, msgs); err != nil {
		return err
	}
	s.journalPending = len(msgs)
	return nil
}
