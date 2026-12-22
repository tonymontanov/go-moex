package twime

import "fmt"

// replayRange is half-open. Validate in uint64 before narrowing a block
// count to its wire type. The server position is an upper bound, not a count.
type replayRange struct {
	first, next uint64
}

func (r replayRange) validate(serverNext uint64, limit int) error {
	if r.first == 0 || r.first >= r.next || r.next > serverNext || r.next == NullUint64 {
		return fmt.Errorf("%w: invalid replay range [%d,%d)", ErrRecovery, r.first, r.next)
	}
	if limit < 0 || r.next-r.first > uint64(limit) {
		return fmt.Errorf("%w: gap %d over limit", ErrRecovery, r.next-r.first)
	}
	return nil
}

// Replay requests previously published replies on a dedicated session.
// It does not rewind application progress. Check Err after Recovered.
func (s *Session) Replay(from uint64, count uint32) error {
	return s.replay(replayRange{from, from + uint64(count)})
}

func (s *Session) replay(r replayRange) error {
	s.recMu.Lock()
	select {
	case <-s.done:
		s.recMu.Unlock()
		return s.closedErr()
	default:
	}
	if s.sendBlocked.Load() {
		s.recMu.Unlock()
		return ErrRecovering
	}
	err := s.startRecoveryLocked(r)
	started := s.recActive
	s.recMu.Unlock()
	if err != nil && started {
		s.fail(err)
	}
	return err
}
