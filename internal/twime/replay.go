package twime

import "fmt"

// Replay запрашивает уже опубликованный диапазон на выделенной сессии.
// Обработчик обязан отличать Retransmitted от новых ответов. Разбивка на
// блоки та же, что при автоматическом восстановлении. До завершения
// выдачи новые команды заблокированы. После Recovered проверить Err.
func (s *Session) Replay(from uint64, count uint32) error {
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
	next := s.nextSeq.Load()
	if from == 0 || count == 0 || from >= next || uint64(count) > next-from || s.cfg.MaxRecoverMessages < 0 || uint64(count) > uint64(s.cfg.MaxRecoverMessages) {
		s.recMu.Unlock()
		return fmt.Errorf("%w: invalid replay range", ErrRecovery)
	}
	s.startRecoveryLocked(from, from+uint64(count))
	err := s.requestNextChunkLocked()
	s.recMu.Unlock()
	if err != nil {
		s.fail(err)
	}
	return err
}
