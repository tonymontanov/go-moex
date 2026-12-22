package forts

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// Один общий каталог для всех клиентов на одном исходящем IP. Блокировку
// держим до закрытия обеих сессий. Неудачный запрос тоже расходует лимит.
func reserveReplay(dir string, now time.Time) (*os.File, error) {
	denied := errors.New("нет общего бюджета Replay или исчерпан лимит")
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || dir == "/" {
		return nil, denied
	}
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil || resolved != dir {
		return nil, denied
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return nil, denied
	}
	f, err := os.OpenFile(filepath.Join(dir, "replay.pairs"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
		}
	}()
	if e := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		if errors.Is(e, syscall.EWOULDBLOCK) {
			return nil, ErrReplayBusy
		}
		return nil, denied
	}
	st, e := f.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Mode().Perm() != 0600 || st.Size()%8 != 0 {
		return nil, denied
	}
	// Кольцо последних 500 пар. Обновляем только свободную либо самую
	// старую ячейку, когда её время уже вне скользящих суток.
	if st.Size() > 4000 {
		return nil, denied
	}
	stamps, e := io.ReadAll(io.LimitReader(f, 4001))
	if e != nil || len(stamps) != int(st.Size()) {
		return nil, denied
	}
	offset := len(stamps)
	var oldest int64
	for i := 0; i < len(stamps); i += 8 {
		at := int64(binary.LittleEndian.Uint64(stamps[i:]))
		if at <= 0 || at > now.UnixNano() {
			return nil, denied
		}
		if len(stamps) == 4000 && (oldest == 0 || at < oldest) {
			oldest = at
			offset = i
		}
	}
	if oldest != 0 && oldest > now.Add(-24*time.Hour).UnixNano() {
		return nil, denied
	}
	if _, err = f.WriteAt(binary.LittleEndian.AppendUint64(nil, uint64(now.UnixNano())), int64(offset)); err != nil {
		return nil, err
	}
	if err = f.Sync(); err != nil {
		return nil, err
	}
	ok = true
	return f, nil
}

// ReserveReplayPair резервирует две попытки для CLI на том же приёмнике.
func ReserveReplayPair(dir string) (func(), error) {
	f, err := reserveReplay(dir, time.Now())
	if err != nil {
		return nil, err
	}
	return func() { f.Close() }, nil
}
