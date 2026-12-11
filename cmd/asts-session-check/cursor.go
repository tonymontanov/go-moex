package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

const scope = "asts-eq-t1/MFIXTradeID"

type cursorState struct {
	Date    string `json:"msk_date"`
	Scope   string `json:"scope"`
	Sender  string `json:"sender"`
	NextIn  int64  `json:"next_in"`
	NextOut int64  `json:"next_out"`
	Pending bool   `json:"pending"`
}

// Контрольная сумма обнаруживает в том числе повреждение числа, при котором JSON остаётся допустимым.
type cursorRecord struct {
	State    json.RawMessage   `json:"state"`
	Checksum [sha256.Size]byte `json:"sha256"`
}

type cursorDir struct{ *os.File }

func openCursor(path string) (cursorDir, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return cursorDir{}, errors.New("state_directory_unavailable")
	}
	st, err := f.Stat()
	if err != nil || st.Mode().Perm()&0077 != 0 || st.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		f.Close()
		return cursorDir{}, errors.New("state_directory_permissions")
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return cursorDir{}, errors.New("state_directory_busy")
	}
	return cursorDir{f}, nil
}

// Для диагностического входа ограничиваем повторное использование одними московскими сутками.
// Переход биржевого дня требует отдельно подтверждённых номеров.
func moscowDate() string    { return time.Now().In(time.FixedZone("MSK", 3*60*60)).Format(time.DateOnly) }
func validSeq(n int64) bool { return n > 0 && n <= math.MaxInt32 }
func (d cursorDir) initialize(sender string, in, out int64) error {
	if !validSeq(in) || !validSeq(out) {
		return errors.New("invalid_initial_sequence")
	}
	_, err := os.Lstat(filepath.Join(d.Name(), "cursor.json"))
	if !errors.Is(err, os.ErrNotExist) {
		return errors.New("state_already_exists_or_unavailable")
	}
	return d.save(cursorState{Date: moscowDate(), Scope: scope, Sender: sender, NextIn: in, NextOut: out})
}

func (d cursorDir) read(sender string) (cursorState, error) {
	var s cursorState
	invalid := errors.New("state_missing_or_invalid")
	f, err := os.OpenFile(filepath.Join(d.Name(), "cursor.json"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return s, invalid
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > 4096 || st.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return s, invalid
	}
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	var row cursorRecord
	if err != nil || len(data) > 4096 || json.Unmarshal(data, &row) != nil || sha256.Sum256(row.State) != row.Checksum || json.Unmarshal(row.State, &s) != nil || s.Scope != scope || s.Sender != sender || !validSeq(s.NextIn) || !validSeq(s.NextOut) {
		return s, invalid
	}
	if s.Date != moscowDate() {
		return s, errors.New("session_date_requires_reconciliation")
	}
	if s.Pending {
		return s, errors.New("sequence_reconciliation_required")
	}
	return s, nil
}

func (d cursorDir) save(s cursorState) error {
	fail := errors.New("state_write_failed")
	f, err := os.CreateTemp(d.Name(), ".cursor-*")
	if err != nil {
		return fail
	}
	defer os.Remove(f.Name())
	payload, err := json.Marshal(s)
	if err == nil {
		err = json.NewEncoder(f).Encode(cursorRecord{State: payload, Checksum: sha256.Sum256(payload)})
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		return fail
	}
	if os.Rename(f.Name(), filepath.Join(d.Name(), "cursor.json")) != nil || d.Sync() != nil {
		return fail
	}
	return nil
}
