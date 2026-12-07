package plaza

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Replay проверяет границы записи и возвращает только законченный снимок раздела.
func Replay(input io.Reader, account string) (Snapshot, error) {
	if len(account) != 7 {
		return Snapshot{}, errors.New("invalid account length")
	}
	r := NewReplica(account)
	d := json.NewDecoder(input)
	d.DisallowUnknownFields()
	var header RecordHeader
	if err := d.Decode(&header); err != nil {
		return Snapshot{}, err
	}
	if header != (RecordHeader{1, account}) {
		return Snapshot{}, errors.New("record version or account mismatch")
	}
	for {
		var e Event
		if err := d.Decode(&e); err != nil {
			return Snapshot{}, fmt.Errorf("incomplete record: %w", err)
		}
		if e.Kind == "end" {
			if err := d.Decode(&e); !errors.Is(err, io.EOF) {
				return Snapshot{}, errors.New("data after record end")
			}
			break
		}
		if err := r.Apply(e); err != nil {
			return Snapshot{}, err
		}
	}
	snap, reason := r.Snapshot()
	if reason != "" {
		return Snapshot{}, errors.New(reason)
	}
	return snap, nil
}

// RecordHeader задаёт версию формата и раздел для воспроизведения записи.
type RecordHeader struct {
	Version int    `json:"version"`
	Account string `json:"account"`
}
