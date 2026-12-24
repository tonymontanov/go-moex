package plaza

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"io"
	"regexp"
	"time"
)

// AccountRecord describes a closed recording using original event times.
type AccountRecord struct {
	Snapshot    Snapshot
	Funds       FundsSnapshot
	Start, End  time.Time
	Last        map[Stream]time.Time
	Empty       bool
	Interrupted bool // A fresh snapshot cannot restore lost continuity.
	// MissingFields reports a non-deleted POS or PART row without its
	// extension, even if the row was later overwritten or rolled back.
	MissingFields bool
}

type accountOpening struct {
	Trade    int64 `json:"xopen_qty"`
	Calendar int64 `json:"xday_open_qty"`
}
type accountFrame struct {
	Event
	At      int64             `json:"received_ns,omitempty"`
	Opening *accountOpening   `json:"opening,omitempty"`
	Funds   *ParticipantMoney `json:"funds,omitempty"`
	Digest  string            `json:"sha256,omitempty"`
}

var errAccountRecord = errors.New("invalid or incomplete private account record")
var moneyText = regexp.MustCompile(`^-?[0-9]{1,40}([.][0-9]{1,18})?$`)

// Keep PART transaction boundaries even when the only changes are clearing
// markers. The v2 account projection does not include PART.sys_events.
func accountEvent(e Event) bool {
	switch e.Stream {
	case Book, Trades, Positions:
		return true
	case Participant:
		return e.Table != "sys_events"
	}
	return false
}

// Не изменяем общий JSON Row. Расширения доступны только в явном формате v2.
func (f accountFrame) apply(r *Replica, out *AccountRecord) error {
	if f.At <= 0 || f.Digest != "" || (f.Kind == "row") != (f.Row != nil) {
		return errAccountRecord
	}
	switch f.Stream {
	case Book, Trades, Positions, Participant:
	default:
		return errAccountRecord
	}
	at := time.Unix(0, f.At).UTC()
	if at.Before(out.End) {
		return errAccountRecord
	}
	if out.Start.IsZero() {
		out.Start = at
	}
	out.End = at
	if f.Row != nil && f.Row.Removed && *f.Row != (Row{Removed: true, ID: f.Row.ID, Rev: f.Row.Rev}) {
		return errAccountRecord
	}
	if o := f.Opening; o != nil {
		if f.Row == nil || f.Row.Removed || f.Stream != Positions || f.Table != "position" {
			return errAccountRecord
		}
		f.Row.openingKnown = true
		f.Row.tradeOpening = o.Trade
		f.Row.calendarOpening = o.Calendar
	}
	if p := f.Funds; p != nil {
		if f.Row == nil || f.Row.Removed || f.Stream != Participant || f.Table != "part" ||
			!moneyText.MatchString(p.Free) || !moneyText.MatchString(p.Blocked) || !moneyText.MatchString(p.VMReserve) {
			return errAccountRecord
		}
		if _, e := time.Parse("2006-01-02T15:04:05.000", p.Moment); e != nil {
			return errAccountRecord
		}
		f.Row.funds = p
	}
	if f.Row != nil && !f.Row.Removed &&
		(f.Stream == Positions && f.Opening == nil || f.Stream == Participant && f.Funds == nil) {
		out.MissingFields = true
	}
	if f.Kind == "close" || f.Kind == "life" && r.states[f.Stream].life != 0 {
		out.Interrupted = true
	}
	if err := r.Apply(f.Event); err != nil {
		return err
	}
	switch f.Kind {
	case "close", "life":
		delete(out.Last, f.Stream)
	case "online", "commit", "rollback", "clear":
		// An in-transaction clear is pending until commit and may roll back.
		if !r.states[f.Stream].tx {
			out.Last[f.Stream] = at
		}
	}
	return nil
}

func (out *AccountRecord) finish(r *Replica) error {
	var why string
	out.Snapshot, why = r.Snapshot()
	out.Empty = why == EmptyVisibility
	var ok bool
	out.Funds, ok = r.ParticipantFunds()
	if !ok || why != "" && !out.Empty || out.Snapshot.LatestEventSession <= 0 {
		return errAccountRecord
	}
	for _, stream := range accountStreams {
		cursor := out.Snapshot.Cursors[stream]
		if !cursor.Online || cursor.Life <= 0 || out.Last[stream].IsZero() {
			return errAccountRecord
		}
	}
	// A filtered tombstone may advance the table beyond the selected row.
	part := out.Snapshot.Cursors[Participant]
	if part.Life != out.Funds.Life || part.Revisions["part"] < out.Funds.Revision {
		return errAccountRecord
	}
	return nil
}

// AccountRecorder consumes filtered events of a single account connection.
// The caller owns the private file (0600), sync and publication after Finish.
type AccountRecorder struct {
	dst     io.Writer
	encoder *json.Encoder
	digest  hash.Hash
	replica *Replica
	out     AccountRecord
}

// NewAccountRecorder starts a v2 journal for the selected account.
func NewAccountRecorder(dst io.Writer, account string) (*AccountRecorder, error) {
	if dst == nil || len(account) != 7 {
		return nil, errAccountRecord
	}
	w := &AccountRecorder{dst: dst, digest: sha256.New(), replica: NewParticipantReplica(account), out: AccountRecord{Last: make(map[Stream]time.Time)}}
	w.encoder = json.NewEncoder(io.MultiWriter(dst, w.digest))
	if err := w.encoder.Encode(RecordHeader{2, account}); err != nil {
		return nil, err
	}
	return w, nil
}

// WriteEvent preserves the callback time, including on transaction boundaries.
// For callers without a timestamp the time of this call is used.
func (w *AccountRecorder) WriteEvent(e Event) error {
	if w.dst == nil {
		return errAccountRecord
	}
	f := accountFrame{Event: e, At: e.ReceivedNS}
	if f.At == 0 {
		f.At = time.Now().UnixNano()
	}
	if e.Row != nil {
		row := *e.Row
		f.Row = &row
		if row.Removed {
			row = Row{ID: row.ID, Rev: row.Rev, Removed: true}
		} else {
			if row.openingKnown {
				f.Opening = &accountOpening{row.tradeOpening, row.calendarOpening}
			}
			f.Funds = row.funds
		}
	}
	err := f.apply(w.replica, &w.out)
	if err == nil {
		err = w.encoder.Encode(f)
	}
	if err != nil {
		w.dst, w.encoder = nil, nil
	}
	return err
}

// Ready reports whether the four streams have reached a publishable boundary.
func (w *AccountRecorder) Ready() bool { return w.dst != nil && w.out.finish(w.replica) == nil }

// Finish writes the checksum and returns the final state without closing dst.
func (w *AccountRecorder) Finish() (AccountRecord, error) {
	if !w.Ready() {
		return AccountRecord{}, errAccountRecord
	}
	dst := w.dst
	w.dst, w.encoder = nil, nil
	if err := json.NewEncoder(dst).Encode(accountFrame{Event: Event{Kind: "end"}, Digest: hex.EncodeToString(w.digest.Sum(nil))}); err != nil {
		return AccountRecord{}, err
	}
	return w.out, nil
}

// ReplayAccount принимает только канонические строки штатной записи. Сумма
// обнаруживает повреждение, но не удостоверяет происхождение файла.
func ReplayAccount(src io.Reader, account string) (AccountRecord, error) {
	return replayAccount(src, account, nil)
}

// RecordedEvent сохраняет исходное время получения, включая границы транзакций.
type RecordedEvent struct {
	Event
	Received time.Time
}

// AccountEvents returns events only after validating the entire v2 recording.
// The limit includes control events. ReplayAccount does not retain the events.
func AccountEvents(src io.Reader, account string, limit int) (AccountRecord, []RecordedEvent, error) {
	var events []RecordedEvent
	out, err := replayAccount(src, account, func(e RecordedEvent) error {
		if len(events) >= limit {
			return errAccountRecord
		}
		events = append(events, e)
		return nil
	})
	if err != nil {
		return AccountRecord{}, nil, err
	}
	return out, events, nil
}

func replayAccount(src io.Reader, account string, collect func(RecordedEvent) error) (AccountRecord, error) {
	var empty AccountRecord
	if len(account) != 7 || src == nil {
		return empty, errAccountRecord
	}
	rd := bufio.NewReaderSize(src, 8192)
	digest := sha256.New()
	read := func(v any) ([]byte, error) {
		raw, err := rd.ReadSlice('\n')
		if err != nil || json.Unmarshal(raw, v) != nil {
			return nil, errAccountRecord
		}
		canonical, err := json.Marshal(v)
		if err != nil || !bytes.Equal(raw[:len(raw)-1], canonical) {
			return nil, errAccountRecord
		}
		return raw, nil
	}
	var header RecordHeader
	raw, err := read(&header)
	if err != nil || header != (RecordHeader{2, account}) {
		return empty, errAccountRecord
	}
	digest.Write(raw)
	r := NewParticipantReplica(account)
	out := AccountRecord{Last: make(map[Stream]time.Time)}
	for {
		var f accountFrame
		raw, err = read(&f)
		if err != nil {
			return empty, err
		}
		if f.Kind == "end" {
			if f != (accountFrame{Event: Event{Kind: "end"}, Digest: hex.EncodeToString(digest.Sum(nil))}) {
				return empty, errAccountRecord
			}
			if _, err = rd.ReadByte(); err != io.EOF {
				return empty, errAccountRecord
			}
			if err = out.finish(r); err != nil {
				return empty, err
			}
			return out, nil
		}
		digest.Write(raw)
		if err = f.apply(r, &out); err != nil {
			return empty, err
		}
		if collect != nil {
			f.Event.ReceivedNS = f.At
			if err = collect(RecordedEvent{f.Event, out.End}); err != nil {
				return empty, err
			}
		}
	}
}
