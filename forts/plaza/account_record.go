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

// AccountRecord предназначен для независимого разбора закрытой записи.
// Границы времени относятся к получению событий, а не к чтению файла.
type AccountRecord struct {
	Snapshot    Snapshot
	Funds       FundsSnapshot
	Start, End  time.Time
	Last        map[Stream]time.Time
	Empty       bool
	Interrupted bool // Была потеря границы потока. Новый снимок не доказывает непрерывность.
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
		out.Last[f.Stream] = at
	}
	return nil
}

func (out *AccountRecord) finish(r *Replica) error {
	var why string
	out.Snapshot, why = r.Snapshot()
	out.Empty = why == EmptyVisibility
	var ok bool
	out.Funds, ok = r.ParticipantFunds()
	if !ok || why != "" && !out.Empty || len(out.Last) != 4 || out.Snapshot.LatestEventSession <= 0 {
		return errAccountRecord
	}
	return nil
}

// AccountRecorder принимает только отфильтрованные события одного ReadAccountWithFunds.
// Вызывающий отвечает за закрытый файл 0600, Sync и публикацию после Finish.
type AccountRecorder struct {
	dst     io.Writer
	digest  hash.Hash
	replica *Replica
	out     AccountRecord
}

func NewAccountRecorder(dst io.Writer, account string) (*AccountRecorder, error) {
	if dst == nil || len(account) != 7 {
		return nil, errAccountRecord
	}
	w := &AccountRecorder{dst: dst, digest: sha256.New(), replica: NewParticipantReplica(account), out: AccountRecord{Last: make(map[Stream]time.Time)}}
	if err := json.NewEncoder(io.MultiWriter(dst, w.digest)).Encode(RecordHeader{2, account}); err != nil {
		return nil, err
	}
	return w, nil
}
func (w *AccountRecorder) WriteEvent(e Event) error {
	if w.dst == nil {
		return errAccountRecord
	}
	f := accountFrame{Event: e, At: time.Now().UnixNano()}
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
	if err := f.apply(w.replica, &w.out); err != nil {
		w.dst = nil
		return err
	}
	err := json.NewEncoder(io.MultiWriter(w.dst, w.digest)).Encode(f)
	if err != nil {
		w.dst = nil
	}
	return err
}
func (w *AccountRecorder) Ready() bool { return w.dst != nil && w.out.finish(w.replica) == nil }
func (w *AccountRecorder) Finish() (AccountRecord, error) {
	if !w.Ready() {
		return AccountRecord{}, errAccountRecord
	}
	dst := w.dst
	w.dst = nil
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

// AccountEvents выдаёт события только после проверки всей записи v2.
// Для длинных журналов без необходимости хранить события используйте ReplayAccount.
// Ограничение количества событий задаёт вызывающий код.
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
			if err = collect(RecordedEvent{f.Event, out.End}); err != nil {
				return empty, err
			}
		}
	}
}
