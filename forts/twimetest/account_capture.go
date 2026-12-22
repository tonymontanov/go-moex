package twimetest

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/tonymontanov/go-moex/forts/plaza"
)

// PositionOpening holds explicit opening quantities, including zero.
type PositionOpening struct {
	Trade    int64 `json:"xopen_qty"`
	Calendar int64 `json:"xday_open_qty"`
}

// AccountEvent supplies optional model overrides for the private fields of
// a filtered event. Use Event.ReceivedNS for reproducible callback times.
type AccountEvent struct {
	plaza.Event
	Opening *PositionOpening
	Funds   *plaza.ParticipantMoney
}

// The simulator encodes v2 independently of the production recorder.
type modelFrame struct {
	plaza.Event
	At       int64                   `json:"received_ns,omitempty"`
	Position *PositionOpening        `json:"opening,omitempty"`
	Funds    *plaza.ParticipantMoney `json:"funds,omitempty"`
	Digest   string                  `json:"sha256,omitempty"`
}

// WriteAccountEvents writes a filtered model history in delivery order,
// including rolled-back events, clears, deletions and stream boundaries.
func WriteAccountEvents(w io.Writer, account string, events []AccountEvent) error {
	return writeAccountCapture(w, account, func(emit func(AccountEvent) error) error {
		for _, e := range events {
			if err := emit(e); err != nil {
				return err
			}
		}
		return nil
	})
}

func writeAccountCapture(w io.Writer, account string, produce func(func(AccountEvent) error) error) error {
	if w == nil || len(account) != 7 {
		return errors.New("invalid model account capture")
	}
	hash := sha256.New()
	enc := json.NewEncoder(io.MultiWriter(w, hash))
	if err := enc.Encode(plaza.RecordHeader{Version: 2, Account: account}); err != nil {
		return err
	}
	err := produce(func(e AccountEvent) error {
		f := modelFrame{Event: e.Event, At: e.ReceivedNS, Position: e.Opening, Funds: e.Funds}
		if f.At == 0 {
			f.At = time.Now().UnixNano()
		}
		if row := e.Row; row != nil && row.Removed {
			f.Row = &plaza.Row{ID: row.ID, Rev: row.Rev, Removed: true}
			f.Position, f.Funds = nil, nil
		} else if row != nil {
			if trade, day, ok := row.PositionOpening(); ok && f.Position == nil {
				f.Position = &PositionOpening{Trade: trade, Calendar: day}
			}
			if money, ok := row.ParticipantMoney(); ok && f.Funds == nil {
				f.Funds = &money
			}
		}
		return enc.Encode(f)
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(modelFrame{Event: plaza.Event{Kind: "end"}, Digest: hex.EncodeToString(hash.Sum(nil))})
}

// WriteAccountCapture writes the gateway's single-revision v2 snapshot.
// Its initial position is flat. Opening or PART may be omitted for negative tests.
func (a *AccountGateway) WriteAccountCapture(w io.Writer, opening bool, funds *plaza.FundsSnapshot) error {
	if funds != nil && funds.Account != a.account {
		return errors.New("раздел PART не совпадает с моделью")
	}
	return writeAccountCapture(w, a.account, func(emit func(AccountEvent) error) error {
		err := a.writeEvents(func(e plaza.Event) error {
			event := AccountEvent{Event: e}
			if e.Table == "position" && opening {
				event.Opening = &PositionOpening{}
			}
			return emit(event)
		})
		if err != nil || funds == nil {
			return err
		}
		for _, e := range []plaza.Event{
			{Stream: plaza.Participant, Kind: "life", Value: funds.Life},
			{Stream: plaza.Participant, Kind: "begin"},
			{Stream: plaza.Participant, Kind: "row", Table: "part", Row: &plaza.Row{ID: 1, Rev: funds.Revision}},
			{Stream: plaza.Participant, Kind: "commit"},
			{Stream: plaza.Participant, Kind: "online"},
		} {
			event := AccountEvent{Event: e}
			if e.Table == "part" {
				event.Funds = &funds.ParticipantMoney
			}
			if err := emit(event); err != nil {
				return err
			}
		}
		return nil
	})
}
