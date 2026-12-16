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

// Независимый кодировщик стенда. Закрытые поля POS и PART не требуют
// публичных сеттеров в боевом декодере. Сумма покрывает строки до end.
type modelFrame struct {
	plaza.Event
	At       int64                   `json:"received_ns,omitempty"`
	Position *modelOpening           `json:"opening,omitempty"`
	Funds    *plaza.ParticipantMoney `json:"funds,omitempty"`
	Digest   string                  `json:"sha256,omitempty"`
}
type modelOpening struct {
	Trade    int64 `json:"xopen_qty"`
	Calendar int64 `json:"xday_open_qty"`
}

// WriteAccountCapture фиксирует одну ревизию счёта в формате v2.
// Для проверки отсутствующих данных открытие и PART можно опустить.
func (a *AccountGateway) WriteAccountCapture(w io.Writer, opening bool, funds *plaza.FundsSnapshot) error {
	hash := sha256.New()
	enc := json.NewEncoder(io.MultiWriter(w, hash))
	if err := enc.Encode(plaza.RecordHeader{Version: 2, Account: a.account}); err != nil {
		return err
	}
	emit := func(e plaza.Event) error {
		f := modelFrame{Event: e, At: time.Now().UnixNano()}
		if e.Table == "position" && opening {
			f.Position = &modelOpening{}
		}
		if e.Table == "part" {
			f.Funds = &funds.ParticipantMoney
		}
		return enc.Encode(f)
	}
	if err := a.writeEvents(emit); err != nil {
		return err
	}
	if funds != nil {
		if funds.Account != a.account {
			return errors.New("раздел PART не совпадает с моделью")
		}
		for _, e := range []plaza.Event{{Stream: plaza.Participant, Kind: "life", Value: funds.Life}, {Stream: plaza.Participant, Kind: "begin"}, {Stream: plaza.Participant, Kind: "row", Table: "part", Row: &plaza.Row{ID: 1, Rev: funds.Revision}}, {Stream: plaza.Participant, Kind: "commit"}, {Stream: plaza.Participant, Kind: "online"}} {
			if err := emit(e); err != nil {
				return err
			}
		}
	}
	return json.NewEncoder(w).Encode(modelFrame{Event: plaza.Event{Kind: "end"}, Digest: hex.EncodeToString(hash.Sum(nil))})
}
