package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// У одного опыта ровно один вход и один выход. После любой ошибки записи
// или отправки повторная продажа запрещена. Курсор нужен для Recovery.
type exitAttempt struct {
	Entry, Exit   request
	Ack, Fill     message
	Initial, Open plaza.Snapshot
}

func (a exitAttempt) verify() error {
	if err := verifyLeg(a.Initial, a.Open, a.Entry, a.Ack, []message{a.Fill}, twime.SideBuy); err != nil {
		return err
	}
	x := a.Exit
	if x.Client == 0 || x.Client == a.Entry.Client || x.Link <= 0 || x.Link == twime.NullInt32 || x.Link == a.Entry.Link || x.Session != a.Entry.Session || x.Order != 0 || x.Price <= 0 || x.From == 0 || x.From == twime.NullUint64 {
		return errors.New("неверная привязка выхода")
	}
	for _, r := range a.Open.OrderLog {
		if r.ExtID == x.Link {
			return errors.New("повтор ссылки выхода")
		}
	}
	return nil
}

// Admit заново проверяет рынок, состояние счёта и расчёт риска после fsync.
// Отдельной команды продажи из CLI без этого допуска нет.
func closeOnce(ctx context.Context, s *twime.Session, dir string, a exitAttempt, admit func(exitAttempt) error) error {
	if err := a.verify(); err != nil {
		return err
	}
	if admit == nil || s == nil || s.NextSeqNo() != a.Exit.From || time.Now().UnixNano() >= a.Exit.Expires {
		return errors.New("нет актуального допуска выхода")
	}
	if err := admit(a); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, "exit-attempt.json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(f).Encode(a)
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err = errors.Join(d.Sync(), d.Close()); err != nil {
		return err
	}
	if err = admit(a); err != nil {
		return err
	}
	x := a.Exit
	if s.NextSeqNo() != x.From || time.Now().UnixNano() >= x.Expires {
		return errors.New("допуск истёк после записи")
	}
	return s.Send(ctx, twime.NewOrderSingle{ClOrdID: x.Client, ExpireDate: twime.NullTimestamp, Price: x.Price, SecurityID: security, ClOrdLinkID: x.Link, OrderQty: a.Fill.Quantity, TimeInForce: twime.TimeInForceDay, Side: twime.SideSell, ComplianceID: twime.ComplianceAlgorithm, Account: account})
}

func verifyClosed(dir string, after plaza.Snapshot, ack message, fills []message) error {
	raw, err := os.ReadFile(filepath.Join(dir, "exit-attempt.json"))
	if err != nil {
		return err
	}
	var a exitAttempt
	if err = json.Unmarshal(raw, &a); err != nil {
		return err
	}
	return verifyExit(a, after, ack, fills)
}

func verifyExit(a exitAttempt, after plaza.Snapshot, ack message, fills []message) error {
	if err := a.verify(); err != nil {
		return err
	}
	if ack.Order == a.Ack.Order {
		return errors.New("повтор номера заявки входа")
	}
	return verifyLeg(a.Open, after, a.Exit, ack, fills, twime.SideSell)
}
