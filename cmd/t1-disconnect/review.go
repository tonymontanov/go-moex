package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"

	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// Повторная сверка локального журнала без подключения к шлюзу и без допуска к отправке.
func review(dir string, closed bool) error {
	read := func(name string, dst any) error {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		if err = json.Unmarshal(data, dst); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		return nil
	}
	var a exitAttempt
	var entry struct {
		request
		Life int64
	}
	var result struct {
		Outcome string
		Reply   message
	}
	for _, f := range []struct {
		name string
		dst  any
	}{
		{"attempt.json", &entry}, {"ack.json", &a.Ack},
		{"before.json", &a.Initial}, {"final.json", &a.Open}, {"entry-filled.json", &result},
	} {
		if err := read(f.name, f.dst); err != nil {
			return err
		}
	}
	a.Entry = entry.request
	a.Fill = result.Reply
	if result.Outcome != "exit_required" || a.Entry.Order != 0 || a.Entry.From == 0 || a.Entry.From == twime.NullUint64 || entry.Life != a.Initial.Cursors[plaza.Trades].Life || a.Entry.Link == twime.NullInt32 {
		return errors.New("неверное намерение входа или поколение потока")
	}
	if err := verifyLeg(a.Initial, a.Open, a.Entry, a.Ack, []message{a.Fill}, twime.SideBuy); err != nil {
		return err
	}
	if !closed {
		return nil
	}
	var saved exitAttempt
	if err := read("exit-attempt.json", &saved); err != nil {
		return err
	}
	a.Exit = saved.Exit
	if !reflect.DeepEqual(a, saved) {
		return errors.New("выход относится к другому входу")
	}
	var ack message
	var fills []message
	var after plaza.Snapshot
	if err := read("exit-ack.json", &ack); err != nil {
		return err
	}
	if err := read("exit-fills.json", &fills); err != nil {
		return err
	}
	if err := read("exit-final.json", &after); err != nil {
		return err
	}
	return verifyExit(saved, after, ack, fills)
}
