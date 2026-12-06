// plaza-snapshot читает три приватные подписки SPECTRA до первого согласованного среза.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"time"

	"github.com/tonymontanov/go-moex/forts/plaza"
)

func run() error {
	account := flag.String("account", "", "семисимвольный клиентский код SPECTRA")
	scheme := flag.String("scheme-dir", "", "каталог схем CGate")
	ini := flag.String("ini", "", "INI для журнала CGate")
	port := flag.Int("port", 4001, "порт локального роутера")
	timeout := flag.Duration("timeout", 3*time.Minute, "предельное время чтения")
	observe := flag.Duration("observe", 0, "минимальный интервал наблюдения после первого среза")
	record := flag.String("record", "", "новый закрытый файл нормализованных событий")
	replay := flag.String("replay", "", "воспроизвести файл событий до конца")
	flag.Parse()
	if len(*account) != 7 || *timeout <= 0 || *observe < 0 || *observe >= *timeout || (*replay != "" && (*record != "" || *observe != 0)) {
		return errors.New("invalid account, timeout or record/replay combination")
	}
	r := plaza.NewReplica(*account)
	var latest plaza.Snapshot
	var reason string
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	if *replay != "" {
		f, err := os.Open(*replay)
		if err != nil {
			return err
		}
		defer f.Close()
		if err := readRecord(f, *account, r); err != nil {
			return err
		}
		latest, reason = r.Snapshot()
	} else {
		var encoder *json.Encoder
		var file *os.File
		if *record != "" {
			f, err := os.OpenFile(*record, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err != nil {
				return err
			}
			file = f
			defer file.Close()
			encoder = json.NewEncoder(f)
			if err := encoder.Encode(recordHeader{1, *account}); err != nil {
				return err
			}
		}
		finish := errors.New("observation completed")
		readCtx, finishRead := context.WithCancelCause(ctx)
		defer finishRead(nil)
		var timer *time.Timer
		err := readLive(readCtx, *account, *scheme, *ini, *port, func(e plaza.Event) error {
			if readCtx.Err() != nil {
				return nil
			}
			if err := r.Apply(e); err != nil {
				return err
			}
			if encoder != nil {
				if err := encoder.Encode(e); err != nil {
					return err
				}
			}
			if timer == nil && (e.Kind == "commit" || e.Kind == "online") {
				_, reason = r.Snapshot()
				if reason == "" {
					if *observe == 0 {
						finishRead(finish)
					} else {
						timer = time.AfterFunc(*observe, func() { finishRead(finish) })
					}
				}
			}
			return nil
		})
		if timer != nil {
			timer.Stop()
		}
		latest, reason = r.Snapshot()
		if !errors.Is(context.Cause(readCtx), finish) || !errors.Is(err, context.Canceled) {
			return fmt.Errorf("private snapshot unavailable (%s): %w", reason, err)
		}
		if reason != "" {
			return errors.New(reason)
		}
		if file != nil {
			if err := encoder.Encode(plaza.Event{Kind: "end"}); err != nil {
				return err
			}
			if err := file.Sync(); err != nil {
				return err
			}
		}
	}
	if reason != "" {
		return errors.New(reason)
	}
	return json.NewEncoder(os.Stdout).Encode(latest)
}

func readRecord(input io.Reader, account string, r *plaza.Replica) error {
	d := json.NewDecoder(input)
	d.DisallowUnknownFields()
	var header recordHeader
	if err := d.Decode(&header); err != nil {
		return err
	}
	if header != (recordHeader{1, account}) {
		return errors.New("record version or account mismatch")
	}
	for {
		var e plaza.Event
		if err := d.Decode(&e); err != nil {
			return fmt.Errorf("incomplete record: %w", err)
		}
		if e.Kind == "end" {
			if err := d.Decode(&e); !errors.Is(err, io.EOF) {
				return errors.New("data after record end")
			}
			break
		}
		if err := r.Apply(e); err != nil {
			return err
		}
	}
	return nil
}

type recordHeader struct {
	Version int    `json:"version"`
	Account string `json:"account"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
