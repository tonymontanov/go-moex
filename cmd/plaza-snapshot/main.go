// plaza-snapshot читает три приватные подписки SPECTRA до первого согласованного среза.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"

	"os"
	"os/signal"
	"slices"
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
	baseline := flag.Bool("baseline-only", false, "разрешить предварительное наблюдение без собственных строк; видимость раздела ещё не доказана")
	watch := flag.Bool("watch", false, "выводить промежуточные согласованные снимки в stdout до конца наблюдения")
	funds := flag.Bool("funds", false, "денежная строка выбранного раздела из FORTS_PART_REPL")
	member := flag.Bool("participant", false, "подтвердить видимость выбранного раздела в FORTS_PART_REPL")
	profile := flag.Bool("profile-binding", false, "подтвердить привязку текущего логина к разделу в REFDATA.user")
	clearingDate := flag.String("clearing-date", "", "сегодняшняя дата формирования остатков по Москве, YYYY-MM-DD")
	closing := flag.Int64("clearing-session", 0, "sess_id закрываемого торгового дня (PART type=5, CLR type=3)")
	opening := flag.Int64("part-session", 0, "sess_id загрузки следующего торгового дня; 0 — взять из первого PART type=1 после целевого type=5")
	position := flag.Int64("explicit-position", 0, "только явная позиция по isin_id с началом торгового и календарного дня")
	history := flag.Bool("cleared-positions", false, "только исторические позиции клиентского раздела по CLR")
	monitor := flag.Bool("risk-monitor", false, "INFO, REFDATA и биржевое ГО без заявок RMT")
	pair := flag.Bool("risk-pair", false, "INFO и REFDATA для сверки параметров риска")
	risk := flag.Bool("risk-parameters", false, "параметры фьючерсов и выбранного клиента FORTS_INFO_REPL")
	index := flag.Bool("position-index", false, "только диагностика привязки и явных строк POS")
	flag.Parse()
	explicit := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "explicit-position" {
			explicit = true
		}
	})
	if explicit && (*position <= 0 || *position > 2147483647 || *record != "" || *replay != "" || *baseline || *watch || *observe != 0 || *funds || *member || *profile || *clearingDate != "" || *closing != 0 || *opening != 0) {
		return errors.New("invalid explicit position mode")
	}
	usable := func(s plaza.Snapshot, reason string) bool {
		return reason == "" || (*baseline || explicit) && reason == plaza.EmptyVisibility && s.LatestEventSession > 0
	}
	if (*watch && (*observe <= 0 || *replay != "")) || len(*account) != 7 || *timeout <= 0 || *observe < 0 || *observe >= *timeout || (*baseline && (*record != "" || *replay != "")) || (*replay != "" && (*record != "" || *observe != 0)) {
		return errors.New("invalid account, timeout or record/replay combination")
	}
	r := plaza.NewReplica(*account)
	var latest plaza.Snapshot
	var reason string
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	if *monitor {
		if *pair {
			return errors.New("conflicting risk modes")
		}
		*pair = true
	}
	if *index || *risk || *pair {
		if *pair && (*index || *risk) || *index && *risk || *history || explicit || *replay != "" || *record != "" || *baseline || *watch || (!*monitor && *observe != 0) || *member || *profile || *funds || *clearingDate != "" || *closing != 0 || *opening != 0 {
			return errors.New("invalid position index mode")
		}
		if *risk || *pair {
			read := readRiskParameters
			if *pair {
				read = readRiskPair
				if *monitor {
					read = readRiskMonitor
					if *observe > 0 {
						read = func(ctx context.Context, account, dir, ini string, port int) (plaza.RiskParameters, error) {
							return observeRiskMonitor(ctx, account, dir, ini, port, *observe)
						}
					}
				}
			}
			result, err := read(ctx, *account, *scheme, *ini, *port)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(result)
		}
		result, err := readPositionIndex(ctx, *account, os.Getenv("MOEX_PLAZA2_LOGIN"), *scheme, *ini, *port)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	if *history {
		if explicit || *replay != "" || *record != "" || *baseline || *watch || *observe != 0 || *member || *profile || *funds || *clearingDate != "" || *closing != 0 || *opening != 0 {
			return errors.New("invalid history mode")
		}
		obs := plaza.NewClearedPositions(*account)
		c, finish := context.WithCancel(ctx)
		defer finish()
		var result *plaza.ClearedPositions
		err := readClearing(c, *account, *scheme, *ini, *port, func(e plaza.Event) error {
			if c.Err() != nil {
				return nil
			}
			if err := obs.Apply(e); err != nil {
				return err
			}
			result = obs.Snapshot()
			if result != nil {
				finish()
			}
			return nil
		})
		if result == nil || !errors.Is(err, context.Canceled) {
			return fmt.Errorf("incomplete CLR history: %w", err)
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	if *clearingDate != "" || *closing != 0 || *opening != 0 {
		if *replay != "" || *record != "" || *baseline || *watch || *observe != 0 || *member || *profile || *funds {
			return errors.New("invalid clearing mode")
		}
		return readClearingSnapshot(ctx, *account, *scheme, *ini, *port, *clearingDate, *closing, *opening)
	}
	if *funds {
		if *replay != "" || *record != "" || *baseline || *watch || *observe != 0 || *member || *profile {
			return errors.New("invalid funds mode")
		}
		return readFundsSnapshot(ctx, *account, *scheme, *ini, *port)
	}
	if *member || *profile {
		if *replay != "" || *record != "" || *baseline || *watch || *observe != 0 {
			return errors.New("invalid participant mode")
		}
		replica := plaza.NewParticipantReplica(*account)
		c, finish := context.WithCancel(ctx)
		defer finish()
		reader := readParticipant
		if *profile {
			reader = readProfile
		}
		matched, online := false, false
		rows := 0
		err := reader(c, *account, *scheme, *ini, *port, func(e plaza.Event) error {
			if c.Err() != nil {
				return nil
			}
			if err := replica.Apply(e); err != nil {
				return err
			}
			switch e.Kind {
			case "life", "close":
				online = false
				rows = 0
			case "online":
				online = true
			case "row":
				rows++
			}
			if replica.ParticipantVisible() {
				matched = true
				finish()
			}
			return nil
		})
		if !matched || !errors.Is(err, context.Canceled) {
			failure := plaza.DescribeFailure(err)
			return fmt.Errorf("current account visibility not corroborated by selected source: profile=%t stage=%s code=%d online=%t rows=%d", *profile, failure.Stage, failure.Code, online, rows)
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"account": *account, "visible": true})
	}
	if *replay != "" {
		f, err := os.Open(*replay)
		if err != nil {
			return err
		}
		defer f.Close()
		latest, err = plaza.Replay(f, *account)
		if err != nil {
			return err
		}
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
			if err := encoder.Encode(plaza.RecordHeader{Version: 1, Account: *account}); err != nil {
				return err
			}
		}
		finish := errors.New("observation completed")
		readCtx, finishRead := context.WithCancelCause(ctx)
		defer finishRead(nil)
		var timer *time.Timer
		var lastOutput time.Time
		var prior plaza.Snapshot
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
			if (timer == nil || *watch) && (e.Kind == "commit" || e.Kind == "online") {
				snapshot, why := r.Snapshot()
				reason = why
				if usable(snapshot, reason) {
					if *watch && (time.Since(lastOutput) >= 250*time.Millisecond ||
						snapshot.LatestEventSession != prior.LatestEventSession ||
						!slices.Equal(snapshot.Orders, prior.Orders) || !slices.Equal(snapshot.OrderLog, prior.OrderLog) ||
						!slices.Equal(snapshot.Deals, prior.Deals) || !slices.Equal(snapshot.Positions, prior.Positions)) {
						if err := json.NewEncoder(os.Stdout).Encode(snapshot); err != nil {
							return err
						}
						prior = snapshot
						lastOutput = time.Now()
					}
					if timer != nil {
						return nil
					}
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
		if !usable(latest, reason) {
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
	if !usable(latest, reason) {
		return errors.New(reason)
	}
	if explicit {
		if reason == plaza.EmptyVisibility {
			return errors.New("missing position row")
		}
		pos, err := latest.ExplicitPosition(int32(*position))
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(pos)
	}
	return json.NewEncoder(os.Stdout).Encode(latest)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
