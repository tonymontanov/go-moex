// Проверяет публичные подписки SPECTRA только на Т0 и Т1.
// По флагу -frames пишет совместимую с ядром запись в stdout.
package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/tonymontanov/go-moex/forts"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	env := flag.String("stand", "", "t0 или t1")
	iface := flag.String("interface", "", "сетевой интерфейс")
	duration := flag.Duration("duration", 30*time.Second, "длительность от 1s до 15m")
	frames := flag.Bool("frames", false, "бинарная запись в stdout")
	flag.Parse()
	if flag.NArg() != 0 || *duration < time.Second || *duration > 15*time.Minute {
		return errors.New("неверные параметры записи")
	}
	if *frames {
		st, err := os.Stdout.Stat()
		if err != nil || st.Mode()&os.ModeCharDevice != 0 {
			return errors.New("нужен файл или канал")
		}
	}
	cfg, base, err := forts.SpectraTestFeeds(*env, *iface)
	if err != nil {
		return err
	}
	var count [4][2]int
	writer := bufio.NewWriterSize(os.Stdout, 256<<10)
	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()
	err = forts.ReceiveSIMBAReady(ctx, cfg, func() {
		fmt.Fprintf(os.Stderr, "%s SIMBA joined=8\n", *env)
	}, func(p forts.SIMBAPacket) error {
		if len(p.Data) < 24 || int(binary.LittleEndian.Uint16(p.Data[4:])) != len(p.Data) {
			return errors.New("неверная длина SIMBA")
		}
		count[p.Channel][p.Line-'A']++
		if !*frames {
			return nil
		}
		h := [12]byte{base + byte(p.Channel), p.Line}
		binary.LittleEndian.PutUint16(h[2:], uint16(len(p.Data)))
		binary.LittleEndian.PutUint64(h[4:], uint64(p.Received.UnixNano()))
		if _, err := writer.Write(h[:]); err != nil {
			return err
		}
		_, err := writer.Write(p.Data)
		return err
	})
	if flush := writer.Flush(); flush != nil {
		return flush
	}
	fmt.Fprintf(os.Stderr, "%s SIMBA A/B %v\n", *env, count)
	if !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	for _, pair := range count {
		if pair[0] == 0 || pair[1] == 0 {
			return errors.New("не все восемь потоков получены")
		}
	}
	return nil
}
