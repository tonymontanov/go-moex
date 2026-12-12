// Проверка исторической записи журнала заявок ASTS без сетевого доступа.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/tonymontanov/go-moex/internal/astsfast"
	"github.com/tonymontanov/go-moex/internal/pcap"
)

type result struct {
	astsfast.Review
	Market                                  string
	Decoded, OtherTemplates, UnverifiedTail int
	Lines                                   astsfast.LineReport
}

func (r *result) run(path string) error {
	if path == "" || r.Board == "" || r.Symbol == "" {
		return errors.New("нужны -pcap, -board и -symbol")
	}
	lines, err := astsfast.NewLines(r.Market, &r.Review)
	if err != nil {
		return err
	}
	s, err := pcap.Open(path, "")
	if err != nil {
		return err
	}
	defer s.Close()
	for {
		p, err := s.Reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if err := lines.Feed(p.DstIP, p.DstPort, p.Index+1, p.Payload); err != nil {
			return err
		}
	}
	if err := lines.Finish(); err != nil {
		return err
	}
	r.Lines = lines.LineReport
	r.UnverifiedTail = r.Tail()
	r.OtherTemplates = int(lines.Heartbeats)
	for _, s := range []astsfast.LineStats{lines.Updates, lines.Snapshots} {
		r.Decoded += int(s.OnlyA + s.OnlyB + s.Both)
	}
	r.Decoded -= r.OtherTemplates
	return nil
}

func main() {
	var r result
	path := flag.String("pcap", "", "единая запись Production2 A/B (PCAP, gzip или zip)")
	flag.StringVar(&r.Market, "market", "", "equity или currency")
	flag.StringVar(&r.Board, "board", "", "режим торгов")
	flag.StringVar(&r.Symbol, "symbol", "", "код инструмента")
	flag.BoolVar(&r.AllowRecovery, "recover", false, "при доказанном пропуске заново начать сверку с полного снимка")
	strict := flag.Bool("strict-lines", false, "требовать обе линии OLR и OLS и отсутствие пропусков в объединённом потоке")
	flag.Parse()
	if err := r.run(*path); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := json.NewEncoder(os.Stdout).Encode(r); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if *strict && !r.Lines.CompletePair() {
		fmt.Fprintln(os.Stderr, "нет парных пакетов A/B или есть пропуск в объединённом потоке")
		os.Exit(1)
	}
}
