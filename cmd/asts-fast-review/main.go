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
}

func (r *result) run(path string) error {
	var updatePort uint16
	var update, snapshot uint32
	switch r.Market {
	case "equity":
		updatePort, update, snapshot = 18041, astsfast.EquityUpdate, astsfast.EquitySnapshot
	case "currency":
		updatePort, update, snapshot = 18001, astsfast.CurrencyUpdate, astsfast.CurrencySnapshot
	default:
		return errors.New("требуется -market equity или currency")
	}
	if path == "" || r.Board == "" || r.Symbol == "" {
		return errors.New("нужны -pcap, -board и -symbol")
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
		if p.DstPort != updatePort && p.DstPort != updatePort+1 {
			continue
		}
		m, err := astsfast.Decode(p.Payload)
		if errors.Is(err, astsfast.ErrUnsupported) {
			r.OtherTemplates++
			continue
		}
		if err != nil {
			return fmt.Errorf("кадр %d: %w", p.Index+1, err)
		}
		if p.DstPort == updatePort && m.Template != update || p.DstPort != updatePort && m.Template != snapshot {
			return fmt.Errorf("кадр %d: неожиданный шаблон %d", p.Index+1, m.Template)
		}
		r.Decoded++
		if err := r.Feed(m); err != nil {
			return fmt.Errorf("кадр %d: %w", p.Index+1, err)
		}
	}
	r.UnverifiedTail = r.Tail()
	return r.Finish()
}
func main() {
	var r result
	path := flag.String("pcap", "", "путь к записи PCAP, включая gzip и zip")
	flag.StringVar(&r.Market, "market", "", "equity или currency")
	flag.StringVar(&r.Board, "board", "", "режим торгов")
	flag.StringVar(&r.Symbol, "symbol", "", "код инструмента")
	flag.Parse()
	if err := r.run(*path); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := json.NewEncoder(os.Stdout).Encode(r); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
