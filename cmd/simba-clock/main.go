// simba-clock сравнивает биржевые метки в заголовках инкрементальных
// пакетов SIMBA SPECTRA. Одна строка JSON на файл, без склейки линий.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/tonymontanov/go-moex/internal/pcap"
	"github.com/tonymontanov/go-moex/internal/simba"
)

type sample struct {
	Record            uint64
	Seq               uint32
	Sent, Transaction uint64
}
type counts struct {
	Packets, Zero, Equal, Inverted uint64
	MaxInversionNS                 uint64
	Worst                          *sample
	MinPositiveDelayNS             uint64
}

func (c *counts) add(s sample) {
	c.Packets++
	switch {
	case s.Transaction == 0 || s.Sent == 0:
		c.Zero++
	case s.Transaction == s.Sent:
		c.Equal++
	case s.Transaction > s.Sent:
		c.Inverted++
		if d := s.Transaction - s.Sent; d > c.MaxInversionNS {
			c.MaxInversionNS = d
			c.Worst = &s
		}
	default:
		if d := s.Sent - s.Transaction; c.MinPositiveDelayNS == 0 || d < c.MinPositiveDelayNS {
			c.MinPositiveDelayNS = d
		}
	}
}

type report struct {
	File                    string
	Capture                 pcap.Stats
	NonIncremental, Invalid uint64
	Streams                 map[string]*counts
}

func scan(path string) (report, error) {
	r := report{File: path, Streams: make(map[string]*counts)}
	src, err := pcap.Open(path, "")
	if err != nil {
		return r, err
	}
	defer src.Close()
	type key struct {
		ip            [4]byte
		port, version uint16
		session       uint32
	}
	streams := map[key]*counts{}
	for {
		pkt, err := src.Reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return r, err
		}
		p, err := simba.ParsePacket(pkt.Payload, 0)
		if err != nil || p.Version() == 0 {
			r.Invalid++
			continue
		}
		inc, ok := p.Incremental()
		if !ok {
			r.NonIncremental++
			continue
		}
		k := key{pkt.DstIP, pkt.DstPort, p.Version(), inc.ExchangeTradingSessionID}
		c := streams[k]
		if c == nil {
			c = &counts{}
			streams[k] = c
			r.Streams[fmt.Sprintf("%s/v%d/%d", pcap.FormatAddr(k.ip, k.port), k.version, k.session)] = c
		}
		h := p.Header()
		c.add(sample{pkt.Index, h.MsgSeqNum, h.SendingTime, inc.TransactTime})
	}
	r.Capture = src.Reader.Stats()
	return r, nil
}
func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: simba-clock capture.pcap[.zip] ...")
		os.Exit(2)
	}
	out := json.NewEncoder(os.Stdout)
	for _, path := range os.Args[1:] {
		r, err := scan(path)
		if err == nil {
			err = out.Encode(r)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, path, err)
			os.Exit(1)
		}
	}
}
