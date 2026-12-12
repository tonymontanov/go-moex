package main

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tonymontanov/go-moex/internal/astsfast"
	"github.com/tonymontanov/go-moex/internal/pcap"
)

var currencyCapture = flag.String("asts-currency-pcap", "", "публичный dump-cur_09_45-10_15.cap.gz")

// В архиве только A. Дублируем UDP на адрес B с сохранением времени и
// вносим один отказ. Временный файл содержит лишь OLR и OLS.
func pairedCapture(t *testing.T, fault string) string {
	t.Helper()
	src, err := pcap.Open(*currencyCapture, "")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	path := filepath.Join(t.TempDir(), "paired.pcap")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	w, err := pcap.NewWriter(f)
	if err != nil {
		t.Fatal(err)
	}
	expected, err := os.ReadFile("../../internal/astsfast/testdata/30956.udp")
	if err != nil {
		t.Fatal(err)
	}
	lostFragment := false
	for {
		p, err := src.Reader.Next()
		if err != nil {
			t.Fatal(err)
		}
		if p.Index >= 100000 {
			break
		}
		if p.DstPort != 18001 && p.DstPort != 18002 {
			continue
		}
		target := p.Index == 30955
		if target && !bytes.Equal(p.Payload, expected) {
			t.Fatal("другая версия архива")
		}
		skipA := target && (fault == "A" || fault == "AB")
		if fault == "fragment" && !lostFragment && p.DstPort == 18002 {
			m, err := astsfast.Decode(p.Payload)
			if err != nil {
				t.Fatal(err)
			}
			if m.Board == "CETS" && m.Symbol == "GLDRUB_TOM" && !m.First && !m.Last {
				skipA, lostFragment = true, true
			}
		}
		if !skipA {
			if err := w.WriteUDP(p.TS, p.SrcIP, p.DstIP, p.SrcPort, p.DstPort, p.Payload); err != nil {
				t.Fatal(err)
			}
		}
		if target && fault == "AB" {
			continue
		}
		if target && fault == "conflict" {
			p.Payload = bytes.Clone(p.Payload)
			p.Payload[24] = 0xb2 // MDEntryID первой заявки меняется с 0 на 2.
		}
		p.DstIP[3] += 128
		if err := w.WriteUDP(p.TS, p.SrcIP, p.DstIP, p.SrcPort, p.DstPort+1000, p.Payload); err != nil {
			t.Fatal(err)
		}
	}
	if fault == "fragment" && !lostFragment {
		t.Fatal("не найден промежуточный фрагмент")
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestPublishedPair(t *testing.T) {
	if *currencyCapture == "" {
		t.Skip("нужен -asts-currency-pcap")
	}
	for _, fault := range []string{"none", "A", "fragment", "AB", "conflict"} {
		t.Run(fault, func(t *testing.T) {
			path := pairedCapture(t, fault)
			review := func(recover bool) (result, error) {
				r := result{Market: "currency", Review: astsfast.Review{Board: "CETS", Symbol: "GLDRUB_TOM", AllowRecovery: recover}}
				err := r.run(path)
				return r, err
			}
			r, err := review(false)
			switch fault {
			case "conflict":
				if err == nil || !strings.Contains(err.Error(), "разные данные") {
					t.Fatal(err)
				}
				return
			case "AB":
				if err == nil || !strings.Contains(err.Error(), "пропуск RptSeq 1 ") {
					t.Fatal(err)
				}
				r, err = review(true)
				if err != nil || r.Lines.CompletePair() || r.Lines.Updates.FirstMissing != 17393 || r.RecoveredAt != 358 || r.SkippedReports != 358 || r.Applied != 176 || r.Matched != 19 {
					t.Fatal(err, r.Lines, r.RecoveredAt)
				}
			default:
				if err != nil || !r.Lines.CompletePair() || r.Applied != 534 || r.Matched != 20 || r.Recoveries != 0 {
					t.Fatal(err, r.Lines)
				}
				if fault == "A" && r.Lines.Updates.OnlyB != 1 || fault == "fragment" && r.Lines.Snapshots.OnlyB != 1 {
					t.Fatal(r.Lines)
				}
			}
			if r.Orders != 403 || r.UnverifiedTail != 69 || r.LastReport != 534 || r.Incomplete != 0 {
				t.Fatal(r.Orders, r.UnverifiedTail, r.LastReport, r.Incomplete)
			}
		})
	}
}
