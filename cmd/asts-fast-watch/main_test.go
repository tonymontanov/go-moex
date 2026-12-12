package main

import (
	"flag"
	"net/netip"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/asts/fast"
	"github.com/tonymontanov/go-moex/internal/astsfast"
	"github.com/tonymontanov/go-moex/internal/pcap"
)

var currencyCapture = flag.String("asts-currency-pcap", "", "публичный dump-cur_09_45-10_15.cap.gz")
var equityCapture = flag.String("asts-equity-pcap", "", "публичный dump-eq_09_49-10_05.pcap.gz")

func archiveConfig() fast.Config {
	return fast.Config{Market: "currency", Board: "CETS", Symbol: "GLDRUB_TOM", Holdback: 100 * time.Millisecond, Silence: 15 * time.Second, MaxSnapshotAge: 5 * time.Minute, MaxDelay: 3 * time.Second, MaxFuture: time.Second}
}

func TestPublishedStream(t *testing.T) {
	for _, tc := range []struct {
		path, market, board, symbol, end string
		verified, report                 int64
		missing                          uint64
	}{
		{*currencyCapture, "currency", "CETS", "GLDRUB_TOM", "tracking", 36016, 37123, 0},
		{*equityCapture, "equity", "TQBR", "MGNT", "waiting", 101523, 103273, 1},
	} {
		t.Run(tc.symbol, func(t *testing.T) {
			if tc.path == "" {
				t.Skip("нет архива")
			}
			cfg := archiveConfig()
			cfg.Market, cfg.Board, cfg.Symbol = tc.market, tc.board, tc.symbol
			var last fast.View
			var published *fast.Book
			states := map[string]int{}
			err := replay(t.Context(), cfg, tc.path, time.Second, func(v fast.View) error {
				states[v.State]++
				if v.TradingEnabled || v.Resets != 0 || v.Recoveries != 0 || (v.Book != nil) != (v.State == "verified" || v.State == "tracking") {
					t.Fatalf("недопустимая публикация %+v", v)
				}
				for _, ch := range v.Channels {
					if ch.B {
						t.Fatal("нет физической B", ch)
					}
				}
				if b := v.Book; b != nil {
					if len(b.Bids) == 0 || len(b.Asks) == 0 || !b.Bids[0].Price.LessThan(b.Asks[0].Price) || b.Report < b.VerifiedReport || (b.Report == b.VerifiedReport) != (v.State == "verified") || b.VerifiedAt.Before(b.SnapshotAt) || v.Channels[0].Missing > 0 {
						t.Fatal(v.At, b)
					}
					published = b
				}
				last = v
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Log(states, last.State, last.Channels)
			if published == nil || published.VerifiedReport != tc.verified || published.Report != tc.report || last.State != tc.end || last.Channels[0].Missing != tc.missing || last.Pending != 0 || states["blocked"] == 0 || states["baseline"] == 0 {
				t.Fatal(last, published)
			}
		})
	}
}

// В архиве только A. Дублируем пакеты в памяти на B. После первой
// публикации убираем целевое обновление на A, затем на обеих линиях.
func TestPublishedLoss(t *testing.T) {
	if *currencyCapture == "" {
		t.Skip("нет архива")
	}
	c := archiveConfig()
	s, err := fast.New(c)
	if err != nil {
		t.Fatal(err)
	}
	src, err := pcap.Open(*currencyCapture, "")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	mirror := map[netip.AddrPort]netip.AddrPort{}
	for _, name := range []string{"OLR", "OLS", "IDF", "ISF"} {
		a, _ := fast.Destination(c.Market, name, "A")
		mirror[a], _ = fast.Destination(c.Market, name, "B")
	}
	olr, _ := fast.Destination(c.Market, "OLR", "A")
	var next time.Time
	var lost int64
	stage := 0
	for {
		p, err := src.Reader.Next()
		if err != nil {
			t.Fatalf("этап %d: %v", stage, err)
		}
		if !p.TS.Before(next) {
			next = p.TS.Add(250 * time.Millisecond)
			v, err := s.Poll(p.TS)
			if err != nil || v.TradingEnabled || v.Resets != 0 {
				t.Fatal(v, err)
			}
			switch stage {
			case 0:
				if v.Book != nil {
					stage++
				}
			case 2:
				if v.Channels[0].Missing != 0 {
					t.Fatal(v)
				}
				if v.Book != nil && v.Book.Report >= lost {
					stage++
					t.Log("принято с B", lost, v.At)
				}
			case 4:
				if v.Channels[0].Missing > 0 {
					if v.Book != nil || v.State != "waiting" {
						t.Fatal(v)
					}
					stage++
					t.Log("книга снята", v.At)
				}
			case 5:
				if v.Book != nil {
					t.Fatal("пропущена новая база", v)
				}
				if v.State == "baseline" && v.Recoveries == 1 {
					stage++
					t.Log("новая база", v.At)
				}
			case 6:
				if v.Book != nil {
					if v.Recoveries != 1 || v.Channels[0].Missing != 1 || v.Book.VerifiedReport <= lost {
						t.Fatal(v)
					}
					t.Log("повторная сверка", v.Book.VerifiedReport, v.At)
					return
				}
			}
		}
		a := netip.AddrPortFrom(netip.AddrFrom4(p.DstIP), p.DstPort)
		b, ok := mirror[a]
		if !ok {
			continue
		}
		drop := false
		if a == olr && (stage == 1 || stage == 3) {
			m, err := astsfast.Decode(p.Payload)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range m.Entries {
				if e.Symbol == c.Symbol && e.Board == c.Board {
					lost = e.Report
					stage++
					drop = true
					t.Log("пропускаем на A, также на B при втором отказе", m.Sequence, lost, p.TS)
					break
				}
			}
		}
		if !drop {
			if err := s.Feed(p.TS, a, p.Payload); err != nil {
				t.Fatal(err)
			}
		}
		if !drop || stage != 4 {
			if err := s.Feed(p.TS, b, p.Payload); err != nil {
				t.Fatal(err)
			}
		}
	}
}
