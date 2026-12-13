package astsfast

import (
	"os"
	"strings"
	"testing"

	"github.com/shopspring/decimal"
)

func published(t *testing.T, file string) Message {
	t.Helper()
	raw, err := os.ReadFile("testdata/" + file + ".udp")
	if err != nil {
		t.Fatal(err)
	}
	for i := range raw {
		if _, err := Decode(raw[:i]); err == nil {
			t.Fatalf("%s: принят обрыв %d", file, i)
		}
	}
	m, err := Decode(raw)
	if err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	if _, err := Decode(append(raw, 128)); err == nil {
		t.Fatal("принят хвост пакета")
	}
	return m
}

func TestPublishedDefinitions(t *testing.T) {
	for _, tc := range []struct {
		file, board, symbol, period, currency, tick string
		seq                                         uint32
		total, status                               int64
	}{
		{"cur-1344", "CETS", "GLDRUB_TOM", "NA", "GLD", "0.1", 80, 802, 18},
		{"eq-34280", "TQBR", "MGNT", "N", "RUB", "0.5", 88458, 91811, 17},
	} {
		m := published(t, tc.file)
		d := m.Definition
		if m.Template != SecurityDefinition || m.Symbol != tc.symbol || m.Sequence != tc.seq || d.Total != tc.total || d.Currency != tc.currency || d.SettlementCurrency != "RUB" || d.Tick.String() != tc.tick {
			t.Fatal(m, d)
		}
		count := 0
		for _, rule := range d.Rules {
			if rule.Board == tc.board {
				count++
				if rule.RoundLot.String() != "1" || rule.LotDivider != 1 || rule.Period != tc.period || rule.Status != tc.status {
					t.Fatal(rule)
				}
			}
		}
		if count != 1 {
			t.Fatal(d.Rules)
		}
	}
}

func TestPublishedStatus(t *testing.T) {
	for _, tc := range []struct {
		file, board, period string
		seq                 uint32
		code                int64
		sent                uint64
	}{
		{"cur-30932", "CETS", "S", 18184, 119, 251208065000001726},
		{"cur-94981", "CETS", "NA", 18778, 18, 251208065933103269},
		{"cur-97873", "CETS", "N", 18953, 17, 251208070000008399},
		{"eq-85318", "TQBR", "NA", 178463, 18, 251208064959121800},
		{"eq-86949", "TQBR", "N", 178805, 17, 251208065000261444},
		{"cur-97744", "MOEX FX Market", "", 18824, 112, 251208070000006055},
		{"eq-86745", "MOEX Stock Market", "", 178610, 112, 251208065000247583},
	} {
		m := published(t, tc.file)
		book := Review{Board: "CETS", Symbol: "GLDRUB_TOM"}
		if strings.HasPrefix(tc.file, "eq-") {
			book.Board, book.Symbol = "TQBR", "MGNT"
		}
		r := Reference{}
		if err := r.feed(statuses, m, &book); err != nil || len(r.Events) != 1 {
			t.Fatal(tc.file, err, m)
		}
		e := r.Events[0]
		if e.Sequence != tc.seq || e.Board != tc.board || e.Period != tc.period || e.Code != tc.code || e.SendingTime != tc.sent {
			t.Fatal(tc.file, e)
		}
		if m.Template == SecurityStatus {
			if book.Board == "CETS" && e.Auction != nil || book.Board == "TQBR" && (e.Auction == nil || *e.Auction != 0) {
				t.Fatal(e)
			}
			m.Board = "OTHER"
			if err := r.feed(statuses, m, &book); err != nil || len(r.Events) != 1 {
				t.Fatal(err, r.Events)
			}
		}
	}
}

func TestCatalogBoundaries(t *testing.T) {
	m := published(t, "cur-1344")
	book := Review{Board: "CETS", Symbol: "GLDRUB_TOM"}
	r := Reference{}
	ingest := func(m Message) error { return r.feed(definitions, m, &book) }
	if err := ingest(m); err != nil || r.Latest != nil || r.finish() == nil {
		t.Fatal(err)
	}
	m.Sequence = 1
	m.Definition.Total = 2
	if err := ingest(m); err != nil || r.Latest != nil {
		t.Fatal(err)
	}
	early := r
	if err := early.feed(definitions, m, &book); err == nil {
		t.Fatal("оборванный цикл")
	}
	dup := r
	m.Sequence = 2
	if err := dup.feed(definitions, m, &book); err == nil {
		t.Fatal("двойной режим")
	}
	order := published(t, "30956")
	if err := r.checkPrices(order, &book); err != nil || r.PricesBeforeDefinition != 2 || r.CheckedPrices != 0 {
		t.Fatal(err)
	}
	m.Symbol = "OTHER"
	if err := ingest(m); err != nil || r.Latest == nil || r.CompleteCycles != 1 || r.finish() == nil {
		t.Fatal(err)
	}
	r.Statuses.last = 10
	if err := r.finish(); err != nil {
		t.Fatal(err)
	}
	if err := r.checkPrices(order, &book); err != nil || r.CheckedPrices != 2 {
		t.Fatal(err)
	}
	order.Entries[0].Price = decimal.New(1001, -2)
	if err := r.checkPrices(order, &book); err == nil {
		t.Fatal("дробная часть шага")
	}
	if err := ingest(m); err == nil {
		t.Fatal("лишняя запись")
	}
	r.Statuses.FirstMissing, r.Statuses.Missing = 5, 1
	if err := r.finish(); err == nil {
		t.Fatal("пропуск ISF")
	}
}

func TestReferenceLineIsolation(t *testing.T) {
	r := Review{Board: "CETS", Symbol: "GLDRUB_TOM"}
	l, err := NewLines("currency", &r)
	if err != nil {
		t.Fatal(err)
	}
	l.Reference = &Reference{}
	for i, port := range []uint16{18009, 19009, 18010, 19010} {
		ip := [4]byte{239, 195, 1, byte(port % 1000)}
		if port >= 19000 {
			ip[3] += 128
		}
		if err := l.Feed(ip, port, uint64(i+1), heartbeat(42, 123)); err != nil {
			t.Fatal(err)
		}
	}
	for l.queue.Len() > 0 {
		if err := l.emit(); err != nil {
			t.Fatal(err)
		}
	}
	if !l.Reference.CompletePair() || l.CompletePair() || l.Reference.finish() == nil {
		t.Fatal(l.Reference)
	}
}

func TestReferenceLoss(t *testing.T) {
	for port, name := range map[uint16]string{18009: "IDF", 18010: "ISF"} {
		l, err := NewLines("currency", &Review{})
		if err != nil {
			t.Fatal(err)
		}
		l.Reference = &Reference{}
		for _, n := range []uint32{1, 3} {
			if err := l.Feed([4]byte{239, 195, 1, byte(port % 1000)}, port, uint64(n), heartbeat(n, uint64(n))); err != nil {
				t.Fatal(err)
			}
		}
		if err := l.Finish(); err == nil || !strings.Contains(err.Error(), "пропуск "+name+" 2") {
			t.Fatal(err)
		}
	}
}
