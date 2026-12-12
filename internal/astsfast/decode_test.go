package astsfast

import (
	"os"
	"testing"
)

func TestPublishedFrames(t *testing.T) {
	for _, tc := range []struct {
		file                         string
		template                     uint32
		symbol, side, id, price, qty string
		report                       int64
		count                        int
	}{
		{"31", 2920, "MGNT", "1", "3706986", "3027.5", "12", 63521, 1},
		{"94", 2910, "KRKN", "0", "3543254", "10600", "4", 1914, 20},
		{"30956", 3710, "GLDRUB_TOM", "0", "0", "10220", "10", 1, 2},
		{"33815", 3700, "AMDRUB_TOM", "1", "604", "21.4", "1", 26, 26},
	} {
		t.Run(tc.file, func(t *testing.T) {
			raw, err := os.ReadFile("testdata/" + tc.file + ".udp")
			if err != nil {
				t.Fatal(err)
			}
			m, err := Decode(raw)
			if err != nil || m.Template != tc.template || len(m.Entries) != tc.count {
				t.Fatal(err, m.Template, len(m.Entries))
			}
			e := m.Entries[0]
			if e.Symbol != tc.symbol || e.Kind != tc.side || e.ID != tc.id || e.Price.String() != tc.price || e.Quantity.String() != tc.qty || e.Report != tc.report {
				t.Fatal(e)
			}
			if m.Snapshot && (!m.First || !m.Last || m.Watermark <= 0) {
				t.Fatal("неполный снимок")
			}
			if tc.template == 3710 {
				next := m.Entries[1]
				if next.ID != "1" || next.Action != 0 || next.Kind != "0" || next.Price.String() != "10217" || next.Report != 2 || next.Symbol != e.Symbol {
					t.Fatal(next)
				}
			}
			for i := range raw {
				if _, err := Decode(raw[:i]); err == nil {
					t.Fatalf("принят обрыв на байте %d", i)
				}
			}
			if _, err := Decode(append(raw, 0x80)); err == nil {
				t.Fatal("принят лишний байт")
			}
			raw[0] ^= 1
			if _, err := Decode(raw); err == nil {
				t.Fatal("номер UDP не совпадает с 34")
			}
		})
	}
}

func TestLongIntegers(t *testing.T) {
	for _, tc := range []struct {
		first         byte
		signed, valid bool
	}{{1, false, true}, {2, false, false}, {0, true, true}, {127, true, true}, {126, true, false}, {1, true, false}} {
		d := decoder{data: []byte{tc.first, 0, 0, 0, 0, 0, 0, 0, 0, 128}}
		d.number(tc.signed)
		if (d.err == nil) != tc.valid {
			t.Fatal(tc, d.err)
		}
	}
}
