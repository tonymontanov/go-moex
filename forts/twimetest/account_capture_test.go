package twimetest

import (
	"bytes"
	"testing"

	"github.com/tonymontanov/go-moex/forts/plaza"
)

func TestAccountCapture(t *testing.T) {
	a := NewAccountGateway(t, "FZ0002X", 5323998)
	funds := &plaza.FundsSnapshot{Account: "FZ0002X", Life: 40, Revision: 7, ParticipantMoney: plaza.ParticipantMoney{Free: "112.34", Blocked: "0.50", VMReserve: "1.01", LimitsSet: true, Moment: "2026-12-16T12:00:00.000"}}
	for _, tc := range []struct {
		part    *plaza.FundsSnapshot
		opening bool
	}{{nil, true}, {funds, false}, {funds, true}} {
		var buf bytes.Buffer
		if err := a.WriteAccountCapture(&buf, tc.opening, tc.part); err != nil {
			t.Fatal(err)
		}
		r, err := plaza.ReplayAccount(&buf, "FZ0002X")
		if tc.part == nil {
			if err == nil {
				t.Fatal("нет PART")
			}
			continue
		}
		if err != nil || r.Funds != *funds || len(r.Last) != 4 || r.Start.After(r.End) || r.Interrupted || r.Empty {
			t.Fatal(err, r)
		}
		pos, err := r.Snapshot.ExplicitPosition(5323998)
		if (err == nil) != tc.opening || tc.opening && (pos.Current != 0 || pos.TradeOpening != 0 || pos.Revision != 1) {
			t.Fatal(pos, err)
		}
	}
}
