//go:build linux && amd64 && cgate && cgo

package plaza

import (
	"encoding/binary"
	"testing"
)

// position в этой проверке имеет намеренно несмежные поля. Транспорт должен
// брать смещения из согласованной схемы и отфильтровывать чужой раздел.
func TestPositionLayoutAndAccount(t *testing.T) {
	l := listener{account: "TEST001", layout: map[string]map[string]field{"position": {
		"replID": {0, 8, "i8"}, "replRev": {8, 8, "i8"}, "replAct": {16, 8, "i8"},
		"client_code": {24, 8, "c7"}, "isin_id": {40, 4, "i4"}, "xpos": {48, 8, "i8"},
	}}}
	data := make([]byte, 56)
	binary.LittleEndian.PutUint64(data, 101)
	binary.LittleEndian.PutUint64(data[8:], 102)
	binary.LittleEndian.PutUint32(data[40:], 303)
	qty := int64(-4)
	binary.LittleEndian.PutUint64(data[48:], uint64(qty))
	for _, tc := range []struct {
		account string
		removed bool
	}{{"TEST001", false}, {"TEST002", true}} {
		copy(data[24:], tc.account)
		r, err := l.decode("position", data)
		if err != nil || r.Removed != tc.removed || r.ID != 101 || r.Rev != 102 {
			t.Fatal(r, err)
		}
		if tc.removed && (r.Quantity != 0 || r.Instrument != 0) {
			t.Fatal("foreign position exposed")
		}
		if !tc.removed && (r.Quantity != -4 || r.Instrument != 303) {
			t.Fatal(r)
		}
	}
	if _, err := l.decode("position", data[:50]); err == nil {
		t.Fatal("truncated message accepted")
	}
}

func TestFundsDecodeOnlySelectedAccount(t *testing.T) {
	l := listener{withFunds: true, account: "TEST001", layout: map[string]map[string]field{"part": {
		"replID": {0, 8, "i8"}, "replRev": {8, 8, "i8"}, "replAct": {16, 8, "i8"}, "client_code": {24, 8, "c7"},
	}}}
	data := make([]byte, 32)
	binary.LittleEndian.PutUint64(data, 1)
	binary.LittleEndian.PutUint64(data[8:], 1)
	copy(data[24:], "TEST002")
	r, err := l.decode("part", data)
	if err != nil || !r.Removed || r.funds != nil {
		t.Fatal(err, r.Removed)
	}
	copy(data[24:], "TEST001")
	l.withFunds = false
	r, err = l.decode("part", data)
	if err != nil || r.Removed || r.funds != nil {
		t.Fatal("ordinary participant visibility exposed money")
	}
}
