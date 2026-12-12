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

func TestForeignClearingMoneySkippedBeforePrivateFields(t *testing.T) {
	l := listener{withClearing: true, account: "TEST001", layout: map[string]map[string]field{"money_clearing": {
		"replID": {0, 8, "i8"}, "replRev": {8, 8, "i8"}, "replAct": {16, 8, "i8"}, "client_code": {24, 8, "c7"},
	}}}
	data := make([]byte, 32)
	copy(data[24:], "TEST002")
	r, err := l.decode("money_clearing", data)
	if err != nil || !r.Removed || r.exchangeMoment != "" {
		t.Fatal("unexpected data from foreign account")
	}
}

func TestClearingEventDecode(t *testing.T) {
	l := listener{withClearing: true, name: Clearing, layout: map[string]map[string]field{"sys_events": {
		"replID": {0, 8, "i8"}, "replRev": {8, 8, "i8"}, "replAct": {16, 8, "i8"},
		"event_id": {24, 8, "i8"}, "sess_id": {32, 4, "i4"}, "event_type": {36, 4, "i4"}, "message": {40, 65, "c64"}, "server_time": {106, 10, "t"},
	}}}
	data := make([]byte, 116)
	binary.LittleEndian.PutUint64(data[24:], 37)
	binary.LittleEndian.PutUint32(data[32:], 230)
	binary.LittleEndian.PutUint32(data[36:], 3)
	copy(data[40:], "clearing_data_ready")
	binary.LittleEndian.PutUint16(data[106:], 2026)
	copy(data[108:], []byte{12, 8, 19, 15, 2})
	binary.LittleEndian.PutUint16(data[114:], 128)
	r, err := l.decode("sys_events", data)
	if err != nil || r.eventID != 37 || r.Session != 230 || r.eventType != 3 || r.eventName != "clearing_data_ready" || r.exchangeMoment != "2026-12-08T19:15:02.128" {
		t.Fatal("incorrect native CLR event", err)
	}
	data[108] = 13
	if _, err := l.decode("sys_events", data); err == nil {
		t.Fatal("invalid month accepted")
	}
}
