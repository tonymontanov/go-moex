//go:build linux && amd64 && cgate && cgo

package plaza

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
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
	layout := l.layout["position"]
	layout["xopen_qty"] = field{72, 8, "i8"}
	layout["xday_open_qty"] = field{60, 8, "i8"}
	data = append(data, make([]byte, 24)...)
	binary.LittleEndian.PutUint64(data[72:], uint64(qty))
	binary.LittleEndian.PutUint64(data[60:], 5)
	if r, err := l.decode("position", data); err != nil || r.openingKnown {
		t.Fatal("чужая строка", r, err)
	}
	copy(data[24:], "TEST001")
	if r, err := l.decode("position", data); err != nil || !r.openingKnown || r.tradeOpening != -4 || r.calendarOpening != 5 {
		t.Fatal(r, err)
	}
	if _, err := l.decode("position", data[:79]); err == nil {
		t.Fatal("усечённое открытие")
	}
	for _, bad := range []field{{72, 4, "i8"}, {72, 8, "i4"}} {
		layout["xopen_qty"] = bad
		if r, err := l.decode("position", data); err != nil || r.openingKnown || r.Quantity != -4 {
			t.Fatal(r, err)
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

func TestFuturesRateLayout(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	ini := filepath.Join(dir, "repl.ini")
	if err := os.WriteFile(ini, []byte("[p2syslog]\nlogfile=./repl.log\ntraceini=./repl.trace.ini\nlogtoconsole=0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	closeEnv, err := openNativeEnv(ini)
	if err != nil {
		t.Fatal(err)
	}
	defer closeEnv()
	l := listener{layout: map[string]map[string]field{"futures_rate": {
		"replID": {0, 8, "i8"}, "replRev": {8, 8, "i8"}, "replAct": {16, 8, "i8"},
		"isin_id": {24, 4, "i4"}, "sess_id": {28, 4, "i4"},
		"exchange_fee": {48, 15, "d26.2"}, "clearing_fee": {80, 15, "d26.2"},
	}}}
	data := make([]byte, 128)
	binary.LittleEndian.PutUint64(data, 101)
	binary.LittleEndian.PutUint64(data[8:], 102)
	binary.LittleEndian.PutUint32(data[24:], 4750368)
	binary.LittleEndian.PutUint32(data[28:], 11763)
	copy(data[48:], []byte{2, 26, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 12, 34, 56})
	copy(data[80:], []byte{2, 26, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 7})
	r, err := l.decode("futures_rate", data)
	if err != nil || r.rateExchange != "1234.56" || r.rateClearing != "1.07" || r.Instrument != 4750368 || r.Session != 11763 {
		t.Fatal(err, r.rateExchange, r.rateClearing)
	}
	if _, err = l.decode("futures_rate", data[:94]); err == nil {
		t.Fatal("truncated rate")
	}
	binary.LittleEndian.PutUint64(data[16:], 1)
	if r, err = l.decode("futures_rate", data); err != nil || !r.Removed || r.rateExchange != "" || r.rateClearing != "" {
		t.Fatal("deleted rate")
	}
}

func TestPrimaryTransactionBoundary(t *testing.T) {
	start := time.Now()
	for _, after := range []error{nil, errors.New("mismatch"), context.Canceled} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		reader := accountCheckReader{start: start, request: AccountCheck{Context: ctx, Confirm: func(s Snapshot, why string, m FundsSnapshot, at time.Time) error {
			calls++
			if !at.Equal(start) {
				t.Fatal("перенос времени сверки")
			}
			if calls == 1 {
				return ErrPrimaryTransaction
			}
			return after
		}}}
		if done, e := reader.confirm(Snapshot{}, "", FundsSnapshot{}); done || e != nil {
			t.Fatal("не дождались commit", done, e)
		}
		if after == context.Canceled {
			cancel()
		}
		if done, e := reader.confirm(Snapshot{}, "", FundsSnapshot{}); !done || e != after {
			t.Fatal(done, e)
		}
		if after == context.Canceled && calls != 1 {
			t.Fatal("подтверждение после отмены")
		}
		cancel()
	}
}

func TestCheckProgress(t *testing.T) {
	ctx, p := WithCheckProgress(t.Context())
	r := NewParticipantReplica("FZ0002X")
	r.states[Book].life = 1
	r.states[Positions].life = 2
	r.states[Positions].tx = true
	r.states[Participant].life = 1
	r.states[Participant].online = true
	reader := accountCheckReader{request: AccountCheck{Context: ctx, Confirm: func(Snapshot, string, FundsSnapshot, time.Time) error { return ErrPrimaryTransaction }}, progress: p, replica: r}
	if done, e := reader.poll(); done || e != nil || p.Code() != checkFunds<<8|225 {
		t.Fatal(done, e, p.Code())
	}
	if done, e := reader.confirm(Snapshot{}, "", FundsSnapshot{}); done || e != nil || p.Code() != checkPrimary<<8|225 {
		t.Fatal(done, e, p.Code())
	}
}

func TestDirectoryCString(t *testing.T) {
	l := listener{layout: map[string]map[string]field{"fut_vcb": {
		"replID": {0, 8, "i8"}, "replRev": {8, 8, "i8"}, "replAct": {16, 8, "i8"},
		"base_contract_code": {24, 26, "c25"}, "curr": {50, 4, "c3"}, "rate_id": {54, 4, "i4"},
	}}}
	data := make([]byte, 58)
	copy(data[24:], "BR\x00D")
	copy(data[50:], "USR")
	row, e := l.decode("fut_vcb", data)
	if e != nil || row.directory.base.Code != "BR" || row.directory.base.Currency != "USR" {
		t.Fatal("остаток буфера после нулевого терминатора", e)
	}
}

func TestProfileCString(t *testing.T) {
	l := listener{account: "FZ0001v", login: "sample", layout: map[string]map[string]field{"user": {
		"replID": {0, 8, "i8"}, "replRev": {8, 8, "i8"}, "replAct": {16, 8, "i8"},
		"client_code": {24, 8, "c7"}, "login": {32, 21, "c20"},
	}}}
	data := make([]byte, 53)
	copy(data[24:], l.account)
	for _, sample := range []struct {
		text  string
		other bool
	}{{"sample\x00tail", false}, {"sample2", true}, {"sam\x00ple", true}} {
		clear(data[32:])
		copy(data[32:], sample.text)
		r, e := l.decode("user", data)
		if e != nil || r.Removed != sample.other {
			t.Fatal("неверная привязка", e)
		}
	}
}

func TestIndependentFeeReader(t *testing.T) {
	for _, mode := range []string{"complete", "interrupted", "life", "pending", "wrong", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			start := time.Now()
			var result FuturesRate
			calls := 0
			f := feeReader{start: start, data: newRateReplica(), scope: RateCheck{Session: 1, Instrument: 2, Publish: func(v FuturesRate, at time.Time) {
				calls++
				if at != start {
					t.Fatal("неверное начало снимка")
				}
				result = v
			}}}
			apply := func(e Event) {
				if err := f.data.apply(e); err != nil {
					t.Fatal(err)
				}
			}
			apply(Event{Stream: FeeRate, Kind: "life", Value: 9})
			for _, e := range clearTxn(FeeRate, "futures_rate", Row{ID: 1, Rev: 2, Instrument: 2, Session: 1, rateExchange: "0.20", rateClearing: "0.10"}) {
				apply(e)
			}
			apply(Event{Stream: FeeRate, Kind: "online"})
			switch mode {
			case "life":
				apply(Event{Stream: FeeRate, Kind: "life", Value: 10})
			case "pending":
				apply(Event{Stream: FeeRate, Kind: "begin"})
			case "wrong":
				f.scope.Session++
			case "timeout":
				start = start.Add(-5 * time.Second)
				f.start = start
				f.listeners = []*listener{{}}
				done, ok := f.pollFee()
				if !done || ok {
					t.Fatal("срок")
				}
				f.listeners = nil
			}
			f.finish(mode != "interrupted" && mode != "timeout")
			if calls != 1 || (result.Revision == 2) != (mode == "complete") {
				t.Fatal(calls, result)
			}
		})
	}
}
