package twimetest

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/internal/twime"
)

// Capturing the account model needs no TCP listener or background heartbeat.
func captureModel() *AccountGateway {
	return &AccountGateway{account: "FZ0002X", instrument: 5323998, life: AccountLife,
		position: plaza.Row{ID: 1, Rev: 1, Instrument: 5323998}}
}

func TestAccountCapture(t *testing.T) {
	a := captureModel()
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
		if err != nil || r.Funds != *funds || len(r.Last) != 4 || r.Start.After(r.End) || r.Interrupted || r.Empty || r.MissingFields == tc.opening {
			t.Fatal(err, r)
		}
		pos, err := r.Snapshot.ExplicitPosition(5323998)
		if (err == nil) != tc.opening || tc.opening && (pos.Current != 0 || pos.TradeOpening != 0 || pos.Revision != 1) {
			t.Fatal(pos, err)
		}
	}
}

type replayPoint struct {
	Snapshot plaza.Snapshot
	Funds    plaza.FundsSnapshot
	Position plaza.PositionQuantities
}

// The child only receives the closed journal. Re-encoding every event through
// the production writer also checks fields invisible in the final snapshot.
func replayCapture(t *testing.T) {
	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		t.Fatal(err)
	}
	const account = "FZ0002X"
	record, events, err := plaza.AccountEvents(bytes.NewReader(raw), account, 256)
	if err != nil || record.MissingFields || !record.Interrupted {
		t.Fatal("account history", err, record)
	}
	var encoded bytes.Buffer
	var source []AccountEvent
	w, err := plaza.NewAccountRecorder(&encoded, account)
	if err != nil {
		t.Fatal(err)
	}
	replica := plaza.NewParticipantReplica(account)
	var points []replayPoint
	for i, e := range events {
		if e.ReceivedNS != e.Received.UnixNano() {
			t.Fatal("callback timestamp", i)
		}
		if err := w.WriteEvent(e.Event); err != nil {
			t.Fatal(i, err)
		}
		source = append(source, AccountEvent{Event: e.Event})
		if err := replica.Apply(e.Event); err != nil {
			t.Fatal(i, err)
		}
		s, _ := replica.Snapshot()
		f, _ := replica.ParticipantFunds()
		pos, _ := s.ExplicitPosition(5323998)
		points = append(points, replayPoint{s, f, pos})
	}
	got, err := w.Finish()
	if err != nil || !reflect.DeepEqual(got, record) || !bytes.Equal(encoded.Bytes(), raw) {
		t.Fatal("v2 round trip changed the record", err)
	}
	var model bytes.Buffer
	if err := WriteAccountEvents(&model, account, source); err != nil || !bytes.Equal(model.Bytes(), raw) {
		t.Fatal("model encoder lost source fields", err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(points); err != nil {
		t.Fatal(err)
	}
}

func TestAccountCaptureProcess(t *testing.T) {
	if os.Getenv("GO_MOEX_REPLAY_CHILD") == "1" {
		replayCapture(t)
		return
	}
	a := captureModel()
	a.position.Quantity = 5
	opening := PositionOpening{Trade: 5, Calendar: -2}
	money := plaza.ParticipantMoney{Free: "999999999999999999999999.99", Blocked: "123.00", VMReserve: "-0.01", LimitsSet: true, Moment: "2026-12-21T23:59:59.999"}
	next := money
	next.Free, next.Moment = "998.70", "2026-12-22T00:00:00.001"
	start := time.Date(2026, 12, 21, 23, 59, 59, 999999970, time.UTC).UnixNano()
	var events []AccountEvent
	// Only the explicitly specified boundaries may change a cursor.
	changes := make(map[int]plaza.Cursor)
	add := func(e plaza.Event) {
		e.ReceivedNS = start + int64(len(events))
		events = append(events, AccountEvent{Event: e})
	}
	cursor := func(life int64, online bool, revisions map[string]int64) {
		changes[len(events)-1] = plaza.Cursor{Life: life, Online: online, Revisions: revisions}
	}
	control := func(s plaza.Stream, kind string) { add(plaza.Event{Stream: s, Kind: kind}) }
	row := func(s plaza.Stream, table string, r plaza.Row) {
		add(plaza.Event{Stream: s, Kind: "row", Table: table, Row: &r})
	}
	position := func(op PositionOpening) {
		row(plaza.Positions, "position", a.position)
		events[len(events)-1].Opening = &op
	}
	part := func(rev int64, m plaza.ParticipantMoney) {
		row(plaza.Participant, "part", plaza.Row{ID: 1<<53 + 1, Rev: rev})
		events[len(events)-1].Funds = &m
	}
	life := func(s plaza.Stream, n int64) {
		add(plaza.Event{Stream: s, Kind: "life", Value: n})
		cursor(n, false, map[string]int64{})
	}
	online := func(s plaza.Stream, n int64) {
		control(s, "online")
		cursor(n, true, map[string]int64{})
	}
	for _, s := range []plaza.Stream{plaza.Book, plaza.Trades, plaza.Positions, plaza.Participant} {
		life(s, a.life)
		online(s, a.life)
	}
	control(plaza.Book, "begin")
	row(plaza.Book, "info", plaza.Row{ID: 9, Rev: 4, Publication: 1, TradesLife: a.life})
	control(plaza.Book, "commit")
	cursor(a.life, true, map[string]int64{"info": 4})
	control(plaza.Trades, "begin")
	row(plaza.Trades, "sys_events", plaza.Row{ID: 1, Rev: 6, Session: AccountSession})
	control(plaza.Trades, "commit")
	cursor(a.life, true, map[string]int64{"sys_events": 6})
	control(plaza.Positions, "begin")
	position(opening)
	control(plaza.Positions, "commit")
	cursor(a.life, true, map[string]int64{"position": 1})
	control(plaza.Participant, "begin")
	part(7, money)
	control(plaza.Participant, "commit")
	cursor(a.life, true, map[string]int64{"part": 7})
	initial := len(events) - 1

	// Two fills increase the position and the third only partially exits it.
	var fills []int
	for i, qty := range []uint32{3, 2, 4} {
		ack := twime.NewOrderSingleResponse{Side: twime.SideBuy}
		if i == 2 {
			ack.Side = twime.SideSell
		}
		a.execute(plaza.Row{
			Session: AccountSession, Instrument: a.instrument, Order: int64(900 + i),
			Price: "12345.67001", Side: int8(ack.Side), Remaining: int64(qty),
		}, ack, qty)
		control(plaza.Trades, "begin")
		row(plaza.Trades, "orders_log", a.rows[i])
		row(plaza.Trades, "user_deal", a.deals[i])
		control(plaza.Trades, "commit")
		cursor(a.life, true, map[string]int64{"sys_events": 6, "orders_log": int64(i + 1), "user_deal": int64(i + 1)})
		control(plaza.Positions, "begin")
		position(opening)
		control(plaza.Positions, "commit")
		cursor(a.life, true, map[string]int64{"position": a.position.Rev})
		fills = append(fills, len(events)-1)
	}
	control(plaza.Positions, "begin")
	add(plaza.Event{Stream: plaza.Positions, Kind: "clear", Table: "position", Value: math.MaxInt64})
	row(plaza.Positions, "position", plaza.Row{ID: 1, Rev: 5, Removed: true})
	control(plaza.Positions, "rollback")
	control(plaza.Participant, "begin")
	part(8, next)
	control(plaza.Participant, "rollback")
	rolledBack := len(events) - 1
	add(plaza.Event{Stream: plaza.Positions, Kind: "clear", Table: "position", Value: a.position.Rev + 1})
	cleared := len(events) - 1
	control(plaza.Positions, "begin")
	a.position.Rev++
	position(opening)
	control(plaza.Positions, "commit")
	cursor(a.life, true, map[string]int64{"position": 5})
	atFloor := len(events) - 1
	control(plaza.Positions, "begin")
	row(plaza.Positions, "position", plaza.Row{ID: a.position.ID, Rev: 6, Removed: true})
	control(plaza.Positions, "commit")
	cursor(a.life, true, map[string]int64{"position": 6})
	posDeleted := len(events) - 1
	add(plaza.Event{Stream: plaza.Positions, Kind: "clear", Table: "position", Value: math.MaxInt64})
	cursor(a.life, true, map[string]int64{"position": 0})
	control(plaza.Participant, "begin")
	row(plaza.Participant, "part", plaza.Row{ID: 1<<53 + 1, Rev: 9, Removed: true, Price: "discard"})
	events[len(events)-1].Funds = &money
	control(plaza.Participant, "commit")
	cursor(a.life, true, map[string]int64{"part": 9})
	deleted := len(events) - 1

	control(plaza.Positions, "close")
	cursor(0, false, map[string]int64{})
	life(plaza.Positions, 31)
	control(plaza.Trades, "begin")
	row(plaza.Trades, "sys_events", plaza.Row{ID: 2, Rev: 7, Session: AccountSession + 1})
	control(plaza.Trades, "commit")
	cursor(a.life, true, map[string]int64{"sys_events": 7, "orders_log": 3, "user_deal": 3})
	a.position.Rev = 1
	control(plaza.Positions, "begin")
	position(PositionOpening{Trade: 5, Calendar: a.position.Quantity})
	control(plaza.Positions, "commit")
	cursor(31, false, map[string]int64{"position": 1})
	control(plaza.Positions, "online")
	cursor(31, true, map[string]int64{"position": 1})
	life(plaza.Participant, 41)
	online(plaza.Participant, 41)
	control(plaza.Participant, "begin")
	part(1, next)
	row(plaza.Participant, "part", plaza.Row{ID: 88, Rev: 3, Removed: true})
	control(plaza.Participant, "commit")
	cursor(41, true, map[string]int64{"part": 3})

	var buf bytes.Buffer
	if err := WriteAccountEvents(&buf, a.account, events); err != nil || bytes.Contains(buf.Bytes(), []byte("discard")) {
		t.Fatal("model capture", err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestAccountCaptureProcess$")
	cmd.Env = []string{"GO_MOEX_REPLAY_CHILD=1"}
	cmd.Stdin = &buf
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("replay child: %v, %s", err, output)
	}
	var points []replayPoint
	if err := json.NewDecoder(bytes.NewReader(output)).Decode(&points); err != nil || len(points) != len(events) {
		t.Fatal("missing replay steps", len(points), err)
	}
	want := make(map[plaza.Stream]plaza.Cursor)
	for _, s := range []plaza.Stream{plaza.Book, plaza.Trades, plaza.Positions, plaza.Participant} {
		want[s] = plaza.Cursor{Revisions: map[string]int64{}}
	}
	for i, p := range points {
		if c, ok := changes[i]; ok {
			want[events[i].Stream] = c
		}
		if !reflect.DeepEqual(p.Snapshot.Cursors, want) {
			t.Fatalf("cursor mismatch at %d (%s): got %v, want %v", i, events[i].Kind, p.Snapshot.Cursors, want)
		}
	}
	first := points[initial]
	if first.Position.Current != 5 || first.Position.TradeOpening != 5 || first.Position.CalendarOpening != -2 || first.Funds.ParticipantMoney != money {
		t.Fatal("initial values", first)
	}
	wantSides := [...]int8{int8(twime.SideBuy), int8(twime.SideBuy), int8(twime.SideSell)}
	for i, index := range fills {
		p := points[index]
		if !reflect.DeepEqual(p.Snapshot.Deals, a.deals[:i+1]) || !reflect.DeepEqual(p.Snapshot.OrderLog, a.rows[:i+1]) ||
			p.Position.Current != []int64{8, 10, 6}[i] || p.Position.TradeOpening != 5 || p.Position.CalendarOpening != -2 || p.Funds != first.Funds {
			t.Fatal("fill", i, p)
		}
		if got := p.Snapshot.OrderLog[i].Side; got != wantSides[i] {
			t.Fatalf("fill %d: replayed order side %d, want %d", i+1, got, wantSides[i])
		}
	}
	if !reflect.DeepEqual(points[rolledBack], points[fills[2]]) || len(points[cleared].Snapshot.Positions) != 0 ||
		points[atFloor].Position.Current != 6 || len(points[posDeleted].Snapshot.Positions) != 0 ||
		points[deleted].Funds != (plaza.FundsSnapshot{}) {
		t.Fatal("rollback, clear or deletion changed the wrong state")
	}
	last := points[len(points)-1]
	if !reflect.DeepEqual(last.Snapshot.Positions, []plaza.Row{a.position}) || last.Position.Life != 31 || last.Position.Session != AccountSession+1 ||
		last.Position.CalendarOpening != 6 || last.Position.TradeOpening != 5 || last.Funds.Life != 41 || last.Funds.Revision != 1 || last.Funds.ParticipantMoney != next {
		t.Fatal("new day", last)
	}
	t.Logf("%d events, four cursors per event, %d model fills, byte-identical v2 rewrite", len(events), len(fills))
}
