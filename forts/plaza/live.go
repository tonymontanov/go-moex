//go:build linux && amd64 && cgate && cgo

package plaza

/*
#cgo LDFLAGS: -lcgate
#include <stdlib.h>
#include <signal.h>
#include <pthread.h>
#include <cgate.h>
extern CG_RESULT plazaEvent(uintptr_t, cg_listener_t*, struct cg_msg_t*);
static CG_RESULT dispatch(cg_conn_t *c, cg_listener_t *l, struct cg_msg_t *m, void *h) {
	return plazaEvent((uintptr_t)h, l, m);
}
static CG_RESULT listen_stream(cg_conn_t *c, const char *url, uintptr_t h, cg_listener_t **l) {
	return cg_lsn_new(c,url,dispatch,(void*)h,l);
}
// CGate 9.12 переводит соединение в ERROR при EINTR из poll(). На Linux
// Go использует SIGURG для вытеснения. Маска действует только в этом
// ограниченном по времени вызове, остальные потоки сохраняют свою маску.
static CG_RESULT process_events(cg_conn_t *c) {
    sigset_t blocked, previous;
    sigemptyset(&blocked);
    sigaddset(&blocked, SIGURG);
    if (pthread_sigmask(SIG_BLOCK, &blocked, &previous) != 0) return CG_ERR_INTERNAL;
    CG_RESULT rc = cg_conn_process(c, 20, NULL);
    if (pthread_sigmask(SIG_SETMASK, &previous, NULL) != 0) return CG_ERR_INTERNAL;
    return rc;
}
static CG_RESULT funds_decimal(const void *src, char *out) {size_t size = 64; return cg_getstr("d26.2", src, out, &size);}
static int64_t clear_rev(void *data) {return ((struct cg_data_cleardeleted_t*)data)->table_rev;}
*/
import "C"

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"runtime"
	"runtime/cgo"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/shopspring/decimal"
)

type field struct {
	offset, size int
	kind         string
}
type listener struct {
	withFunds bool
	name      Stream
	account   string
	login     string
	emit      func(Event) error
	err       error
	native    *C.cg_listener_t
	tables    []string
	layout    map[string]map[string]field
}

var nativeEnv sync.Mutex
var schemas = map[Stream]string{Book: "userorderbook.ini", Trades: "trades.ini", Positions: "pos.ini", Participant: "part.ini", Profile: "refdata.ini"}
var fields = map[string]string{
	"user":       "client_code:c7 login:c20",
	"part":       "client_code:c7",
	"sys_events": "sess_id:i4",
	"orders":     "client_code:c7 sess_id:i4 isin_id:i4 private_order_id:i8 private_amount_rest:i8 private_action:i1 ext_id:i4 dir:i1 price:d16.5",
	"orders_log": "xstatus:i8 client_code:c7 sess_id:i4 isin_id:i4 private_order_id:i8 private_amount_rest:i8 private_action:i1 ext_id:i4 dir:i1 price:d16.5",
	"user_deal":  "code_buy:c7 code_sell:c7 sess_id:i4 isin_id:i4 id_deal:i8 private_order_id_buy:i8 private_order_id_sell:i8 xamount:i8 price:d16.5",
	"position":   "client_code:c7 isin_id:i4 xpos:i8",
	"info":       "publication_state:i1 trades_rev:i8 trades_lifenum:i8",
}

func checked(op string, rc C.CG_RESULT) error {
	if rc == C.CG_ERR_OK {
		return nil
	}
	return fmt.Errorf("%s: CGate 0x%x", op, uint32(rc))
}

func cstring(s string, fn func(*C.char) C.CG_RESULT) C.CG_RESULT {
	p := C.CString(s)
	defer C.free(unsafe.Pointer(p))
	return fn(p)
}

// Read подключается к локальному роутеру и вызывает emit в порядке доставки.
// Для продолжения после потери подключения открывается новый полный снимок.
// dir содержит официальные схемы, ini — конфигурация клиента CGate. Ключ тестового
// приложения из примера MOEX применим только на полигоне.
func Read(ctx context.Context, account, dir, ini string, port int, emit func(Event) error) error {
	return readStreams(ctx, account, dir, ini, port, emit, streams, "", false)
}

// ReadParticipant читает только признак присутствия выбранного раздела в таблице part.
// Балансы, лимиты и другие клиентские коды не передаются вызывающему.
func ReadParticipant(ctx context.Context, account, dir, ini string, port int, emit func(Event) error) error {
	return readStreams(ctx, account, dir, ini, port, emit, []Stream{Participant}, "", false)
}

// ReadProfile связывает выбранный логин роутера с разделом по таблице user.
// Вызывающему возвращается только признак совпадения.
func ReadProfile(ctx context.Context, account, login, dir, ini string, port int, emit func(Event) error) error {
	if login == "" {
		return fmt.Errorf("missing selected profile")
	}
	return readStreams(ctx, account, dir, ini, port, emit, []Stream{Profile}, login, false)
}

// ReadParticipantFunds читает отдельный поток FORTS_PART_REPL. В событиях
// денежные поля доступны только для совпавшего раздела через ParticipantFunds.
func ReadParticipantFunds(ctx context.Context, account, dir, ini string, port int, emit func(Event) error) error {
	return readStreams(ctx, account, dir, ini, port, emit, []Stream{Participant}, "", true)
}

// ReadAccountWithFunds ведёт четыре подписки через одно соединение CGate.
// Получатель проверяет Snapshot и ParticipantFunds по отдельности. Номер
// сессии из TRADE_REPL не доказывает обновление денежной строки после клиринга.
func ReadAccountWithFunds(ctx context.Context, account, dir, ini string, port int, emit func(Event) error) error {
	return readStreams(ctx, account, dir, ini, port, emit, []Stream{Book, Trades, Positions, Participant}, "", true)
}

func readStreams(ctx context.Context, account, dir, ini string, port int, emit func(Event) error, subscriptions []Stream, login string, withFunds bool) error {
	if len(account) != 7 || emit == nil || port < 1 || port > 65535 || dir == "" || ini == "" || strings.ContainsAny(dir+ini, ";|\x00") {
		return fmt.Errorf("invalid CGate reader configuration")
	}
	if !nativeEnv.TryLock() {
		return fmt.Errorf("CGate environment already in use")
	}
	defer nativeEnv.Unlock()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := checked("env_open", cstring("ini="+ini+";key=11111111", func(p *C.char) C.CG_RESULT { return C.cg_env_open(p) })); err != nil {
		return err
	}
	defer C.cg_env_close()
	var conn *C.cg_conn_t
	app := "private_snapshot"
	if len(subscriptions) == 1 {
		app = "participant_visibility"
	}
	rc := cstring("p2tcp://127.0.0.1:"+strconv.Itoa(port)+";app_name="+app, func(p *C.char) C.CG_RESULT { return C.cg_conn_new(p, &conn) })
	if err := checked("conn_new", rc); err != nil {
		return err
	}
	defer C.cg_conn_destroy(conn)
	if err := checked("conn_open", C.cg_conn_open(conn, nil)); err != nil {
		return err
	}
	defer C.cg_conn_close(conn)
	listeners := make([]*listener, 0, len(subscriptions))
	for _, name := range subscriptions {
		l := &listener{withFunds: withFunds && name == Participant, name: name, account: account, login: login, emit: emit}
		h := cgo.NewHandle(l)
		defer h.Delete()
		url := "p2repl://" + string(name) + ";scheme=|FILE|" + filepath.Join(dir, schemas[name]) + "|CustReplScheme"
		rc := cstring(url, func(p *C.char) C.CG_RESULT { return C.listen_stream(conn, p, C.uintptr_t(h), &l.native) })
		if err := checked("lsn_new "+string(name), rc); err != nil {
			return err
		}
		defer C.cg_lsn_destroy(l.native)
		listeners = append(listeners, l)
	}
	var opened bool
	for ctx.Err() == nil {
		var state C.uint32_t
		if err := checked("conn_getstate", C.cg_conn_getstate(conn, &state)); err != nil {
			return err
		}
		if state == C.CG_STATE_ERROR || state == C.CG_STATE_CLOSED {
			return fmt.Errorf("CGate connection lost (state %d)", state)
		}
		if state == C.CG_STATE_OPENING {
			if opened {
				return fmt.Errorf("CGate disconnected; reopen all snapshots")
			}
			time.Sleep(time.Millisecond * 10)
			continue
		}
		if !opened {
			for _, l := range listeners {
				rc := cstring("mode=snapshot+online", func(p *C.char) C.CG_RESULT { return C.cg_lsn_open(l.native, p) })
				if err := checked("lsn_open "+string(l.name), rc); err != nil {
					return err
				}
				defer C.cg_lsn_close(l.native)
			}
			opened = true
		}
		rc := C.process_events(conn)
		for _, l := range listeners {
			if l.err != nil {
				return l.err
			}
			if err := checked("lsn_getstate", C.cg_lsn_getstate(l.native, &state)); err != nil {
				return err
			}
			if state == C.CG_STATE_ERROR || state == C.CG_STATE_CLOSED {
				return fmt.Errorf("%s: listener lost (state %d)", l.name, state)
			}
		}
		if rc != C.CG_ERR_TIMEOUT {
			if err := checked("conn_process", rc); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

//export plazaEvent
func plazaEvent(h C.uintptr_t, native *C.cg_listener_t, m *C.struct_cg_msg_t) C.CG_RESULT {
	l := cgo.Handle(h).Value().(*listener)
	if l.err == nil {
		l.err = l.receive(native, m)
	}
	if l.err != nil {
		return C.CG_ERR_INVALIDARGUMENT
	}
	return C.CG_ERR_OK
}

func (l *listener) scheme(native *C.cg_listener_t) error {
	var sd *C.struct_cg_scheme_desc_t
	if err := checked("lsn_getscheme", C.cg_lsn_getscheme(native, &sd)); err != nil {
		return err
	}
	l.tables = nil
	l.layout = make(map[string]map[string]field)
	for m := sd.messages; m != nil; m = m.next {
		name := C.GoString(m.name)
		l.tables = append(l.tables, name)
		if !validTable(l.name, name) {
			continue
		}
		desc := make(map[string]field)
		for f := m.fields; f != nil; f = f.next {
			desc[C.GoString(f.name)] = field{int(f.offset), int(f.size), C.GoString(f._type)}
		}
		required := fields[name]
		if l.withFunds && name == "part" {
			required += " money_free:d26.2 money_blocked:d26.2 vm_reserve:d26.2 limits_set:i1 moment:t"
		}
		for _, spec := range strings.Fields("replID:i8 replRev:i8 replAct:i8 " + required) {
			key, kind, _ := strings.Cut(spec, ":")
			if desc[key].kind != kind {
				return fmt.Errorf("%s.%s: expected %s", name, key, kind)
			}
		}
		l.layout[name] = desc
	}
	for name := range fields {
		if validTable(l.name, name) && l.layout[name] == nil {
			return fmt.Errorf("%s: missing table %s", l.name, name)
		}
	}
	return nil
}

func (l *listener) receive(native *C.cg_listener_t, m *C.struct_cg_msg_t) error {
	e := Event{Stream: l.name}
	switch m._type {
	case C.CG_MSG_OPEN:
		return l.scheme(native)
	case C.CG_MSG_CLOSE:
		e.Kind = "close"
	case C.CG_MSG_TN_BEGIN:
		e.Kind = "begin"
	case C.CG_MSG_TN_COMMIT:
		e.Kind = "commit"
	case C.CG_MSG_TN_ROLLBACK:
		e.Kind = "rollback"
	case C.CG_MSG_P2REPL_ONLINE:
		e.Kind = "online"
	case C.CG_MSG_P2REPL_LIFENUM:
		if m.data == nil || m.data_size < 4 {
			return fmt.Errorf("invalid LIFENUM")
		}
		e.Kind = "life"
		e.Value = int64((*C.struct_cg_data_lifenum_t)(m.data).life_number)
	case C.CG_MSG_P2REPL_CLEARDELETED:
		if m.data == nil || m.data_size < C.sizeof_struct_cg_data_cleardeleted_t {
			return fmt.Errorf("invalid CLEARDELETED")
		}
		idx := int((*C.struct_cg_data_cleardeleted_t)(m.data).table_idx)
		if idx >= len(l.tables) {
			return fmt.Errorf("invalid CLEARDELETED table %d", idx)
		}
		e.Table = l.tables[idx]
		if !validTable(l.name, e.Table) {
			return nil
		}
		e.Kind = "clear"
		e.Value = int64(C.clear_rev(m.data))
	case C.CG_MSG_STREAM_DATA:
		msg := (*C.struct_cg_msg_streamdata_t)(unsafe.Pointer(m))
		e.Table = C.GoString(msg.msg_name)
		if !validTable(l.name, e.Table) {
			return nil
		}
		if m.data == nil || m.data_size > 1<<20 {
			return fmt.Errorf("invalid data length")
		}
		data := unsafe.Slice((*byte)(m.data), int(m.data_size))
		row, err := l.decode(e.Table, data)
		if err != nil {
			return err
		}
		e.Kind = "row"
		e.Row = &row
	case C.CG_MSG_OBJFAILED, C.CG_MSG_PARSEERR:
		return fmt.Errorf("%s: message error 0x%x", l.name, uint32(m._type))
	default:
		return nil
	}
	return l.emit(e)
}

func (l *listener) decode(name string, data []byte) (Row, error) {
	layout := l.layout[name]
	if layout == nil {
		return Row{}, fmt.Errorf("missing layout for %s", name)
	}
	// Проверка до чтения также покрывает строки удаления c пустыми полями.
	for _, f := range layout {
		if f.offset < 0 || f.size <= 0 || f.offset > len(data)-f.size {
			return Row{}, fmt.Errorf("short %s data", name)
		}
	}
	value := func(k string) []byte { f := layout[k]; return data[f.offset : f.offset+f.size] }
	i64 := func(k string) int64 { return int64(binary.LittleEndian.Uint64(value(k))) }
	i32 := func(k string) int32 { return int32(binary.LittleEndian.Uint32(value(k))) }
	match := func(k string) bool { return string(bytes.TrimRight(value(k), "\x00 ")) == l.account }
	r := Row{ID: i64("replID"), Rev: i64("replRev"), Removed: i64("replAct") != 0}
	if r.Removed {
		return r, nil
	}
	if name == "user" {
		r.Removed = !match("client_code") || string(bytes.TrimRight(value("login"), "\x00 ")) != l.login
		return r, nil
	}
	if name == "part" {
		r.Removed = !match("client_code")
		if r.Removed || !l.withFunds {
			return r, nil
		}
		f := ParticipantMoney{}
		for _, dst := range []struct {
			name  string
			value *string
		}{{"money_free", &f.Free}, {"money_blocked", &f.Blocked}, {"vm_reserve", &f.VMReserve}} {
			var text [64]C.char
			if err := checked("part "+dst.name, C.funds_decimal(unsafe.Pointer(&value(dst.name)[0]), &text[0])); err != nil {
				return Row{}, err
			}
			num, err := decimal.NewFromString(strings.TrimSpace(C.GoString(&text[0])))
			if err != nil || num.Exponent() < -2 {
				return Row{}, fmt.Errorf("invalid decimal in part.%s", dst.name)
			}
			*dst.value = num.StringFixed(2)
		}
		flag := value("limits_set")[0]
		if flag > 1 {
			return Row{}, fmt.Errorf("unknown part.limits_set")
		}
		f.LimitsSet = flag == 1
		tm := value("moment")
		if len(tm) < int(C.sizeof_struct_cg_time_t) {
			return Row{}, fmt.Errorf("short part.moment")
		}
		t := (*C.struct_cg_time_t)(unsafe.Pointer(&tm[0]))
		f.Moment = fmt.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d.%03d", int(t.year), int(t.month), int(t.day), int(t.hour), int(t.minute), int(t.second), int(t.msec))
		if _, err := time.Parse("2006-01-02T15:04:05.000", f.Moment); err != nil {
			return Row{}, fmt.Errorf("invalid part.moment")
		}
		r.funds = &f
		return r, nil
	}
	if name == "sys_events" {
		r.Session = i32("sess_id")
		return r, nil
	}
	if name == "info" {
		r.Publication = int8(value("publication_state")[0])
		r.TradesRev = i64("trades_rev")
		r.TradesLife = i64("trades_lifenum")
		return r, nil
	}
	if name == "user_deal" {
		buy, sell := match("code_buy"), match("code_sell")
		if !buy && !sell {
			r.Removed = true
			return r, nil
		}
		if buy {
			r.BuyOrder = i64("private_order_id_buy")
		}
		if sell {
			r.SellOrder = i64("private_order_id_sell")
		}
		r.Deal = i64("id_deal")
		r.Quantity = i64("xamount")
	} else if !match("client_code") {
		r.Removed = true
		return r, nil
	}
	r.Instrument = i32("isin_id")
	if name == "position" {
		r.Quantity = i64("xpos")
		return r, nil
	}
	r.Session = i32("sess_id")
	var amount C.int64_t
	var scale C.int8_t
	if err := checked("bcd price", C.cg_bcd_get(unsafe.Pointer(&value("price")[0]), &amount, &scale)); err != nil {
		return Row{}, err
	}
	r.Price = decimal.New(int64(amount), -int32(scale)).String()
	if name != "user_deal" {
		r.Order = i64("private_order_id")
		r.ExtID = i32("ext_id")
		if name == "orders_log" {
			r.XStatus = uint64(i64("xstatus"))
		}
		r.Action = int8(value("private_action")[0])
		r.Side = int8(value("dir")[0])
		r.Remaining = i64("private_amount_rest")
	}
	return r, nil
}
