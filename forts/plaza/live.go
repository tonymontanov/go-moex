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
static CG_RESULT read_decimal(const char *kind, const void *src, char *out) {size_t size = 64; return cg_getstr(kind, src, out, &size);}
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
	"slices"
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
	optional     bool
	active       bool
	stopping     bool
	stampAccount bool
	probe        streamProbe
	withClearing bool
	withFunds    bool
	name         Stream
	account      string
	login        string
	emit         func(Event) error
	err          error
	native       *C.cg_listener_t
	tables       []string
	layout       map[string]map[string]field
}

var nativeEnv sync.Mutex
var schemas = map[Stream]string{riskMonitor: "rmt.ini", riskInfo: "info.ini", FeeRate: "feerate.ini", Book: "userorderbook.ini", Trades: "trades.ini", Positions: "pos.ini", Participant: "part.ini", Profile: "refdata.ini", Clearing: "clr.ini"}
var fields = map[string]string{
	"fut_settlement_account": "code:c7 type:i1 settlement_account:c12",
	"position_sa":            "client_code:c12 isin_id:i4",
	"fut_sess_contents":      "sess_id:i4 isin_id:i4 short_isin:c25 isin:c25 base_contract_code:c25 min_step:d16.5 step_price:d16.5 step_price_clr:d16.5 step_price_curr:d16.5 xlot_volume:d16.8 last_trade_date:t trade_mode_id:i4 state:i4",
	"fut_vcb":                "base_contract_code:c25 curr:c3 rate_id:i4",
	"futures_rate":           "isin_id:i4 sess_id:i4 exchange_fee:d26.2 clearing_fee:d26.2",
	"fut_pos":                "client_code:c7 account_type:i1 isin_id:i4 sess_id:i4 xpos_beg:i8 xpos_end:i8 date_money_clearing:t",
	"money_clearing":         "client_code:c7 date_money_clearing:t go:d16.2 amount_end:d21.2 free:d22.2",
	"user":                   "client_code:c7 login:c20",
	"part":                   "client_code:c7",
	"sys_events":             "sess_id:i4",
	"orders":                 "client_code:c7 sess_id:i4 isin_id:i4 private_order_id:i8 private_amount_rest:i8 private_action:i1 ext_id:i4 dir:i1 price:d16.5",
	"orders_log":             "xstatus:i8 client_code:c7 sess_id:i4 isin_id:i4 private_order_id:i8 private_amount_rest:i8 private_action:i1 ext_id:i4 dir:i1 price:d16.5",
	"user_deal":              "code_buy:c7 code_sell:c7 sess_id:i4 isin_id:i4 id_deal:i8 private_order_id_buy:i8 private_order_id_sell:i8 xamount:i8 price:d16.5",
	"position":               "client_code:c7 isin_id:i4 xpos:i8",
	"info":                   "publication_state:i1 trades_rev:i8 trades_lifenum:i8",
}

func checked(op string, rc C.CG_RESULT) error {
	if rc == C.CG_ERR_OK {
		return nil
	}
	return nativeFailure(op, uint32(rc), fmt.Errorf("%s: CGate 0x%x", op, uint32(rc)))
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
	return readStreams(ctx, account, dir, ini, port, emit, accountStreams, "", true)
}

// ReadClearing ведёт FORTS_CLR_REPL и FORTS_PART_REPL через одно соединение.
func ReadClearing(ctx context.Context, account, dir, ini string, port int, emit func(Event) error) error {
	return readStreams(ctx, account, dir, ini, port, emit, []Stream{Clearing, Participant}, "", true)
}

// ReadManaged runs the account, PART, CLR, futures directory and rates on one
// CGate connection. Cancel ctx to close all listeners. Any return ends this
// generation, including a listener failure without a close notification.
// Start a new read from full snapshots to recover.
func ReadManaged(ctx context.Context, account, dir, ini string, port int, handlers ManagedHandlers) error {
	return readManaged(ctx, account, handlers, activeReader(ctx, account, dir, ini, port, managedStreams, "", true))
}

// Для преобразования десятичных полей требуется открытое окружение
// CGate даже при автономной проверке записей без подключения к роутеру.
func openNativeEnv(ini string) (func(), error) {
	if !nativeEnv.TryLock() {
		return nil, fmt.Errorf("CGate environment already in use")
	}
	runtime.LockOSThread()
	release := func() { runtime.UnlockOSThread(); nativeEnv.Unlock() }
	if err := checked("env_open", cstring("ini="+ini+";key=11111111", func(p *C.char) C.CG_RESULT { return C.cg_env_open(p) })); err != nil {
		release()
		return nil, err
	}
	return func() { C.cg_env_close(); release() }, nil
}

// AccountCheck запрашивает независимые снимки на том же соединении.
// Confirm выполняется синхронно между циклами cg_conn_process.
// Done должен быть буферизованным и принадлежать одному запросу.
type AccountCheck struct {
	Rate    *RateCheck
	Context context.Context
	Confirm func(Snapshot, string, FundsSnapshot, time.Time) error
	Done    chan error
}

func ReadAccountWithChecks(ctx context.Context, account, dir, ini string, port int, emit func(Event) error, checks <-chan AccountCheck) error {
	return readStreams(ctx, account, dir, ini, port, emit, accountStreams, "", true, checks)
}

func readStreams(ctx context.Context, account, dir, ini string, port int, emit func(Event) error, subscriptions []Stream, login string, withFunds bool, requests ...<-chan AccountCheck) error {
	return pollStreams(ctx, account, dir, ini, port, emit, subscriptions, login, withFunds, nil, requests...)
}

// Run poll only after processing all callbacks and checking native states.
func activeReader(ctx context.Context, account, dir, ini string, port int, subscriptions []Stream, login string, withFunds bool) func(func(Event) error, func() error) error {
	return func(emit func(Event) error, poll func() error) error {
		return pollStreams(ctx, account, dir, ini, port, emit, subscriptions, login, withFunds, poll)
	}
}

func pollStreams(ctx context.Context, account, dir, ini string, port int, emit func(Event) error, subscriptions []Stream, login string, withFunds bool, poll func() error, requests ...<-chan AccountCheck) error {
	public := len(subscriptions) == 1 && (subscriptions[0] == FeeRate || subscriptions[0] == directory)
	if (!public && len(account) != 7) || (public && account != "") || emit == nil || port < 1 || port > 65535 || dir == "" || ini == "" || strings.ContainsAny(dir+ini, ";|\x00") {
		return fmt.Errorf("invalid CGate reader configuration")
	}
	closeEnv, err := openNativeEnv(ini)
	if err != nil {
		return err
	}
	defer closeEnv()
	var conn *C.cg_conn_t
	app := "private_snapshot"
	if public && subscriptions[0] == directory {
		app = "futures_directory"
	} else if public {
		app = "futures_rate_snapshot"
	} else if len(subscriptions) == 1 {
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
	stampAccount := withFunds && slices.Contains(subscriptions, Positions)
	withClearing := slices.Contains(subscriptions, Clearing)
	managed := stampAccount && withClearing
	for _, name := range subscriptions {
		l := &listener{withFunds: withFunds && name == Participant, name: name, account: account, login: login, emit: emit}
		l.withClearing = withClearing && clearingStream(name) || name == Trades && slices.Contains(subscriptions, positionIndex)
		l.stampAccount = stampAccount
		h := cgo.NewHandle(l)
		defer h.Delete()
		stream := name
		if name == positionIndex {
			stream = Positions
		}
		if name == directory || name == settlementIndex || name == riskReference {
			stream = Profile
		}
		url := "p2repl://" + string(stream) + ";scheme=|FILE|" + filepath.Join(dir, schemas[stream]) + "|CustReplScheme"
		rc := cstring(url, func(p *C.char) C.CG_RESULT { return C.listen_stream(conn, p, C.uintptr_t(h), &l.native) })
		if err := checked("lsn_new "+string(name), rc); err != nil {
			return err
		}
		defer l.probe.finish(name)
		defer C.cg_lsn_destroy(l.native)
		listeners = append(listeners, l)
	}
	var checks <-chan AccountCheck
	if len(requests) > 0 {
		checks = requests[0]
	}
	var secondary *accountCheckReader
	var fee *feeReader
	defer func() {
		if fee != nil {
			fee.finish(false)
		}
	}()
	defer func() {
		if secondary != nil {
			secondary.close()
		}
	}()
	var opened bool
	for ctx.Err() == nil {
		var state C.uint32_t
		if err := checked("conn_getstate", C.cg_conn_getstate(conn, &state)); err != nil {
			return err
		}
		for _, l := range listeners {
			l.probe.connection(uint32(state), state == C.CG_STATE_ACTIVE)
		}
		if state == C.CG_STATE_ERROR || state == C.CG_STATE_CLOSED {
			return failed("connection_lost", "", uint32(state), fmt.Errorf("CGate connection lost (state %d)", state))
		}
		if state == C.CG_STATE_OPENING {
			if opened {
				return failed("reopening", "", uint32(state), fmt.Errorf("CGate disconnected; reopen all snapshots"))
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
				l.probe.opened()
				defer func() {
					// A local close after cancellation is not a remote loss.
					l.stopping = managed
					C.cg_lsn_close(l.native)
				}()
			}
			opened = true
		}
		if secondary == nil && checks != nil {
			select {
			case request, ok := <-checks:
				if !ok {
					checks = nil
					break
				}
				if request.Context == nil || request.Confirm == nil || cap(request.Done) != 1 || len(request.Done) != 0 {
					return fmt.Errorf("invalid account check")
				}
				if request.Context.Err() != nil {
					request.Done <- request.Context.Err()
					break
				}
				if q := request.Rate; q != nil && q.Publish != nil && fee == nil {
					fee = &feeReader{scope: *q, start: time.Now().UTC(), data: newRateReplica()}
					if q.Session <= 0 || q.Instrument <= 0 || fee.openFee(conn, dir) != nil {
						fee.finish(false)
						fee = nil
					}
				}
				secondary = &accountCheckReader{request: request, start: time.Now().UTC(), replica: NewParticipantReplica(account)}
				secondary.progress, _ = request.Context.Value(progressKey{}).(*CheckProgress)
				secondary.progress.mark(checkOpening, secondary.replica)
				if err := secondary.open(conn, account, dir); err != nil {
					secondary.close()
					secondary = nil
					request.Done <- err
				}
			default:
			}
		}
		rc := C.process_events(conn)
		active := true
		for _, l := range listeners {
			if l.err != nil {
				return failed("decode", l.name, 0, l.err)
			}
			if err := checked("lsn_getstate "+string(l.name), C.cg_lsn_getstate(l.native, &state)); err != nil {
				return err
			}
			active = active && state == C.CG_STATE_ACTIVE
			l.probe.processed(uint32(state), state == C.CG_STATE_ACTIVE, rc == C.CG_ERR_TIMEOUT)
			if state == C.CG_STATE_ERROR || state == C.CG_STATE_CLOSED || managed && l.active && state != C.CG_STATE_ACTIVE {
				return failed("listener_lost", l.name, uint32(state), fmt.Errorf("%s: listener lost (state %d)", l.name, state))
			}
			l.active = state == C.CG_STATE_ACTIVE
		}
		if rc != C.CG_ERR_TIMEOUT {
			if err := checked("conn_process", rc); err != nil {
				return err
			}
		}
		if poll != nil && active {
			if err := checked("conn_getstate", C.cg_conn_getstate(conn, &state)); err != nil {
				return err
			}
			if state != C.CG_STATE_ACTIVE {
				if managed {
					return failed("connection_lost", "", uint32(state), fmt.Errorf("CGate connection lost (state %d)", state))
				}
				return fmt.Errorf("risk connection not active (state %d)", state)
			}
			if err := poll(); err != nil {
				return err
			}
		}
		if fee != nil {
			if done, ok := fee.pollFee(); done {
				fee.finish(ok)
				fee = nil
			}
		}
		if secondary != nil {
			if done, err := secondary.poll(); done {
				request := secondary.request
				if err == nil {
					secondary.progress.mark(checkClosing, secondary.replica)
				}
				secondary.close()
				secondary = nil
				request.Done <- err
			}
		}

	}
	return ctx.Err()
}

//export plazaEvent
func plazaEvent(h C.uintptr_t, native *C.cg_listener_t, m *C.struct_cg_msg_t) C.CG_RESULT {
	l := cgo.Handle(h).Value().(*listener)
	if l.stopping {
		return C.CG_ERR_OK
	}
	if l.err == nil {
		l.err = l.receive(native, m)
	}
	if l.err != nil && !l.optional {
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
		if !observedTable(l.name, name, l.withClearing) {
			continue
		}
		desc := make(map[string]field)
		for f := m.fields; f != nil; f = f.next {
			desc[C.GoString(f.name)] = field{int(f.offset), int(f.size), C.GoString(f._type)}
		}
		required := fields[name]
		if l.name == riskMonitor || l.name == riskInfo || l.name == riskReference {
			required = riskLayout(l.name)[name]
		}
		if l.name == positionIndex && name == "info" {
			required = "trades_rev:i8 trades_lifenum:i8 server_time:t"
		}
		if l.withClearing && name == "sys_events" {
			required += " event_type:i4 event_id:i8 message:c64 server_time:t"
		}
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
	requiredTables := fields
	if l.name == riskMonitor || l.name == riskInfo || l.name == riskReference {
		requiredTables = riskLayout(l.name)
	}
	for name := range requiredTables {
		if observedTable(l.name, name, l.withClearing) && l.layout[name] == nil {
			return fmt.Errorf("%s: missing table %s", l.name, name)
		}
	}
	return nil
}

func (l *listener) receive(native *C.cg_listener_t, m *C.struct_cg_msg_t) error {
	e := Event{Stream: l.name}
	if l.stampAccount {
		e.ReceivedNS = time.Now().UnixNano()
	}
	l.probe.receive(uint32(m._type))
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
		if !observedTable(l.name, e.Table, l.withClearing) {
			return nil
		}
		e.Kind = "clear"
		e.Value = int64(C.clear_rev(m.data))
	case C.CG_MSG_STREAM_DATA:
		msg := (*C.struct_cg_msg_streamdata_t)(unsafe.Pointer(m))
		e.Table = C.GoString(msg.msg_name)
		l.probe.table(e.Table)
		if !observedTable(l.name, e.Table, l.withClearing) {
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
		return failed("message", l.name, uint32(m._type), fmt.Errorf("%s: message error 0x%x", l.name, uint32(m._type)))
	default:
		return nil
	}
	if err := l.emit(e); err != nil {
		return failed("apply", l.name, 0, err)
	}
	l.probe.delivered(e.Kind)
	return nil
}

func exchangeTime(tm []byte) (string, error) {
	if len(tm) < int(C.sizeof_struct_cg_time_t) {
		return "", fmt.Errorf("short CGate timestamp")
	}
	t := (*C.struct_cg_time_t)(unsafe.Pointer(&tm[0]))
	stamp := fmt.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d.%03d", int(t.year), int(t.month), int(t.day), int(t.hour), int(t.minute), int(t.second), int(t.msec))
	if _, err := time.Parse("2006-01-02T15:04:05.000", stamp); err != nil {
		return "", fmt.Errorf("invalid CGate timestamp")
	}
	return stamp, nil
}

func readMoney(kind string, data []byte) (string, error) {
	return readDecimal(kind, data, 2)
}
func readDecimal(kind string, data []byte, scale int32) (string, error) {
	var text [64]C.char
	rc := cstring(kind, func(p *C.char) C.CG_RESULT { return C.read_decimal(p, unsafe.Pointer(&data[0]), &text[0]) })
	if err := checked("CGate decimal", rc); err != nil {
		return "", err
	}
	num, err := decimal.NewFromString(strings.TrimSpace(C.GoString(&text[0])))
	if err != nil || num.Exponent() < -scale {
		return "", fmt.Errorf("invalid CGate money decimal")
	}
	return num.StringFixed(scale), nil
}

// Поле cN завершается первым нулём. CGate может использовать буфер
// повторно без обнуления остатка после терминатора.
func fieldText(data []byte) string {
	if i := bytes.IndexByte(data, 0); i >= 0 {
		data = data[:i]
	}
	return string(bytes.TrimRight(data, " "))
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
	match := func(k string) bool { return fieldText(value(k)) == l.account }
	r := Row{ID: i64("replID"), Rev: i64("replRev"), Removed: i64("replAct") != 0}
	if r.Removed {
		return r, nil
	}
	if l.name == riskMonitor || l.name == riskInfo || l.name == riskReference && name != "user" {
		return l.decodeRisk(name, r, value)
	}
	if name == "fut_vcb" || name == "fut_sess_contents" {
		text := func(k string) string { return fieldText(value(k)) }
		r.directory = &directoryRow{}
		if name == "fut_vcb" {
			r.directory.base = FuturesBase{Code: text("base_contract_code"), Currency: text("curr"), Rate: i32("rate_id")}
			return r, nil
		}
		v := &r.directory.terms
		v.Session, v.Instrument, v.Mode, v.State = i32("sess_id"), i32("isin_id"), i32("trade_mode_id"), i32("state")
		v.Short, v.Symbol, v.Base = text("short_isin"), text("isin"), text("base_contract_code")
		for _, f := range []struct {
			name  string
			scale int32
			dest  *string
		}{
			{"min_step", 5, &v.Tick}, {"step_price", 5, &v.TickValue}, {"step_price_clr", 5, &v.TickClearing}, {"step_price_curr", 5, &v.TickCurrent}, {"xlot_volume", 8, &v.Size},
		} {
			var err error
			*f.dest, err = readDecimal(layout[f.name].kind, value(f.name), f.scale)
			if err != nil {
				return Row{}, fmt.Errorf("directory %s: %w", f.name, err)
			}
		}
		stamp := value("last_trade_date")
		if len(bytes.Trim(stamp, "\x00")) != 0 {
			var err error
			v.LastTrade, err = exchangeTime(stamp)
			if err != nil {
				return Row{}, err
			}
		}
		return r, nil
	}
	if name == "futures_rate" {
		r.Instrument = i32("isin_id")
		r.Session = i32("sess_id")
		var err error
		r.rateExchange, err = readMoney(layout["exchange_fee"].kind, value("exchange_fee"))
		if err != nil {
			return Row{}, fmt.Errorf("futures_rate.exchange_fee: %w", err)
		}
		r.rateClearing, err = readMoney(layout["clearing_fee"].kind, value("clearing_fee"))
		if err != nil {
			return Row{}, fmt.Errorf("futures_rate.clearing_fee: %w", err)
		}
		return r, nil
	}
	if name == "fut_settlement_account" {
		r.selectedClient = match("code") && value("type")[0] == 2
		r.settlement = fieldText(value("settlement_account"))
		return r, nil
	}
	if name == "position_sa" {
		r.settlement = fieldText(value("client_code"))
		return r, nil
	}
	if name == "user" {
		r.Removed = !match("client_code") || fieldText(value("login")) != l.login
		return r, nil
	}
	if name == "fut_pos" {
		if !match("client_code") || value("account_type")[0] != 2 {
			r.Removed = true
			return r, nil
		}
		r.Session, r.Instrument = i32("sess_id"), i32("isin_id")
		r.tradeOpening, r.Quantity = i64("xpos_beg"), i64("xpos_end")
		var err error
		r.exchangeMoment, err = exchangeTime(value("date_money_clearing"))
		return r, err
	}
	if name == "money_clearing" {
		if !match("client_code") {
			r.Removed = true
			return r, nil
		}
		for _, key := range []string{"go", "amount_end", "free"} {
			if _, err := readMoney(layout[key].kind, value(key)); err != nil {
				return Row{}, fmt.Errorf("money_clearing.%s: %w", key, err)
			}
		}
		var err error
		r.exchangeMoment, err = exchangeTime(value("date_money_clearing"))
		return r, err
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
			var err error
			*dst.value, err = readMoney(layout[dst.name].kind, value(dst.name))
			if err != nil {
				return Row{}, fmt.Errorf("part.%s: %w", dst.name, err)
			}
		}
		flag := value("limits_set")[0]
		if flag > 1 {
			return Row{}, fmt.Errorf("unknown part.limits_set")
		}
		f.LimitsSet = flag == 1
		var err error
		f.Moment, err = exchangeTime(value("moment"))
		if err != nil {
			return Row{}, fmt.Errorf("part.moment: %w", err)
		}
		r.funds = &f
		return r, nil
	}
	if name == "sys_events" {
		r.Session = i32("sess_id")
		if l.withClearing {
			r.eventType = i32("event_type")
			r.eventID = i64("event_id")
			r.eventName = fieldText(value("message"))
			var err error
			r.exchangeMoment, err = exchangeTime(value("server_time"))
			if err != nil {
				return Row{}, fmt.Errorf("sys_events.server_time: %w", err)
			}
		}
		return r, nil
	}
	if name == "info" {
		if l.name == positionIndex {
			var err error
			r.exchangeMoment, err = exchangeTime(value("server_time"))
			if err != nil {
				return Row{}, err
			}
		} else {
			r.Publication = int8(value("publication_state")[0])
		}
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
		trade, day := layout["xopen_qty"], layout["xday_open_qty"]
		if trade.kind == "i8" && trade.size == 8 && day.kind == "i8" && day.size == 8 {
			r.tradeOpening, r.calendarOpening = i64("xopen_qty"), i64("xday_open_qty")
			r.openingKnown = true
		}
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

// ReadFuturesRate читает первый полный снимок ставок для анонимных сделок.
// Для ограничения времени ожидания вызывающий задаёт срок через ctx.
func ReadFuturesRate(ctx context.Context, dir, ini string, port int, session, instrument int32) (FuturesRate, error) {
	return futuresRateSnapshot(ctx, session, instrument, func(emit func(Event) error) error {
		return readStreams(ctx, "", dir, ini, port, emit, []Stream{FeeRate}, "", false)
	})
}

// Дополнительные слушатели получают свой начальный снимок и переходят
// ONLINE. Первичные подписки обрабатываются всё это время и не закрываются.
type accountCheckReader struct {
	progress  *CheckProgress
	request   AccountCheck
	replica   *Replica
	start     time.Time
	listeners []*listener
	handles   []cgo.Handle
}

func (a *accountCheckReader) open(conn *C.cg_conn_t, account, dir string) error {
	for _, name := range accountStreams {
		l := &listener{name: name, account: account, withFunds: name == Participant, emit: a.replica.Apply}
		if err := a.add(conn, dir, l); err != nil {
			return err
		}
	}
	return nil
}
func (a *accountCheckReader) add(conn *C.cg_conn_t, dir string, l *listener) error {
	name := l.name
	h := cgo.NewHandle(l)
	a.handles = append(a.handles, h)
	url := "p2repl://" + string(name) + ";scheme=|FILE|" + filepath.Join(dir, schemas[name]) + "|CustReplScheme"
	if err := checked("check_new "+string(name), cstring(url, func(p *C.char) C.CG_RESULT { return C.listen_stream(conn, p, C.uintptr_t(h), &l.native) })); err != nil {
		return err
	}
	a.listeners = append(a.listeners, l)
	if err := checked("check_open "+string(name), cstring("mode=snapshot+online", func(p *C.char) C.CG_RESULT { return C.cg_lsn_open(l.native, p) })); err != nil {
		return err
	}
	return nil
}
func (a *accountCheckReader) close() {
	for _, l := range a.listeners {
		C.cg_lsn_close(l.native)
		C.cg_lsn_destroy(l.native)
	}
	for _, h := range a.handles {
		h.Delete()
	}
}
func (a *accountCheckReader) poll() (bool, error) {
	if e := a.request.Context.Err(); e != nil {
		return true, e
	}
	a.progress.mark(checkPolling, a.replica)
	for _, l := range a.listeners {
		if l.err != nil {
			return true, l.err
		}
		var state C.uint32_t
		if err := checked("check_state", C.cg_lsn_getstate(l.native, &state)); err != nil {
			return true, err
		}
		if state == C.CG_STATE_ERROR || state == C.CG_STATE_CLOSED {
			return true, fmt.Errorf("check listener lost %s", l.name)
		}
	}
	funds, ok := a.replica.ParticipantFunds()
	if !ok {
		a.progress.mark(checkFunds, a.replica)
		return false, nil
	}
	s, why := a.replica.Snapshot()
	if why != "" && why != EmptyVisibility {
		a.progress.mark(checkSnapshot, a.replica)
		return false, nil
	}
	return a.confirm(s, why, funds)
}

func (a *accountCheckReader) confirm(s Snapshot, why string, funds FundsSnapshot) (bool, error) {
	if err := a.request.Context.Err(); err != nil {
		return true, err
	}
	a.progress.mark(checkComparing, a.replica)
	err := a.request.Confirm(s, why, funds, a.start)
	// Пока первая реплика ждёт commit или rollback, сохраняем вторую подписку и исходный срок.
	if err == ErrPrimaryTransaction {
		a.progress.mark(checkPrimary, a.replica)
		return false, nil
	}
	return true, err
}

// ReadFuturesDirectory читает до первой границы ONLINE только таблицы
// фьючерсов. Профиль входа и данные участников в результат не включаются.
func ReadFuturesDirectory(ctx context.Context, dir, ini string, port int) (FuturesDirectory, error) {
	return directorySnapshot(ctx, func(emit func(Event) error) error {
		return readStreams(ctx, "", dir, ini, port, emit, []Stream{directory}, "", false)
	})
}

// Вспомогательный поток не задерживает Confirm. Ошибку декодирования
// обрабатываем здесь, без ошибки callback для общего соединения.
type feeReader struct {
	accountCheckReader
	scope RateCheck
	start time.Time
	data  *rateReplica
}

func (f *feeReader) openFee(conn *C.cg_conn_t, dir string) error {
	return f.add(conn, dir, &listener{name: FeeRate, optional: true, emit: f.data.apply})
}
func (f *feeReader) pollFee() (bool, bool) {
	l := f.listeners[0]
	var state C.uint32_t
	if l.err != nil || time.Since(f.start) >= 4*time.Second || C.cg_lsn_getstate(l.native, &state) != C.CG_ERR_OK || state == C.CG_STATE_ERROR || state == C.CG_STATE_CLOSED {
		return true, false
	}
	s := f.data.states[FeeRate]
	return s.online && !s.tx, true
}
func (f *feeReader) finish(ok bool) {
	f.close()
	var rate FuturesRate
	if ok {
		rate, _ = f.data.result(f.scope.Session, f.scope.Instrument)
	}
	f.scope.Publish(rate, f.start)
}

// ReadPositionIndex читает только привязки и наличие явных строк.
// Идентификаторы расчётных кодов и количества контрактов не выдаются.
func ReadPositionIndex(ctx context.Context, account, login, dir, ini string, port int) (PositionIndex, error) {
	if login == "" {
		return PositionIndex{}, fmt.Errorf("missing selected profile")
	}
	return positionSurvey(ctx, func(emit func(Event) error) error {
		return readStreams(ctx, account, dir, ini, port, emit, []Stream{settlementIndex, positionIndex, Trades}, login, false)
	})
}
