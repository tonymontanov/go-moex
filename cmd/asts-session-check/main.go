// Административная проверка фондового и валютного MFIX на тестовых маршрутах: Logon, TestRequest, Heartbeat и Logout.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/tonymontanov/go-moex/internal/fix"
)

const (
	astsSecondsLayout = "20060102-15:04:05"
	astsTimeLayout    = astsSecondsLayout + ".000000000"
)

type marketProfile struct {
	name, peer, endpoint, scope string
}

// Транзакционные шлюзы ASTS Developers / Internet. Фондовый scope уже записан
// существующими версиями клиента и сохраняется при обновлении.
var equity = marketProfile{name: "equity", peer: "MFIXTradeID", endpoint: "91.208.232.200:9120", scope: "asts-eq-t1/MFIXTradeID"}
var currency = marketProfile{name: "currency", peer: "MFIXTradeIDCurr", endpoint: "91.208.232.200:9212", scope: "asts-fx-developers/MFIXTradeIDCurr"}

type credentials struct {
	Sender   string `json:"sender_comp_id"`
	Password string `json:"password"`
}
type result struct {
	Market    string        `json:"market"`
	Recovery  *reviewResult `json:"resend,omitempty"`
	TCP       bool          `json:"tcp_connected"`
	Received  int64         `json:"last_received_seq"`
	Sent      int64         `json:"last_sent_seq"`
	Logon     bool          `json:"logon_confirmed"`
	Heartbeat bool          `json:"heartbeat_confirmed"`
	Logout    bool          `json:"logout_confirmed"`
	Reason    string        `json:"outcome"`
	Status    *int64        `json:"session_status,omitempty"`
}

func valid(s string) bool {
	if len(s) == 0 || len(s) > 512 {
		return false
	}
	for _, r := range s {
		if r < 32 || r > 126 {
			return false
		}
	}
	return true
}
func load(credPath string) (credentials, bool) {
	var c credentials
	f, e := os.OpenFile(credPath, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if e != nil {
		return c, false
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > 4096 || st.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return c, false
	}
	b, e := io.ReadAll(io.LimitReader(f, 4097))
	if e != nil || len(b) > 4096 {
		return c, false
	}
	ok := parseCredentials(b, &c)
	return c, ok
}
func parseCredentials(b []byte, c *credentials) bool {
	return json.Unmarshal(b, c) == nil && valid(c.Sender) && valid(c.Password) && len(c.Password) <= 8
}

var badFrame = errors.New("invalid_frame")

func readWire(r *bufio.Reader) ([]byte, error) {
	first, e := r.ReadSlice(1)
	if e != nil {
		if e == io.EOF && len(first) != 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, e
	}
	header := string(first)
	if header != "8=FIX.4.4\x01" {
		return nil, badFrame
	}
	length, e := r.ReadSlice(1)
	if e == io.EOF {
		return nil, io.ErrUnexpectedEOF
	}
	if e != nil {
		return nil, e
	}
	if len(length) < 4 || len(length) > 10 || string(length[:2]) != "9=" {
		return nil, badFrame
	}
	n, e := strconv.Atoi(string(length[2 : len(length)-1]))
	if e != nil || strconv.Itoa(n) != string(length[2:len(length)-1]) || n < 5 || n > 65536 {
		return nil, badFrame
	}
	prefix := header + string(length)
	raw := make([]byte, len(prefix)+n+7)
	copy(raw, prefix)
	if _, e = io.ReadFull(r, raw[len(prefix):]); e != nil {
		if e == io.EOF {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, e
	}
	if raw[len(raw)-8] != 1 || string(raw[len(raw)-7:len(raw)-4]) != "10=" || raw[len(raw)-1] != 1 {
		return nil, badFrame
	}
	return raw, nil
}

func readFrame(r *bufio.Reader) (*fix.Message, error) {
	raw, e := readWire(r)
	if e != nil {
		return nil, e
	}
	return parseAdminFrame(raw)
}

func parseAdminFrame(raw []byte) (*fix.Message, error) {
	// Административные сообщения пробы не содержат повторяющихся групп.
	// Не выбираем одно значение из нескольких противоречивых статусов или номеров.
	seen := make(map[int]bool)
	for field := range strings.SplitSeq(string(raw[:len(raw)-1]), "\x01") {
		name, _, ok := strings.Cut(field, "=")
		tag, err := strconv.Atoi(name)
		if !ok || err != nil || tag <= 0 || strconv.Itoa(tag) != name || seen[tag] {
			return nil, badFrame
		}
		seen[tag] = true
	}
	m, e := fix.Decode(raw)
	if e != nil || fix.VerifyChecksum(raw, m) != nil {
		return nil, badFrame
	}
	stamp, _ := m.GetStr(52)
	poss, hasPoss := m.GetStr(43)
	orig, hasOrig := m.GetStr(122)
	sent, ok := adminTime(stamp)
	if !ok || (hasPoss && poss != "N" && poss != "Y") || hasOrig != (poss == "Y") {
		return nil, badFrame
	}
	if hasOrig {
		initial, ok := adminTime(orig)
		if !ok || initial.After(sent) {
			return nil, badFrame
		}
	}
	return m, nil
}

func adminTime(value string) (time.Time, bool) {
	switch len(value) - len(astsSecondsLayout) {
	case 0, 4, 7, 10:
		return parseMFIXTime(value)
	}
	return time.Time{}, false
}

// time.Parse допускает однозначный час, запятую и усечение дроби.
// Проверяем точное представление с исходной точностью, включая конечные нули.
func parseMFIXTime(value string) (time.Time, bool) {
	n := len(value)
	if n < len(astsSecondsLayout) || n == len(astsSecondsLayout)+1 || n > len(astsTimeLayout) {
		return time.Time{}, false
	}
	layout := astsTimeLayout[:n]
	t, err := time.Parse(layout, value)
	return t, err == nil && t.Format(layout) == value
}

func reason(e error) string {
	var ne net.Error
	switch {
	case errors.As(e, &ne) && ne.Timeout():
		return "timeout"
	case errors.Is(e, io.EOF), errors.Is(e, io.ErrUnexpectedEOF):
		return "peer_closed"
	case errors.Is(e, syscall.ECONNRESET):
		return "connection_reset"
	case errors.Is(e, badFrame), errors.Is(e, bufio.ErrBufferFull):
		return "invalid_frame"
	default:
		return "transport_error"
	}
}
func (p marketProfile) session(conn net.Conn, c credentials, res *result, originals io.Reader) string {
	conn.SetDeadline(time.Now().Add(35 * time.Second))
	reader := bufio.NewReader(conn)
	var sentTime string
	send := func(m *fix.Message) error {
		if res.Sent >= math.MaxInt32 {
			return errors.New("sequence exhausted")
		}
		seq := res.Sent + 1
		sentTime = time.Now().UTC().Format(astsTimeLayout)
		raw := fix.Encode(c.Sender, p.peer, seq, sentTime, m)
		n, e := conn.Write(raw)
		if e == nil && n != len(raw) {
			return io.ErrShortWrite
		}
		if e == nil {
			res.Sent = seq
		}
		return e
	}
	if e := send(fix.NewMessage("A").SetInt(98, 0).SetInt(108, 10).SetStr(554, c.Password)); e != nil {
		return reason(e)
	}
	var gap liveRange
	var prevTime string
	id := fmt.Sprintf("check-%d", time.Now().UnixNano())
	for {
		raw, e := readWire(reader)
		if e != nil {
			return reason(e)
		}
		if gap.accepted != nil {
			f, err := parseReviewFrame(raw)
			if err != nil {
				return reason(err)
			}
			if f.seq >= gap.begin && f.seq <= gap.end {
				mark, exists := gap.accepted[f.seq]
				if !exists || f.sent < gap.requested || !mark.matches(f) {
					res.Recovery.Application = false
					res.Recovery.Outcome = "conflicting_replay"
					return res.Recovery.Outcome
				}
				res.Recovery.Duplicates++
				continue
			}
			gap.accepted = nil
		}
		m, e := parseAdminFrame(raw)
		if e != nil {
			return reason(e)
		}
		from, _ := m.GetStr(49)
		to, _ := m.GetStr(56)
		if from != p.peer || to != c.Sender {
			return "unexpected_peer"
		}
		n, ok := m.GetInt(34)
		if !ok || !validSeq(n) || n <= res.Received {
			return "unexpected_sequence"
		}
		stamp, _ := m.GetStr(52)
		if n > res.Received+1 {
			begin, end := res.Received+1, n-1
			if !res.Logon || res.Recovery != nil || end-begin >= maxResendCount {
				return "unexpected_sequence"
			}
			if !reviewTime(prevTime) || !reviewTime(stamp) || stamp < prevTime {
				return "invalid_gap_time"
			}
			// Кадр m остаётся здесь до подтверждения пропущенной истории.
			if err := send(fix.NewMessage("2").SetInt(7, begin).SetInt(16, end)); err != nil {
				return reason(err)
			}
			request := reviewFrame{from: c.Sender, to: p.peer, sent: sentTime, begin: begin, end: end}
			gap = liveRange{before: prevTime, after: stamp, requested: sentTime, begin: begin, end: end}
			recovery := reviewReply(request, originals, reader, &gap)
			res.Recovery = &recovery
			if recovery.Outcome != "ok" {
				return recovery.Outcome
			}
		}
		prevTime = stamp
		res.Received = n
		if reset, ok := m.GetStr(141); ok && reset != "N" {
			return "unexpected_reset"
		}
		res.Status = nil
		if _, present := m.GetStr(1409); present {
			st, ok := m.GetInt(1409)
			if !ok || st < 0 || st > 110 {
				return "invalid_session_status"
			}
			res.Status = &st
		}
		msg := m.MsgType()
		note, _ := m.GetStr(58)
		if strings.Contains(strings.ToLower(note), "seqnum") {
			return "sequence_mismatch"
		}
		if msg == "5" {
			if !res.Heartbeat {
				if res.Logon {
					if e := send(fix.NewMessage("5")); e != nil {
						return reason(e)
					}
				}
				return "peer_logout"
			}
		}
		if msg == "3" {
			return "session_reject"
		}
		switch msg {
		case "A":
			enc, hasEnc := m.GetInt(98)
			heartbeat, hasHB := m.GetInt(108)
			if !hasEnc || enc != 0 || !hasHB || heartbeat != 10 {
				return "unexpected_logon_parameters"
			}
			if res.Logon || (res.Status != nil && *res.Status != 0) || note != "" {
				return "logon_with_status_or_text"
			}
			res.Logon = true
			if e := send(fix.NewMessage("1").SetStr(112, id)); e != nil {
				return reason(e)
			}
		case "0":
			if !res.Logon {
				return "unexpected_message"
			}
			echo, _ := m.GetStr(112)
			if !res.Heartbeat && echo == id {
				res.Heartbeat = true
				if e := send(fix.NewMessage("5")); e != nil {
					return reason(e)
				}
			}
		case "1":
			key, _ := m.GetStr(112)
			if !res.Logon || !valid(key) {
				return "unexpected_test_request"
			}
			if e := send(fix.NewMessage("0").SetStr(112, key)); e != nil {
				return reason(e)
			}
		case "5":
			if note != "" || (res.Status != nil && *res.Status != 0 && *res.Status != 4) {
				return "logout_with_status"
			}
			res.Logout = true
			return "ok"
		default:
			return "unexpected_message"
		}
	}
}
func (p marketProfile) probe(dir string, c credentials, init bool, nextIn, nextOut int64, originals io.Reader, dial func(string) (net.Conn, error)) result {
	res := result{Market: p.name}
	store, err := openCursor(dir)
	if err != nil {
		res.Reason = err.Error()
		return res
	}
	defer store.Close()
	if init {
		if err := store.initialize(p.scope, c.Sender, nextIn, nextOut); err != nil {
			res.Reason = err.Error()
			return res
		}
		res.Reason = "initialized"
		return res
	}
	cursor, err := store.read(p.scope, c.Sender)
	if err != nil {
		res.Reason = err.Error()
		return res
	}
	conn, err := dial(p.endpoint)
	if err != nil {
		res.Reason = reason(err)
		return res
	}
	defer conn.Close()
	res.TCP = true
	res.Sent, res.Received = cursor.NextOut-1, cursor.NextIn-1
	// После начала Logon разрыв требует сверки номеров с контрагентом.
	cursor.Pending = true
	if err := store.save(cursor); err != nil {
		res.Reason = err.Error()
		return res
	}
	res.Reason = p.session(conn, c, &res, originals)
	if res.Reason == "ok" {
		cursor.NextIn, cursor.NextOut = res.Received+1, res.Sent+1
		cursor.Pending = false
		if err := store.save(cursor); err != nil {
			res.Reason = err.Error()
		}
	}
	return res
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "review-position" {
		os.Exit(positionCommand(os.Args[2:], os.Stdout))
	}
	if len(os.Args) > 1 && os.Args[1] == "review-order-fills" {
		os.Exit(fillsCommand(os.Args[2:], os.Stdout))
	}
	if len(os.Args) > 1 && os.Args[1] == "review-resend" {
		os.Exit(reviewCommand(os.Args[2:], os.Stdout))
	}
	market := flag.String("market", equity.name, "рынок тестового MFIX Developers: equity или currency")
	creds := flag.String("credentials", "", "приватный файл учётных данных выбранного тестового MFIX")
	dir := flag.String("state-dir", "", "существующий приватный каталог сессии выбранного рынка")
	archivePath := flag.String("resend-originals", "", "независимая запись оригиналов одного ожидаемого пропущенного диапазона этой сессии")
	init := flag.Bool("init", false, "создать курсоры по согласованным с биржей номерам без подключения")
	nextIn := flag.Int64("next-in", 0, "первый ожидаемый входящий номер при инициализации")
	nextOut := flag.Int64("next-out", 0, "следующий исходящий номер при инициализации")
	flag.Parse()
	if flag.NArg() != 0 || (*init && *archivePath != "") || *creds == "" || *dir == "" || (!*init && (*nextIn != 0 || *nextOut != 0)) {
		flag.Usage()
		os.Exit(2)
	}
	profile := equity
	switch *market {
	case equity.name:
	case currency.name:
		profile = currency
	default:
		fmt.Fprintln(os.Stderr, "неизвестный рынок MFIX, допустимы equity и currency")
		os.Exit(2)
	}
	c, ok := load(*creds)
	res := result{Market: profile.name, Reason: "local_credential_format_or_permissions"}
	var originals io.Reader
	if ok && *archivePath != "" {
		f, err := os.OpenFile(*archivePath, os.O_RDONLY|syscall.O_NONBLOCK, 0)
		if err != nil {
			ok = false
			res.Reason = "original_archive_unavailable"
		} else {
			defer f.Close()
			if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
				ok = false
				res.Reason = "original_archive_unavailable"
			} else {
				originals = f
			}
		}
	}
	if ok {
		res = profile.probe(*dir, c, *init, *nextIn, *nextOut, originals, func(endpoint string) (net.Conn, error) { return net.DialTimeout("tcp4", endpoint, 8*time.Second) })
	}
	if err := json.NewEncoder(os.Stdout).Encode(res); err != nil || (res.Reason != "ok" && res.Reason != "initialized") {
		os.Exit(1)
	}
}
