package main

import (
	"bufio"
	"bytes"
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tonymontanov/go-moex/internal/fix"
)

func TestSession(t *testing.T) {
	for _, reject := range []bool{false, true} {
		client, server := net.Pipe()
		ch := make(chan result, 1)
		cred := credentials{Sender: "FAKE", Password: "fixture"}
		go func() { defer client.Close(); r := result{}; r.Reason = equity.session(client, cred, &r, nil); ch <- r }()
		server.SetDeadline(time.Now().Add(2 * time.Second))
		reader := bufio.NewReader(server)
		recv := func(typ string, seq int64) *fix.Message {
			m, e := readFrame(reader)
			if e != nil || m.MsgType() != typ {
				t.Fatalf("expected %s; error %v", typ, e)
			}
			ts, _ := m.GetStr(52)
			if !reviewTime(ts) {
				t.Fatal("неверный формат SendingTime исходящего кадра ASTS")
			}
			n, _ := m.GetInt(34)
			if n != seq {
				t.Fatal("bad sequence")
			}
			return m
		}
		reply := func(m *fix.Message, seq int64) {
			if _, e := server.Write(fix.Encode(equity.peer, cred.Sender, seq, "20261121-22:00:00.000", m)); e != nil {
				t.Fatal(e)
			}
		}
		logon := recv("A", 1)
		pw, _ := logon.GetStr(554)
		if pw != cred.Password {
			t.Fatal("missing fixture password")
		}
		if reject {
			reply(fix.NewMessage("5").SetInt(1409, 8).SetStr(58, "private response"), 1)
		} else {
			reply(fix.NewMessage("A").SetInt(1409, 0).SetInt(98, 0).SetInt(108, 10), 1)
			test := recv("1", 2)
			id, _ := test.GetStr(112)
			if id == "" {
				t.Fatal("missing id")
			}
			reply(fix.NewMessage("0").SetStr(112, id), 2)
			recv("5", 3)
			reply(fix.NewMessage("5").SetInt(1409, 4), 3)
		}
		r := <-ch
		server.Close()
		if reject {
			if r.Reason != "peer_logout" || r.Logon || r.Sent != 1 || r.Status == nil || *r.Status != 8 {
				t.Fatal(r)
			}
		} else if r.Reason != "ok" || !r.Logon || !r.Heartbeat || !r.Logout || r.Sent != 3 {
			t.Fatal(r)
		}
	}
}

func TestStoredSessionAcrossConnections(t *testing.T) {
	if i := slices.Index(os.Args, "--fixture-session"); i >= 0 {
		args := os.Args[i+1:]
		if len(args) != 3 {
			t.Fatal("неверные параметры тестового процесса")
		}
		start, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		res := equity.probe(args[0], credentials{Sender: "FAKE", Password: "fixture"}, false, 0, 0, nil, func(string) (net.Conn, error) { return net.DialTimeout("tcp4", args[1], 2*time.Second) })
		if start != 7 && (res.Reason != "ok" || res.Sent != start+2 || res.Received != start+2) {
			t.Fatal(res)
		}
		if start == 7 && res.Reason != "peer_closed" {
			t.Fatal(res)
		}
		return
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	c := credentials{Sender: "FAKE", Password: "fixture"}
	noDial := func(string) (net.Conn, error) {
		t.Fatal("получено неожиданное подключение")
		return nil, nil
	}
	if r := equity.probe(dir, c, true, 1, 1, nil, noDial); r.Reason != "initialized" {
		t.Fatal(r)
	}
	if r := equity.probe(dir, c, true, 1, 1, nil, noDial); r.Reason == "initialized" {
		t.Fatal("повторная инициализация")
	}
	if r := equity.probe(dir, credentials{Sender: "OTHER"}, false, 0, 0, nil, noDial); r.TCP {
		t.Fatal(r)
	}
	lock, err := openCursor(dir)
	if err != nil {
		t.Fatal(err)
	}
	if r := equity.probe(dir, c, false, 0, 0, nil, noDial); r.Reason != "state_directory_busy" {
		t.Fatal(r)
	}
	lock.Close()

	for _, start := range []int64{1, 4, 7} {
		listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStoredSessionAcrossConnections$", "--", "--fixture-session", dir, listener.Addr().String(), strconv.FormatInt(start, 10))
		var log bytes.Buffer
		child.Stdout, child.Stderr = &log, &log
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		listener.SetDeadline(time.Now().Add(4 * time.Second))
		server, err := listener.Accept()
		listener.Close()
		if err != nil {
			cancel()
			child.Wait()
			t.Fatalf("fixture accept: %v %s", err, log.String())
		}
		// Клиент после Dial сохраняет pending и синхронизирует файл и каталог.
		// Ограничиваем обмен общим сроком дочернего процесса.
		accepted := time.Now()
		deadline, _ := ctx.Deadline()
		t.Cleanup(func() {
			server.Close()
			cancel()
			if child.ProcessState == nil {
				_ = child.Wait()
			}
		})
		if err := server.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		reader := bufio.NewReader(server)
		for i, typ := range []string{"A", "1", "5"} {
			m, err := readFrame(reader)
			if err != nil {
				server.Close()
				cancel()
				waitErr := child.Wait()
				t.Fatalf("сеанс %d, кадр %s, прошло %v, чтение %v, процесс %v %s", start, typ, time.Since(accepted), err, waitErr, log.String())
			}
			seq, ok := m.GetInt(34)
			if !ok || seq != start+int64(i) || m.MsgType() != typ {
				t.Fatalf("ожидался %s с номером %d", typ, start+int64(i))
			}
			if start == 7 {
				break
			}
			reply := fix.NewMessage(typ)
			if typ == "A" {
				reply.SetInt(98, 0).SetInt(108, 10)
				if start == 1 {
					reply.SetInt(1409, 0)
				}
			}
			if typ == "1" {
				id, _ := m.GetStr(112)
				reply = fix.NewMessage("0").SetStr(112, id)
			}
			if _, err := server.Write(fix.Encode(equity.peer, c.Sender, seq, "20261121-22:00:00.000", reply)); err != nil {
				t.Fatal(err)
			}
		}
		server.Close()
		if err := child.Wait(); err != nil {
			t.Fatalf("сеанс %d: %v %s", start, err, log.String())
		}
		cancel()
	}
	if r := equity.probe(dir, c, false, 0, 0, nil, noDial); r.Reason != "sequence_reconciliation_required" {
		t.Fatal(r)
	}
	path := filepath.Join(dir, "cursor.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	changed := bytes.Replace(data, []byte(`"pending":true`), []byte(`"pending":false`), 1)
	if bytes.Equal(data, changed) {
		t.Fatal("не найдена отметка начатого сеанса")
	}
	if err := os.WriteFile(path, changed, 0600); err != nil {
		t.Fatal(err)
	}
	if r := equity.probe(dir, c, false, 0, 0, nil, noDial); r.Reason != "state_missing_or_invalid" {
		t.Fatal(r)
	}
}

func TestLogonParametersAndStoredDate(t *testing.T) {
	for _, reply := range []*fix.Message{fix.NewMessage("A"), fix.NewMessage("A").SetInt(98, 0).SetInt(108, 5), fix.NewMessage("A").SetInt(98, 0).SetInt(108, 10).SetStr(1409, "invalid")} {
		client, server := net.Pipe()
		done := make(chan string, 1)
		c := credentials{Sender: "TEST", Password: "abc"}
		go func() { defer client.Close(); done <- equity.session(client, c, &result{}, nil) }()
		server.SetDeadline(time.Now().Add(2 * time.Second))
		_, err := readFrame(bufio.NewReader(server))
		if err != nil {
			t.Fatal(err)
		}
		_, err = server.Write(fix.Encode(equity.peer, c.Sender, 1, "20261121-22:00:00.000", reply))
		if err != nil {
			t.Fatal(err)
		}
		r := <-done
		server.Close()
		if r != "unexpected_logon_parameters" && r != "invalid_session_status" {
			t.Fatal(r)
		}
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	d, err := openCursor(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.save(cursorState{Date: "2000-01-01", Scope: equity.scope, Sender: "TEST", NextIn: 4, NextOut: 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.read(equity.scope, "TEST"); err == nil || err.Error() != "session_date_requires_reconciliation" {
		t.Fatal(err)
	}
}

func TestCredentialPasswordLength(t *testing.T) {
	var c credentials
	if !parseCredentials([]byte(`{"sender_comp_id":"TEST","password":"12345678"}`), &c) || parseCredentials([]byte(`{"sender_comp_id":"TEST","password":"123456789"}`), &c) {
		t.Fatal("неверная проверка длины пароля MFIX")
	}
}

func TestConflictingLogoutStatus(t *testing.T) {
	msg := fix.NewMessage("5").SetInt(1409, 4).SetInt(1409, 8)
	raw := fix.Encode(equity.peer, "TEST", 3, "20261121-22:00:00.000", msg)
	if _, err := readFrame(bufio.NewReader(bytes.NewReader(raw))); err != badFrame {
		t.Fatal("два статуса в подтверждении выхода", err)
	}
}

func TestAdminFrameRequiresSendingTimeAndReplayOrigin(t *testing.T) {
	stamp := "20261210-11:00:00.000"
	for _, raw := range [][]byte{
		fix.Encode("FROM", "TO", 1, "bad", fix.NewMessage("0")),
		fix.Encode("FROM", "TO", 1, stamp, fix.NewMessage("0").SetStr(43, "Y")),
		fix.Encode("FROM", "TO", 1, stamp, fix.NewMessage("0").SetStr(43, "Y").SetStr(122, "20261210-11:01:00.000")),
	} {
		if _, err := parseAdminFrame(raw); err == nil {
			t.Fatal("принят неверный заголовок")
		}
	}
}

func TestAdminFrameTimeFormat(t *testing.T) {
	const base = "20261210-01:00:00"
	frame := func(sent, original string) []byte {
		m := fix.NewMessage("0")
		if original != "" {
			m.SetStr(43, "Y").SetStr(122, original)
		}
		return fix.Encode("FROM", "TO", 1, sent, m)
	}
	for _, suffix := range []string{"", ".000", ".123456", ".123456789"} {
		stamp := base + suffix
		if _, err := parseAdminFrame(frame(stamp, stamp)); err != nil {
			t.Errorf("отклонено корректное время %q: %v", stamp, err)
		}
	}
	for _, stamp := range []string{
		"20261210-1:00:00.0000", "20261210-1:00:00.1234567", "20261210-1:00:00.1234567890",
		base + ",123", base + ".1", base + ".1234", base + ".1234567890", "20260229-01:00:00",
	} {
		if _, err := parseAdminFrame(frame(stamp, "")); err != badFrame {
			t.Errorf("принят SendingTime %q", stamp)
		}
		if _, err := parseAdminFrame(frame("20261210-12:00:00", stamp)); err != badFrame {
			t.Errorf("принят OrigSendingTime %q", stamp)
		}
	}
}

func TestInvalidSendingTimePreservesCursor(t *testing.T) {
	// Дата курсора не должна меняться при переходе через полночь во время теста.
	synctest.Test(t, checkInvalidSendingTime)
}

func checkInvalidSendingTime(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	c := credentials{Sender: "TEST", Password: "fixture"}
	if r := equity.probe(dir, c, true, 7, 3, nil, nil); r.Reason != "initialized" {
		t.Fatal(r)
	}
	client, server := net.Pipe()
	defer server.Close()
	server.SetDeadline(time.Now().Add(2 * time.Second))
	done := make(chan result, 1)
	go func() {
		done <- equity.probe(dir, c, false, 0, 0, nil, func(string) (net.Conn, error) { return client, nil })
	}()
	if _, err := readFrame(bufio.NewReader(server)); err != nil {
		t.Fatal(err)
	}
	if _, err := server.Write(fix.Encode(equity.peer, c.Sender, 7, "20261210-1:00:00.0000", fix.NewMessage("5"))); err != nil {
		t.Fatal(err)
	}
	if r := <-done; r.Reason != "invalid_frame" || r.Received != 6 {
		t.Fatal(r)
	}
	store, err := openCursor(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cursor, err := store.read(equity.scope, c.Sender)
	if err == nil || err.Error() != "sequence_reconciliation_required" || !cursor.Pending || cursor.NextIn != 7 || cursor.NextOut != 3 {
		t.Fatal(cursor, err)
	}
}
