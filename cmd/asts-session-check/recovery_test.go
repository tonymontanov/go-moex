package main

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/internal/fix"
)

func TestSessionResend(t *testing.T) {
	for _, profile := range []marketProfile{equity, currency} {
		t.Run(profile.name, func(t *testing.T) { testSessionResend(t, profile) })
	}
}

func testSessionResend(t *testing.T, profile marketProfile) {
	for _, tc := range []struct {
		name, outcome                string
		gapEnd                       int64
		archive, transport           bool
		reports, skipped, duplicates int
	}{
		{"complete", "ok", 7, true, true, 2, 0, 2},
		{"report_skipped", "application_data_skipped", 8, true, true, 1, 1, 0},
		{"no_originals", "original_archive_required", 9, false, true, 0, 0, 0},
		{"disconnected", "incomplete_sequence", 7, true, false, 0, 0, 0},
		{"stale_archive", "original_outside_gap_time", 9, true, false, 0, 0, 0},
		{"skipped_reject", "session_interrupted_in_gap", 8, true, true, 1, 0, 0},
		{"replayed_reject", "session_interrupted_in_gap", 7, true, true, 1, 0, 1},
		{"past_held_frame", "invalid_gap_fill_or_reset", 10, true, false, 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Chmod(dir, 0700); err != nil {
				t.Fatal(err)
			}
			c := credentials{Sender: "TEST", Password: "fixture"}
			noDial := func(string) (net.Conn, error) {
				t.Fatal("неожиданное соединение")
				return nil, nil
			}
			if res := profile.probe(dir, c, true, 5, 1, nil, noDial); res.Reason != "initialized" {
				t.Fatal(res)
			}
			listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			deadline := time.Now().Add(5 * time.Second)
			listener.SetDeadline(deadline)
			origTime := time.Now().UTC().Add(-time.Minute).Format(astsTimeLayout)
			if tc.name == "stale_archive" {
				origTime = time.Now().UTC().AddDate(0, 0, -1).Format(astsTimeLayout)
			}
			frame := func(seq int64, stamp string, m *fix.Message) []byte {
				return fix.Encode(profile.peer, c.Sender, seq, stamp, m)
			}
			report := func(id string, replay bool) *fix.Message {
				kind := "8"
				if id == "A" && tc.outcome == "session_interrupted_in_gap" {
					kind = "3"
				}
				m := fix.NewMessage(kind)
				if replay {
					m.SetStr(43, "Y").SetStr(122, origTime)
				}
				if kind == "3" {
					return m.SetInt(45, 1)
				}
				return m.SetStr(17, id).SetStr(150, "F").SetStr(39, "1").SetInt(453, 2).SetStr(448, "FIRST").SetStr(448, "SECOND")
			}
			var originals io.Reader
			if tc.archive {
				originals = bytes.NewReader(bytes.Join([][]byte{
					frame(6, origTime, fix.NewMessage("0")), frame(7, origTime, report("A", false)), frame(8, origTime, report("B", false)),
				}, nil))
			}
			done := make(chan result, 1)
			go func() {
				done <- profile.probe(dir, c, false, 0, 0, originals, func(string) (net.Conn, error) {
					return net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
				})
			}()
			conn, err := listener.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			conn.SetDeadline(deadline)
			reader := bufio.NewReader(conn)
			recv := func(kind string, seq int64) *fix.Message {
				t.Helper()
				m, err := readFrame(reader)
				if err != nil {
					t.Fatal(err)
				}
				from, _ := m.GetStr(49)
				to, _ := m.GetStr(56)
				if from != c.Sender || to != profile.peer {
					t.Fatalf("кадр %s адресован %s → %s", kind, from, to)
				}
				if n, _ := m.GetInt(34); n != seq || m.MsgType() != kind {
					t.Fatalf("ожидался %s №%d, получен %s №%d", kind, seq, m.MsgType(), n)
				}
				return m
			}
			send := func(seq int64, m *fix.Message) {
				t.Helper()
				stamp := time.Now().UTC()
				if seq == 5 {
					stamp = stamp.Add(-2 * time.Minute)
				}
				if _, err := conn.Write(frame(seq, stamp.Format(astsTimeLayout), m)); err != nil {
					t.Fatal(err)
				}
			}
			recv("A", 1)
			send(5, fix.NewMessage("A").SetInt(98, 0).SetInt(108, 10))
			id, _ := recv("1", 2).GetStr(112)
			send(9, fix.NewMessage("0").SetStr(112, id))
			rr := recv("2", 3)
			begin, _ := rr.GetInt(7)
			end, _ := rr.GetInt(16)
			if begin != 6 || end != 8 {
				t.Fatalf("диапазон %d–%d", begin, end)
			}
			if tc.name != "stale_archive" {
				send(6, fix.NewMessage("4").SetStr(43, "Y").SetStr(123, "Y").SetInt(36, tc.gapEnd))
			}
			if tc.name == "disconnected" {
				conn.Close()
			} else {
				if tc.gapEnd == 7 {
					send(7, report("A", true))
					send(7, report("A", true))
				}
				if tc.gapEnd <= 8 {
					send(8, report("B", true))
				}
			}
			if tc.outcome == "ok" {
				recv("5", 4)
				send(8, report("B", true))
				send(10, fix.NewMessage("5"))
			}
			res := <-done
			r := res.Recovery
			if res.Reason != tc.outcome || r == nil || r.Begin != 6 || r.End != 8 || r.Transport != tc.transport || r.Application != (tc.outcome == "ok" || tc.outcome == "session_interrupted_in_gap") || r.Reports != tc.reports || r.SkippedReports != tc.skipped || r.Duplicates != tc.duplicates {
				t.Fatalf("сеанс %+v, сверка %+v", res, r)
			}
			if tc.outcome != "ok" {
				if res.Received != 5 || res.Heartbeat || res.Logout || res.Sent != 3 {
					t.Fatal(res)
				}
				if retry := profile.probe(dir, c, false, 0, 0, nil, noDial); retry.Reason != "sequence_reconciliation_required" {
					t.Fatal(retry)
				}
				return
			}
			if !res.Heartbeat || !res.Logout || res.Received != 10 || res.Sent != 4 {
				t.Fatal(res)
			}
			store, err := openCursor(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			cursor, err := store.read(profile.scope, c.Sender)
			if err != nil || cursor.NextIn != 11 || cursor.NextOut != 5 {
				t.Fatal(cursor, err)
			}
		})
	}
}
