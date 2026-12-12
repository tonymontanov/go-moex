package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/tonymontanov/go-moex/internal/fix"
)

const sentTime = "20261210-11:00:00.123456789"
const replayTime = "20261210-11:00:10.123456789"

func TestReviewResend(t *testing.T) {
	for _, exchange := range []string{"MFIXTradeID", "MFIXTradeIDCurr"} {
		t.Run(exchange, func(t *testing.T) {
			request := fix.Encode("TEST", exchange, 44, replayTime, fix.NewMessage("2").SetInt(7, 6).SetInt(16, 8))
			frame := func(seq int64, when string, m *fix.Message) []byte { return fix.Encode(exchange, "TEST", seq, when, m) }
			report := func(id string, duplicate bool) *fix.Message {
				m := fix.NewMessage("8")
				if duplicate {
					m.SetStr(43, "Y").SetStr(122, sentTime)
				}
				return m.SetStr(17, id).SetStr(150, "F").SetStr(39, "1").SetInt(32, 1).SetInt(31, 100).SetInt(453, 2).SetStr(448, "PARTY-A").SetStr(448, "PARTY-B")
			}
			archive := bytes.Join([][]byte{frame(6, sentTime, fix.NewMessage("0")), frame(7, sentTime, report("A", false)), frame(8, sentTime, report("B", false))}, nil)
			gap := func(next int64, mode string) []byte {
				return frame(6, replayTime, fix.NewMessage("4").SetStr(43, "Y").SetStr(122, sentTime).SetStr(123, mode).SetInt(36, next))
			}
			a := frame(7, replayTime, report("A", true))
			b := frame(8, replayTime, report("B", true))
			ok := bytes.Join([][]byte{gap(7, "Y"), a, a, b}, nil)
			check := func(request, archive, reply []byte) reviewResult {
				return reviewRange(bytes.NewReader(request), bytes.NewReader(archive), bytes.NewReader(reply), exchange)
			}
			got := check(request, archive, ok)
			if !got.Transport || !got.Application || got.Reports != 2 || got.Duplicates != 1 || got.GapFilled != 1 {
				t.Fatal(got)
			}
			got = check(request, archive, bytes.Join([][]byte{gap(7, "Y"), gap(7, "Y"), a, b}, nil))
			if !got.Application || got.GapFilled != 1 || got.Duplicates != 1 {
				t.Fatal(got)
			}
			got = check(request, archive, bytes.Join([][]byte{gap(8, "Y"), b}, nil))
			if !got.Transport || got.Application || got.SkippedApp != 1 || got.SkippedReports != 1 {
				t.Fatal(got)
			}
			for name, reply := range map[string][]byte{
				"conflicting gap fill":   bytes.Join([][]byte{gap(7, "Y"), gap(8, "Y"), b}, nil),
				"invalid gap time":       bytes.Join([][]byte{frame(6, replayTime, fix.NewMessage("4").SetStr(43, "Y").SetStr(122, "invalid").SetStr(123, "Y").SetInt(36, 7)), a, b}, nil),
				"reply precedes request": bytes.Join([][]byte{gap(7, "Y"), frame(7, sentTime, report("A", true)), b}, nil),
				"reset":                  gap(9, "N"),
				"reordered":              b,
				"hole":                   gap(7, "Y"),
				"truncated":              append(bytes.Clone(ok), '8'),
				"partial_header":         append(bytes.Clone(ok), []byte("8=FIX.4.4\x01")...),
				"checksum":               append(bytes.Clone(ok[:len(ok)-2]), 'X', 1),
				"conflicting duplicate":  bytes.Join([][]byte{gap(7, "Y"), a, frame(7, replayTime, report("OTHER", true)), b}, nil),
				"changed original time":  bytes.Join([][]byte{gap(7, "Y"), frame(7, replayTime, fix.NewMessage("8").SetStr(43, "Y").SetStr(122, replayTime)), b}, nil),
				"duplicate exec id tag":  bytes.Join([][]byte{gap(7, "Y"), frame(7, replayTime, report("A", true).SetStr(17, "OTHER")), b}, nil),
				"not marked duplicate":   bytes.Join([][]byte{gap(7, "Y"), frame(7, replayTime, report("A", false)), b}, nil),
			} {
				if r := check(request, archive, reply); r.Application || r.Transport {
					t.Errorf("%s: %+v", name, r)
				}
			}
			for name, originals := range map[string][]byte{"missing": archive[:len(archive)-1], "extra": append(bytes.Clone(archive), a...)} {
				if r := check(request, originals, ok); r.Outcome == "ok" {
					t.Fatal(name, r)
				}
			}
			if got := check(fix.Encode("TEST", exchange, 44, replayTime, fix.NewMessage("2").SetInt(7, 6).SetInt(16, 0)), archive, ok); got.Outcome != "invalid_bounded_request" {
				t.Fatal(got)
			}
			for _, req := range []*fix.Message{
				fix.NewMessage("2").SetInt(7, 6).SetInt(16, 8).SetStr(43, "Y"),
				fix.NewMessage("2").SetInt(7, 6).SetInt(16, 8).SetStr(122, "invalid"),
				fix.NewMessage("2").SetInt(7, 6).SetInt(16, 2006),
			} {
				if r := check(fix.Encode("TEST", exchange, 44, replayTime, req), archive, ok); r.Outcome != "invalid_bounded_request" {
					t.Fatal(r)
				}
			}
			dir := t.TempDir()
			for name, data := range map[string][]byte{"request": request, "originals": archive, "reply": ok} {
				if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			var output bytes.Buffer
			if code := reviewCommand([]string{"-request", filepath.Join(dir, "request"), "-originals", filepath.Join(dir, "originals"), "-reply", filepath.Join(dir, "reply"), "-peer", exchange}, &output); code != 0 || !bytes.Contains(output.Bytes(), []byte(`"recovered_execution_reports":2`)) || bytes.Contains(output.Bytes(), []byte("PARTY")) {
				t.Fatal(code, output.String())
			}
		})
	}
}
