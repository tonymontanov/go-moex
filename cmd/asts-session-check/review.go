package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/tonymontanov/go-moex/internal/fix"
)

// Исходящий запрос, независимый архив оригиналов и входящий ответ одной FIX-сессии.
// В stdout выводится только статистика сравнения, а тела остаются у оператора.
type reviewResult struct {
	Begin          int64  `json:"begin"`
	End            int64  `json:"end"`
	Replayed       int    `json:"replayed"`
	Duplicates     int    `json:"duplicates"`
	GapFilled      int    `json:"gap_filled_sequences"`
	SkippedApp     int    `json:"skipped_application"`
	Reports        int    `json:"recovered_execution_reports"`
	SkippedReports int    `json:"skipped_execution_reports"`
	Transport      bool   `json:"transport_complete"`
	Application    bool   `json:"application_complete"`
	Outcome        string `json:"outcome"`
}

type reviewFrame struct {
	kind, from, to, orig, poss, gap string
	sent                            string
	seq, begin, end, next           int64
	digest                          [sha256.Size]byte
}

func readReviewFrame(r *bufio.Reader) (reviewFrame, error) {
	raw, err := readWire(r)
	if err != nil {
		return reviewFrame{}, err
	}
	return parseReviewFrame(raw)
}

func parseReviewFrame(raw []byte) (reviewFrame, error) {
	var f reviewFrame
	// В теле приказа допустимы повторяющиеся группы. Сохраняем порядок всех
	// полей и исключаем из сравнения лишь изменяемые при повторе поля заголовка.
	hash := sha256.New()
	seen := map[int]bool{}
	for i, field := range strings.Split(string(raw[:len(raw)-1]), "\x01") {
		key, value, ok := strings.Cut(field, "=")
		tag, err := strconv.Atoi(key)
		if !ok || err != nil || tag < 1 || key != strconv.Itoa(tag) || value == "" || (i == 2 && tag != 35) {
			return f, badFrame
		}
		switch tag {
		case 8, 9, 10, 35, 34, 49, 56, 52, 43, 122, 123, 141, 7, 16, 36, 17, 150, 39:
			if seen[tag] {
				return f, badFrame
			}
			seen[tag] = true
		}
		switch tag {
		case 141:
			if value != "N" {
				return f, badFrame
			}
		case 35:
			f.kind = value
		case 49:
			f.from = value
		case 56:
			f.to = value
		case 52:
			f.sent = value
		case 122:
			f.orig = value
		case 43:
			f.poss = value
		case 123:
			f.gap = value
		case 34, 7, 16, 36:
			v, e := strconv.ParseInt(value, 10, 32)
			if e != nil || v < 0 || strconv.FormatInt(v, 10) != value {
				return f, badFrame
			}
			switch tag {
			case 34:
				f.seq = v
			case 7:
				f.begin = v
			case 16:
				f.end = v
			case 36:
				f.next = v
			}
		}
		switch tag {
		case 8, 9, 10, 52, 43, 122:
		default:
			io.WriteString(hash, field)
			hash.Write([]byte{1})
		}
	}
	m, err := fix.Decode(raw)
	if err != nil || fix.VerifyChecksum(raw, m) != nil || f.seq < 1 || !valid(f.from) || !valid(f.to) || f.from == f.to || f.kind == "" || !reviewTime(f.sent) {
		return f, badFrame
	}
	if f.poss != "" && f.poss != "N" && f.poss != "Y" {
		return f, badFrame
	}
	if f.orig != "" && (!reviewTime(f.orig) || f.sent < f.orig || f.poss != "Y") {
		return f, badFrame
	}
	if f.kind == "8" && !(seen[17] && seen[150] && seen[39]) {
		return f, badFrame
	}
	copy(f.digest[:], hash.Sum(nil))
	return f, nil
}

func reviewTime(value string) bool {
	t, err := time.Parse(astsTimeLayout, value)
	return err == nil && value == t.Format(astsTimeLayout)
}

func skipOnReplay(kind string) bool {
	switch kind {
	case "0", "1", "2", "4", "5", "A":
		return true
	}
	return false
}

const maxResendCount = 2000

func reviewRange(request, archive, reply io.Reader, expectedPeer string) (out reviewResult) {
	reqReader := bufio.NewReader(request)
	req, err := readReviewFrame(reqReader)
	if err != nil || req.kind != "2" || req.poss == "Y" || req.to != expectedPeer || req.begin < 1 || req.end < req.begin || req.end-req.begin >= maxResendCount {
		out.Outcome = "invalid_bounded_request"
		return
	}
	if _, err := reqReader.Peek(1); err != io.EOF {
		out.Outcome = "extra_request_data"
		return
	}
	return reviewReply(req, archive, bufio.NewReader(reply), nil)
}

// Для сверки достаточно отпечатка и времени оригинала. Подстроки FIX-полей
// нужно копировать, иначе маленькая метка удерживает в памяти весь кадр.
type replayMark struct {
	digest [sha256.Size]byte
	orig   string
}

func (m replayMark) matches(f reviewFrame) bool {
	return f.poss == "Y" && f.orig == m.orig && f.digest == m.digest
}

type liveRange struct {
	before, after, requested string
	begin, end               int64
	accepted                 map[int64]replayMark
}

// Файл дочитываем до EOF, а сокет — ровно до конца запрошенного диапазона.
// Следующий обычный кадр остаётся в том же буферизованном reader.
func reviewReply(req reviewFrame, archive io.Reader, reader *bufio.Reader, live *liveRange) (out reviewResult) {
	out.Begin, out.End = req.begin, req.end
	count := req.end - req.begin + 1
	type originalMark struct {
		kind, sent string
		digest     [sha256.Size]byte
	}
	var originals []originalMark
	if archive != nil {
		originals = make([]originalMark, count)
		source := bufio.NewReader(archive)
		for i := range originals {
			original, err := readReviewFrame(source)
			if err != nil || original.from != req.to || original.to != req.from || original.seq != req.begin+int64(i) || original.sent > req.sent || (original.kind == "4" && original.gap != "Y") || original.orig != "" || (original.poss != "" && original.poss != "N") {
				out.Outcome = "invalid_original_archive"
				return
			}
			if live != nil && (original.sent < live.before || original.sent > live.after) {
				out.Outcome = "original_outside_gap_time"
				return
			}
			originals[i] = originalMark{strings.Clone(original.kind), strings.Clone(original.sent), original.digest}
		}
		if _, err := source.Peek(1); err != io.EOF {
			out.Outcome = "extra_original_data"
			return
		}
	}
	accepted := make(map[int64]replayMark)
	var interrupted bool
	next := req.begin
	for live == nil || next <= req.end {
		f, err := readReviewFrame(reader)
		if err == io.EOF {
			break
		}
		if live != nil && err != nil {
			out.Outcome = reason(err)
			return
		}
		if err != nil || f.sent < req.sent || f.from != req.to || f.to != req.from || f.seq < req.begin || f.seq > req.end || f.seq > next {
			out.Outcome = "invalid_replay_stream"
			return
		}
		if f.seq < next {
			mark, found := accepted[f.seq]
			if !found || !mark.matches(f) {
				switch {
				case f.kind == "4":
					out.Outcome = "conflicting_gap_fill"
				case !found:
					out.Outcome = "late_replay_after_gap_fill"
				default:
					out.Outcome = "original_replay_mismatch"
				}
				return
			}
			out.Duplicates++
			continue
		}
		if f.kind == "4" {
			if f.gap != "Y" || f.poss != "Y" || f.next <= f.seq || f.next > req.end+1 {
				out.Outcome = "invalid_gap_fill_or_reset"
				return
			}
			accepted[f.seq] = replayMark{f.digest, strings.Clone(f.orig)}
			if originals != nil {
				for _, original := range originals[f.seq-req.begin : f.next-req.begin] {
					if original.kind == "3" || original.kind == "5" || original.kind == "A" || original.kind == "4" {
						interrupted = true
					}
					if !skipOnReplay(original.kind) && original.kind != "3" {
						out.SkippedApp++
					}
					if original.kind == "8" {
						out.SkippedReports++
					}
				}
			}
			out.GapFilled += int(f.next - f.seq)
			next = f.next
			continue
		}
		i := f.seq - req.begin
		if skipOnReplay(f.kind) || f.poss != "Y" || f.orig == "" || (originals != nil && (f.orig != originals[i].sent || f.digest != originals[i].digest)) {
			out.Outcome = "original_replay_mismatch"
			return
		}
		if f.kind == "3" {
			interrupted = true
		}
		accepted[f.seq] = replayMark{f.digest, strings.Clone(f.orig)}
		out.Replayed++
		if originals != nil && f.kind == "8" {
			out.Reports++
		}
		next++
	}
	out.Transport = next == req.end+1
	switch {
	case !out.Transport:
		out.Outcome = "incomplete_sequence"
	case originals == nil:
		out.Outcome = "original_archive_required"
	case out.SkippedApp != 0:
		out.Outcome = "application_data_skipped"
	default:
		out.Application = true
		out.Outcome = "ok"
		if live != nil {
			if interrupted {
				out.Outcome = "session_interrupted_in_gap"
			} else {
				live.accepted = accepted
			}
		}
	}
	return
}

func reviewCommand(args []string, w io.Writer) int {
	flags := flag.NewFlagSet("review-resend", flag.ContinueOnError)
	request := flags.String("request", "", "запись одного исходящего ResendRequest с конечным диапазоном")
	archive := flags.String("originals", "", "независимая запись всех исходных кадров диапазона в порядке номеров")
	reply := flags.String("reply", "", "входящая последовательность ответа")
	peerID := flags.String("peer", "", "ожидаемый CompID биржи для выбранного рынка")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *request == "" || *archive == "" || *reply == "" || !valid(*peerID) {
		return 2
	}
	var files []*os.File
	for _, p := range []string{*request, *archive, *reply} {
		f, err := os.Open(p)
		if err != nil {
			fmt.Fprintln(w, `{"outcome":"input_unavailable"}`)
			return 1
		}
		defer f.Close()
		files = append(files, f)
	}
	out := reviewRange(files[0], files[1], files[2], *peerID)
	if json.NewEncoder(w).Encode(out) != nil || !out.Application {
		return 1
	}
	return 0
}
