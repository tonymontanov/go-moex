package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts"
	"github.com/tonymontanov/go-moex/internal/simba"
)

// Both consumers see the same unmodified v10 bytes, including A/B copies,
// the FUT-INFO cycle and a two-sided transaction with BestPrices.
func TestSurveyExternalConsumer(t *testing.T) {
	le := binary.LittleEndian
	var frames bytes.Buffer
	write := func(group byte, received uint64, p []byte) {
		le.PutUint16(p[4:], uint16(len(p)))
		for _, line := range []byte{'A', 'B'} {
			var header [12]byte
			header[0], header[1] = group, line
			le.PutUint16(header[2:], uint16(len(p)))
			le.PutUint64(header[4:], received)
			frames.Write(header[:])
			frames.Write(p)
		}
	}
	reset := append(replayWire(3, 100, 0, simba.TemplateSequenceReset), 1, 0, 0, 0)
	le.PutUint16(reset[16:], 4)
	write(83, 110, reset)
	write(83, 160, surveyDefinition())
	write(81, 180, replayWire(10, 170, 7, simba.TemplateHeartbeat))
	snap := append(replayWire(1, 190, 0, simba.TemplateOrderBookSnapshot), make([]byte, 19)...)
	le.PutUint16(snap[6:], simba.FlagStartOfSnapshot|simba.FlagEndOfSnapshot|simba.FlagLastFragment)
	le.PutUint16(snap[16:], 16)
	le.PutUint32(snap[24:], 42)
	le.PutUint32(snap[28:], 10)
	le.PutUint32(snap[36:], 7)
	snap[40] = 57
	write(82, 200, snap)
	raw := append(replayWire(11, 220, 7, simba.TemplateBestPrices), 36, 0, 1)
	le.PutUint64(raw[16:], 210)
	for _, n := range []uint64{100, 101, 2, 3} {
		raw = le.AppendUint64(raw, n)
	}
	raw = le.AppendUint32(raw, 42)
	for i, side := range []byte{'0', '1'} {
		update := append(replayWire(11, 220, 7, simba.TemplateOrderUpdate)[28:], make([]byte, 50)...)
		le.PutUint16(update, 50)
		le.PutUint64(update[8:], uint64(1+i))
		le.PutUint64(update[16:], uint64(100+i))
		le.PutUint64(update[24:], uint64(2+i))
		if i == 1 {
			le.PutUint64(update[32:], mdFlagEndOfTransaction)
		}
		le.PutUint32(update[48:], 42)
		le.PutUint32(update[52:], uint32(1+i))
		update[57] = side
		raw = append(raw, update...)
	}
	write(81, 240, raw)
	path := filepath.Join(t.TempDir(), "window.frames")
	if err := os.WriteFile(path, frames.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := surveyTo([]string{"-stand", "t1", "-frames", path}, &output); err != nil {
		t.Fatal(err)
	}
	var report surveyReport
	if err := json.Unmarshal(output.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	row := report.Instruments[42]
	if row == nil || row.View == nil || row.Result != "matched" || !row.QuoteAtTransactionEnd || row.BookTimeNS != 210 {
		t.Fatal(output.String())
	}

	cmd := exec.CommandContext(t.Context(), "go", "run", "./testdata/consumer")
	cmd.Stdin = bytes.NewReader(frames.Bytes())
	result, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("consumer: %v %s", err, result)
	}
	var view forts.SIMBAView
	if err = json.Unmarshal(result, &view); err != nil {
		t.Fatal(err)
	}
	if *row.View != view || !view.Valid || view.Session != 7 || view.Generation != 1 || view.Packet != 11 || view.RptSeq != 2 || view.Watermark != 10 || view.Bid != 100 || view.Ask != 101 || view.BidSize != 2 || view.AskSize != 3 || view.Age != 20*time.Nanosecond || view.Phase != forts.SIMBAPhaseTrading {
		t.Fatalf("survey=%+v consumer=%+v", *row.View, view)
	}
	t.Logf("matched %+v", view)
}

func TestSurveyStagesCompleteReplay(t *testing.T) {
	packet := func(n uint32) []byte { return replayWire(n, uint64(n)*10, 7, simba.TemplateHeartbeat) }
	report := surveyReport{First: 10, Last: 15, Session: 7, inc: map[uint32][]byte{10: packet(10), 12: packet(12), 15: packet(15)}}
	proofs := map[uint32][2][]byte{11: {packet(11), packet(11)}, 13: {packet(13), packet(13)}}
	if err := report.verifyProofs(proofs); err == nil || report.Repaired != 0 || report.inc[11] != nil {
		t.Fatal("partial gap published")
	}
	proofs[14] = [2][]byte{packet(14), packet(14)}
	proofs[14][1][8]++
	if err := report.verifyProofs(proofs); err == nil || report.inc[11] != nil {
		t.Fatal("conflicting pair published")
	}
	proofs[14][1][8]--
	if err := report.verifyProofs(proofs); err != nil || report.Repaired != 3 || len(report.inc) != 6 {
		t.Fatal(err, report)
	}
}

func TestFetchBatchOffline(t *testing.T) {
	packet := func(n uint32) []byte { return replayWire(n, uint64(n)*10, 7, simba.TemplateHeartbeat) }
	first, second := replayArchive(packet(11), packet(52)), replayArchive(packet(52), packet(93))
	archive := append(first, second[len(second)/2:]...)
	inside := make(map[uint32][]byte)
	gap, err := scanBatch(bytes.NewReader(archive), 81, 12, 92, true, true, inside)
	if err != nil {
		t.Fatal(err)
	}
	for _, conflict := range []bool{false, true} {
		var requests int
		source := func(ctx context.Context, first, last uint32) ([2][][]byte, error) {
			var pair [2][][]byte
			requests++
			if last-first != 41 || first != uint32(11+(requests-1)*41) {
				t.Fatalf("request %d..%d", first, last)
			}
			for n := first; n <= last; n++ {
				for i := range pair {
					pair[i] = append(pair[i], packet(n))
				}
			}
			if conflict && requests == 2 {
				pair[1][2][8]++
			}
			return pair, nil
		}
		pair, e := gap.fetchFrom(t.Context(), source, true, inside)
		if requests != 2 {
			t.Fatal(requests)
		}
		if conflict {
			if !errors.Is(e, forts.ErrSIMBAConflict) || pair[0] != nil {
				t.Fatal("partial result", e)
			}
		} else if e != nil || len(pair[0]) != 81 || len(inside) != 1 || !bytes.Equal(pair[1][80], packet(92)) {
			t.Fatal(e, len(pair[0]), len(inside))
		}
	}
}
