package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/tonymontanov/go-moex/internal/fix"
)

func TestReviewOrderFills(t *testing.T) {
	for _, market := range []struct{ name, trade, dc, board, symbol string }{
		{"equity", "MFIXTradeID", "MFIXDropCopyID", "TQBR", "SBER"},
		{"currency", "MFIXTradeIDCurr", "MFIXDropCopyCurrID", "CETS", "CNYRUB_TOM"},
	} {
		t.Run(market.name, func(t *testing.T) {
			const order = "78123"
			const date = "20261210"
			frame := func(peer string, seq int64, part int, dup bool, edits map[int]string) []byte {
				id := "9900" + strconv.Itoa(part) + "|B|140000"
				target, price := "TRADER", "123.4500"
				if peer == market.dc {
					id = order + "|B|140000"
					target, price = "AUDITOR", "123.45"
				}
				fields := map[int]string{37: order, 11: "LOCAL", 17: id, 150: "F", 39: "1", 1: "ACCOUNT-FIXTURE", 55: market.symbol, 336: market.board, 54: "1", 31: price, 32: "1", 38: "2", 14: strconv.Itoa(part), 151: strconv.Itoa(2 - part), 60: "20261210-11:00:00", 75: date}
				if part == 2 {
					fields[39] = "2"
				}
				for k, v := range edits {
					fields[k] = v
				}
				m := fix.NewMessage("8")
				stamp := sentTime
				if dup {
					m.SetStr(43, "Y").SetStr(122, sentTime)
					stamp = replayTime
				}
				for _, k := range []int{37, 11, 41, 17, 150, 39, 40, 44, 1, 55, 336, 54, 31, 32, 38, 14, 151, 60, 64, 75, 9173, 9412, 167, 423, 6029, 9580} {
					if v := fields[k]; v != "" {
						m.SetStr(k, v)
					}
				}
				if edits[-41] != "" {
					m.SetStr(41, edits[-41])
				}
				client := "CLIENT"
				if v, ok := edits[448]; ok {
					client = v
				}
				if v, ok := edits[453]; ok {
					m.SetStr(453, v)
				} else if client == "" {
					m.SetInt(453, 1)
				} else {
					m.SetInt(453, 2)
				}
				m.SetStr(448, "FIRM").SetStr(447, "D").SetInt(452, 1)
				if client != "" {
					m.SetStr(448, client).SetStr(447, "D").SetInt(452, 3)
				}
				return fix.Encode(peer, target, seq, stamp, m)
			}
			t1 := frame(market.trade, 5, 1, false, nil)
			t2 := frame(market.trade, 6, 2, false, nil)
			d1 := frame(market.dc, 90, 1, false, nil)
			d2 := frame(market.dc, 91, 2, false, nil)
			join := func(frames ...[]byte) []byte { return bytes.Join(frames, nil) }
			cancel := map[int]string{150: "4", 39: "4", 151: "0", 32: "", 31: "", 17: "CANCEL", 11: "CXL-1", 75: ""}
			linked := func(peer string, seq int64, ref string, duplicate bool) []byte {
				fields := map[int]string{41: ref}
				for k, v := range cancel {
					fields[k] = v
				}
				if duplicate {
					fields[-41] = ref
				}
				return frame(peer, seq, 1, false, fields)
			}
			tCancel := frame(market.trade, 6, 1, false, cancel)
			dCancel := frame(market.dc, 91, 1, false, cancel)
			ack := func(peer string, seq int64, account, ref string) []byte {
				return frame(peer, seq, 0, false, map[int]string{150: "0", 39: "0", 32: "", 31: "", 1: account, 11: ref})
			}
			first := ack(market.trade, 4, "ACCOUNT-FIXTURE", "LOCAL")
			full := join(t1, t2)
			copied := join(d1, d2)
			// В совпадающих исполнениях OrderID, секунда, цена и количество одинаковы.
			// В торговой сессии два разных ExecID, в копии оба ExecID совпадают.
			dir := t.TempDir()
			for _, tc := range []struct {
				name                string
				trade, dc           []byte
				outcome             string
				matched, duplicates int
			}{
				{"ack_trade_only", join(first, full), copied, "matched_filled_order", 2, 0},
				{"ack_na", full, join(ack(market.dc, 89, "ACCOUNT-FIXTURE", "N/A"), copied), "matched_filled_order", 2, 0},
				{"ack_twice", join(ack(market.trade, 3, "ACCOUNT-FIXTURE", "LOCAL"), first, full), copied, "trade_invalid_new_order", 0, 0},
				{"wrong_ack_account", join(ack(market.trade, 4, "OTHER", "LOCAL"), full), copied, "trade_order_changed", 0, 0},
				{"wrong_ack_ref", full, join(ack(market.dc, 89, "ACCOUNT-FIXTURE", "OTHER"), copied), "drop_copy_order_changed", 0, 0},
				{"blank_ref", frame(market.trade, 5, 1, false, map[int]string{11: " "}), d1, "trade_missing_order_scope", 0, 0},
				{"blank_id", t1, frame(market.dc, 90, 1, false, map[int]string{37: " "}), "drop_copy_missing_order_id", 0, 0},
				{"fractional_lots", frame(market.trade, 5, 1, false, map[int]string{14: "0.5", 32: "0.5", 151: "1.5"}), d1, "trade_fractional_lots", 0, 0},
				{"buy_limit", frame(market.trade, 5, 1, false, map[int]string{40: "2", 44: "123.44"}), d1, "trade_price_outside_limit", 0, 0},
				{"sell_limit", t1, frame(market.dc, 90, 1, false, map[int]string{40: "2", 44: "123.46", 54: "2", 17: order + "|S|140000"}), "drop_copy_price_outside_limit", 0, 0},
				{"complete", full, join(d1, frame(market.dc, 90, 1, true, nil), d2), "matched_filled_order", 2, 1},
				{"late_copy", full, d1, "missing_drop_copy_fill", 1, 0},
				{"missing_trade", t1, copied, "missing_trade_fill", 1, 0},
				{"matching_prefix", t1, d1, "matching_partial_order", 1, 0},
				{"partial_cancel", join(t1, tCancel), join(d1, dCancel), "matched_partial_cancel", 1, 0},
				{"original", join(t1, linked(market.trade, 6, "LOCAL", false)), join(d1, linked(market.dc, 91, "LOCAL", false)), "matched_partial_cancel", 1, 0},
				{"original_na", join(t1, tCancel), join(d1, linked(market.dc, 91, "N/A", false)), "matched_partial_cancel", 1, 0},
				{"wrong_original", join(t1, linked(market.trade, 6, "OTHER", false)), join(d1, dCancel), "trade_inconsistent_original_reference", 1, 0},
				{"wrong_original_copy", join(t1, tCancel), join(frame(market.dc, 90, 1, false, map[int]string{11: "N/A"}), linked(market.dc, 91, "OTHER", false)), "drop_copy_inconsistent_original_reference", 1, 0},
				{"duplicate_original", join(t1, tCancel), join(d1, linked(market.dc, 91, "LOCAL", true)), "drop_copy_ambiguous_fill_field", 1, 0},
				{"missing_cancel", join(t1, tCancel), d1, "missing_drop_copy_cancel", 1, 0},
				{"cancel_changes_fills", join(t1, tCancel), join(d1, frame(market.dc, 91, 2, false, cancel)), "drop_copy_inconsistent_partial_cancel", 1, 0},
				{"empty", nil, nil, "no_fills", 0, 0},
				{"same_file", full, full, "drop_copy_unexpected_peer", 0, 0},
				{"gap", full, join(d1, frame(market.dc, 92, 2, false, nil)), "drop_copy_sequence_gap", 1, 0},
				{"missing_first_both", t2, d2, "trade_inconsistent_fill_quantity", 0, 0},
				{"wrong_price", full, join(d1, frame(market.dc, 91, 2, false, map[int]string{31: "123.4500000000000000001"})), "fill_mismatch", 1, 0},
				{"wrong_account", full, frame(market.dc, 90, 1, false, map[int]string{1: "OTHER"}), "fill_mismatch", 0, 0},
				{"wrong_date", full, frame(market.dc, 90, 1, false, map[int]string{75: "20261209"}), "drop_copy_trade_date_mismatch_or_missing", 0, 0},
				{"missing_date", full, frame(market.dc, 90, 1, false, map[int]string{75: ""}), "drop_copy_trade_date_mismatch_or_missing", 0, 0},
				{"conflicting_dates", full, frame(market.dc, 90, 1, false, map[int]string{9173: "20261209"}), "drop_copy_trade_date_mismatch_or_missing", 0, 0},
				{"conflicting_replay", full, join(d1, frame(market.dc, 90, 1, true, map[int]string{31: "125"}), d2), "drop_copy_unverified_replay", 1, 0},
				{"linked_trade", full, frame(market.dc, 90, 1, false, map[int]string{9580: "1"}), "drop_copy_unsupported_order_event", 0, 0},
				{"copy_unavailable_client_ref", full, join(frame(market.dc, 90, 1, false, map[int]string{11: "N/A"}), frame(market.dc, 91, 2, false, map[int]string{11: "N/A"})), "matched_filled_order", 2, 0},
				{"different_client_ref", full, frame(market.dc, 90, 1, false, map[int]string{11: "OTHER"}), "fill_mismatch", 0, 0},
				{"different_settlement_date", full, frame(market.dc, 90, 1, false, map[int]string{64: "20261214"}), "fill_mismatch", 0, 0},
				{"unsupported_price_units", full, frame(market.dc, 90, 1, false, map[int]string{423: "9"}), "drop_copy_unsupported_order_event", 0, 0},
				{"different_client", full, frame(market.dc, 90, 1, false, map[int]string{448: "OTHER"}), "fill_mismatch", 0, 0},
				{"optional_client", frame(market.trade, 5, 1, false, map[int]string{448: ""}), frame(market.dc, 90, 1, false, map[int]string{448: ""}), "matching_partial_order", 1, 0},
				{"blank_client", frame(market.trade, 5, 1, false, map[int]string{448: " "}), frame(market.dc, 90, 1, false, map[int]string{448: " "}), "trade_missing_order_scope", 0, 0},
				{"padded_copy_client", t1, frame(market.dc, 90, 1, false, map[int]string{448: " CLIENT"}), "drop_copy_missing_order_scope", 0, 0},
				{"invalid_parties", full, frame(market.dc, 90, 1, false, map[int]string{453: "1"}), "drop_copy_invalid_parties", 0, 0},
				{"different_microseconds", full, frame(market.dc, 90, 1, false, map[int]string{9412: "15"}), "fill_mismatch", 0, 0},
				{"invalid_execution_hour", full, frame(market.dc, 90, 1, false, map[int]string{60: "20261210-1:00:00.0000"}), "drop_copy_invalid_execution_time", 0, 0},
				{"fractional_second", t1, frame(market.dc, 90, 1, false, map[int]string{60: "20261210-11:00:00.0000"}), "matching_partial_order", 1, 0},
				{"copy_exec_id_refers_to_other_order", full, frame(market.dc, 90, 1, false, map[int]string{17: "8899|B|140000"}), "drop_copy_wrong_copy_order_id", 0, 0},
				{"repeated_trade_number", join(t1, frame(market.trade, 6, 2, false, map[int]string{17: "99001|B|140000"})), copied, "trade_repeated_trade_number", 1, 0},
				{"decimal_leading_zero", full, join(frame(market.dc, 90, 1, false, map[int]string{31: "0123.45", 32: "001"}), d2), "matched_filled_order", 2, 0},
				{"swap", full, frame(market.dc, 90, 1, false, map[int]string{167: "FXSWAP"}), "drop_copy_unsupported_order_event", 0, 0},
				{"truncated_after_fill", full, join(copied, []byte("8=FIX")), "drop_copy_invalid_or_truncated_input", 2, 0},
				{"other_order", full, join(frame(market.dc, 89, 1, false, map[int]string{37: "123"}), d1, d2), "matched_filled_order", 2, 0},
			} {
				t.Run(tc.name, func(t *testing.T) {
					trade, dc := filepath.Join(dir, "trade"), filepath.Join(dir, "copy")
					if err := os.WriteFile(trade, tc.trade, 0600); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(dc, tc.dc, 0600); err != nil {
						t.Fatal(err)
					}
					var output bytes.Buffer
					exit := fillsCommand([]string{"-market", market.name, "-date", date, "-order", order, "-trade", trade, "-drop-copy", dc}, &output)
					var got fillResult
					if err := json.Unmarshal(output.Bytes(), &got); err != nil {
						t.Fatal(err)
					}
					if got.Outcome != tc.outcome || got.Matched != tc.matched || got.CopyDuplicates != tc.duplicates || (exit == 0) != (tc.outcome == "matched_filled_order" || tc.outcome == "matched_partial_cancel") || bytes.Contains(output.Bytes(), []byte("FIXTURE")) {
						t.Fatalf("exit %d, %+v", exit, got)
					}
				})
			}
		})
	}
}
