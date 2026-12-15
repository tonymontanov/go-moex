package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/internal/fix"
)

func TestPositionReview(t *testing.T) {
	for _, market := range []string{"equity", "currency"} {
		t.Run(market, func(t *testing.T) {
			scope := positionScope{TradeRecipient: "TRADE", CopyRecipient: "COPY", Market: market, Firm: "FIRM", Client: "CLIENT", Account: "PRIVATE", Symbol: "SBER", Board: "TQBR", Unit: "SBER", Quote: "RUB", Lot: "10", Date: "20261210", Settlement: "20261211"}
			if market == "currency" {
				scope.Symbol = "CNYRUB_TOM"
				scope.Board = "CETS"
				scope.Unit = "CNY"
			}
			a := positionSnapshot{positionScope: scope, AsOf: time.Date(2026, 12, 10, 10, 59, 0, 0, time.UTC), TradeSeq: 4, CopySeq: 81, Units: "100", Cash: "2000", Orders: map[string]workingOrder{"55": {Limit: "11", Side: "1", Ref: "R55", Total: "4", Cum: "1"}}}
			b := a
			b.AsOf = a.AsOf.Add(2 * time.Minute)
			b.TradeSeq = 7
			b.CopySeq = 84
			b.Units = "110"
			b.Cash = "1897.5"
			b.Orders = map[string]workingOrder{"55": {Limit: "11", Side: "1", Ref: "R55", Total: "4", Cum: "3"}}
			tradePeer, dcPeer := fillPeers(market)
			frame := func(dc bool, seq int64, order string, dup bool, edits map[int]string) []byte {
				peer, target := tradePeer, "TRADE"
				if dc {
					peer, target = dcPeer, "COPY"
				}
				side, qty, total, cum, leaves, status, tradeID := "1", "2", "4", "3", "1", "1", "700"
				if order == "56" {
					side, qty, total, cum, leaves, status, tradeID = "2", "1", "1", "1", "0", "2", "701"
				}
				if dc {
					tradeID = order
				}
				letter := "B"
				if side == "2" {
					letter = "S"
				}
				limit := "11"
				if side == "2" {
					limit = "10"
				}
				v := map[int]string{40: "2", 44: limit, 37: order, 11: "R" + order, 17: tradeID + "|" + letter + "|140000", 150: "F", 39: status, 1: scope.Account, 55: scope.Symbol, 336: scope.Board, 54: side, 31: "10.25", 32: qty, 38: total, 14: cum, 151: leaves, 60: "20261210-11:00:00", 75: scope.Date, 64: scope.Settlement, 6029: scope.Quote}
				for tag, val := range edits {
					v[tag] = val
				}
				m := fix.NewMessage("8")
				stamp := sentTime
				if edits[52] != "" {
					stamp = edits[52]
				}
				if dup {
					m.SetStr(43, "Y").SetStr(122, stamp)
					stamp = replayTime
				}
				for _, tag := range []int{37, 9945, 41, 18181, 40, 44, 11, 17, 150, 39, 1, 55, 336, 54, 31, 32, 38, 14, 151, 60, 75, 64, 6029} {
					if v[tag] != "" {
						m.SetStr(tag, v[tag])
					}
				}
				client := scope.Client
				if value, ok := edits[448]; ok {
					client = value
				}
				m.SetInt(453, 2).SetStr(448, scope.Firm).SetStr(447, "D").SetInt(452, 1).SetStr(448, client).SetStr(447, "D").SetInt(452, 3)
				return fix.Encode(peer, target, seq, stamp, m)
			}
			join := func(f ...[]byte) []byte { return bytes.Join(f, nil) }
			t.Run("replacement", func(t *testing.T) {
				before, after := a, b
				before.Orders = map[string]workingOrder{"50": {Limit: "10", Side: "1", Ref: "R50", Total: "5", Cum: "0"}}
				after.Units = "130"
				after.Cash = "1692.50"
				replace := func(dc bool, edit map[int]string) []byte {
					data := map[int]string{150: "5", 39: "0", 31: "", 32: "", 14: "0", 151: "4", 9945: "50", 41: "R50"}
					seq := int64(5)
					if dc {
						seq = 82
						data[11] = "N/A"
						data[41] = ""
					}
					for tag, v := range edit {
						data[tag] = v
					}
					return frame(dc, seq, "55", false, data)
				}
				reject := func(ref string) []byte {
					m := fix.NewMessage("9").SetStr(37, "55").SetStr(11, "R60").SetStr(41, ref).SetStr(39, "8").SetStr(434, "2").SetStr(58, "(900) rejected")
					return fix.Encode(tradePeer, "TRADE", 7, sentTime, m)
				}
				run := func(tx, dc []byte, ref string) string {
					r := positionReview{before: before, after: after}
					outcome := r.compare(bytes.NewReader(join(tx, frame(false, 6, "55", false, map[int]string{32: "3"}), reject(ref))), bytes.NewReader(join(dc, frame(true, 83, "55", false, map[int]string{32: "3"}))))
					if outcome == "matched_position" && (r.result.Fills != 1 || r.result.Replacements != 1 || r.result.ReplaceRejects != 1 || r.result.Open != 1) {
						t.Fatal(r.result)
					}
					return outcome
				}
				after.CopySeq = 83
				tx, dc := replace(false, nil), replace(true, nil)
				if got := run(tx, dc, "R55"); got != "matched_position" {
					t.Fatal(got)
				}
				for _, edit := range []map[int]string{{9945: ""}, {9945: "55"}, {9945: "51"}, {41: "bad"}, {39: "5"}, {18181: "1"}, {14: "1"}, {151: "5"}, {44: "12"}, {54: "2"}} {
					if run(tx, replace(true, edit), "R55") == "matched_position" || run(replace(false, edit), dc, "R55") == "matched_position" {
						t.Fatal(edit)
					}
				}
				if run(tx, dc, "R50") == "matched_position" {
					t.Fatal("устаревшая ссылка отказа")
				}
				before.Orders["50"] = workingOrder{Limit: "10", Side: "1", Ref: "R50", Total: "5", Cum: "1"}
				if got := run(tx, dc, "R55"); got != "trade_unverified_replacement" {
					t.Fatal(got)
				}
			})
			t.Run("archive_instrument", func(t *testing.T) {
				original := scope
				defer func() { scope = original }()
				scope.Lot = "1"
				scope.Symbol, scope.Unit = "MGNT", "MGNT"
				price, cash := "3045", "16955"
				if market == "currency" {
					scope.Symbol, scope.Unit = "GLDRUB_TOM", "GLD"
					price, cash = "10401.3", "9598.7"
				}
				checkArchivePosition(t, scope, price, cash, frame)
			})
			trade := join(frame(false, 5, "55", false, nil), frame(false, 6, "56", false, nil), frame(false, 7, "99", false, map[int]string{1: "OTHER"}))
			dc := join(frame(true, 82, "56", false, nil), frame(true, 82, "56", true, nil), frame(true, 83, "55", false, nil), frame(true, 84, "99", false, map[int]string{1: "OTHER"}))
			check := func(t *testing.T, end positionSnapshot, tx, copyData []byte, want string) {
				t.Helper()
				dir := t.TempDir()
				args := []string{}
				x, _ := json.Marshal(a)
				y, _ := json.Marshal(end)
				for key, data := range map[string][]byte{"before": x, "after": y, "trade": tx, "drop-copy": copyData} {
					path := filepath.Join(dir, key)
					if err := os.WriteFile(path, data, 0600); err != nil {
						t.Fatal(err)
					}
					args = append(args, "-"+key, path)
				}
				var out bytes.Buffer
				exit := positionCommand(args, &out)
				var res positionResult
				if json.Unmarshal(out.Bytes(), &res) != nil || res.Outcome != want || (exit == 0) != (want == "matched_position") || bytes.Contains(out.Bytes(), []byte(scope.Account)) {
					t.Fatal(want, out.String())
				}
				expectedOrders := 2
				if _, ok := end.Orders["57"]; ok {
					expectedOrders++
				}
				if exit == 0 && (res.Fills != 2 || res.Orders != expectedOrders || res.Open != len(end.Orders)) {
					t.Fatal(res)
				}
			}
			for name, code := range map[string]string{
				"missing_client": "", "blank_client": " ", "leading_space": " CLIENT", "trailing_space": "CLIENT ",
			} {
				t.Run(name, func(t *testing.T) {
					original := a
					defer func() { a = original }()
					a.Client = code
					a.Orders = map[string]workingOrder{}
					end := a
					end.AsOf = b.AsOf
					end.TradeSeq++
					end.CopySeq++
					check(t, end, frame(false, 5, "56", false, nil), frame(true, 82, "56", false, nil), "invalid_scope")
				})
			}
			// Неизвестная заявка другого клиента отфильтровывается. Некорректный
			// код нельзя считать доказательством, что заявка чужая.
			for _, tc := range []struct{ name, tradeClient, copyClient, want string }{
				{"foreign_client", "OTHER", "OTHER", "matched_position"},
				{"blank_trade_client", " ", "OTHER", "trade_unscoped_report"},
				{"blank_copy_client", "OTHER", " ", "drop_copy_unscoped_report"},
				{"padded_client_both", "CLIENT ", "CLIENT ", "trade_unscoped_report"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					end := b
					end.TradeSeq++
					end.CopySeq++
					tx := join(trade, frame(false, 8, "98", false, map[int]string{448: tc.tradeClient}))
					copyData := join(dc, frame(true, 85, "98", false, map[int]string{448: tc.copyClient}))
					check(t, end, tx, copyData, tc.want)
				})
			}
			t.Run("two_orders_and_restart", func(t *testing.T) { check(t, b, trade, dc, "matched_position") })
			for name, change := range map[string]func(*positionSnapshot){
				"position_mismatch":               func(s *positionSnapshot) { s.Units = "109" },
				"gross_cash_mismatch":             func(s *positionSnapshot) { s.Cash = "1897.51" },
				"trade_open_order_mismatch":       func(s *positionSnapshot) { s.Orders = map[string]workingOrder{} },
				"snapshot_scope_or_time_mismatch": func(s *positionSnapshot) { s.Lot = "1" },
				"drop_copy_incomplete_interval":   func(s *positionSnapshot) { s.CopySeq++ },
				"trade_event_outside_interval":    func(s *positionSnapshot) { s.AsOf = a.AsOf.Add(time.Second) },
			} {
				t.Run(name, func(t *testing.T) { end := b; change(&end); check(t, end, trade, dc, name) })
			}
			t.Run("incorrect_limit", func(t *testing.T) {
				check(t, b, trade, frame(true, 82, "56", false, map[int]string{44: "12"}), "drop_copy_price_outside_limit")
			})
			t.Run("unknown_recipient", func(t *testing.T) {
				end := b
				end.CopyRecipient = "ANOTHER"
				check(t, end, trade, dc, "snapshot_scope_or_time_mismatch")
			})
			t.Run("wrong_recipient_in_file", func(t *testing.T) {
				check(t, b, trade, fix.Encode(dcPeer, "OTHER", 82, sentTime, fix.NewMessage("0")), "drop_copy_unexpected_peer")
			})
			t.Run("old_heartbeat", func(t *testing.T) {
				check(t, b, trade, fix.Encode(dcPeer, "COPY", 82, "20261209-11:00:00.000000000", fix.NewMessage("0")), "drop_copy_event_outside_interval")
			})
			t.Run("ambiguous_snapshot", func(t *testing.T) {
				raw, err := json.Marshal(a)
				if err != nil {
					t.Fatal(err)
				}
				file := filepath.Join(t.TempDir(), "snapshot")
				for _, pair := range [][2]string{
					{`"trade_seq":`, `"trade_seq":9,"trade_seq":`},
					{`"trade_seq":`, `"TRADE_SEQ":9,"trade_seq":`},
					{`"55":`, `"55":{},"55":`},
					{`"ref":`, `"ref":"OTHER","ref":`},
				} {
					bad := bytes.Replace(raw, []byte(pair[0]), []byte(pair[1]), 1)
					if err := os.WriteFile(file, bad, 0600); err != nil {
						t.Fatal(err)
					}
					if _, err := readPosition(file); err == nil {
						t.Fatal(pair)
					}
				}
				for _, ids := range [][2]string{{" ", "R55"}, {"55", " R55"}} {
					bad := a
					o := a.Orders["55"]
					o.Ref = ids[1]
					bad.Orders = map[string]workingOrder{ids[0]: o}
					if _, err := bad.baseline(); err == nil {
						t.Fatal("неоднозначный идентификатор")
					}
				}
			})
			t.Run("absent_cursor", func(t *testing.T) {
				raw, _ := json.Marshal(a)
				var fields map[string]any
				json.Unmarshal(raw, &fields)
				delete(fields, "trade_seq")
				raw, _ = json.Marshal(fields)
				file := filepath.Join(t.TempDir(), "snapshot")
				if err := os.WriteFile(file, raw, 0600); err != nil {
					t.Fatal(err)
				}
				if _, err := readPosition(file); err == nil {
					t.Fatal("пропущенный курсор принят за ноль")
				}
			})
			t.Run("gap", func(t *testing.T) { check(t, b, trade, frame(true, 83, "55", false, nil), "drop_copy_sequence_gap") })
			t.Run("foreign_settlement", func(t *testing.T) {
				check(t, b, trade, frame(true, 82, "55", false, map[int]string{64: "20261212"}), "drop_copy_settlement_mismatch")
			})
			t.Run("missing_closed_order", func(t *testing.T) {
				end := b
				end.CopySeq = 82
				check(t, end, trade, frame(true, 82, "55", false, nil), "missing_drop_copy_event")
			})
			t.Run("unexplained_disappearance", func(t *testing.T) {
				end := b
				end.Orders = map[string]workingOrder{}
				end.TradeSeq = 5
				check(t, end, frame(false, 5, "99", false, map[int]string{1: "OTHER"}), dc, "trade_open_order_mismatch")
			})
			t.Run("cancel_after_partial", func(t *testing.T) {
				end := b
				end.Orders = map[string]workingOrder{}
				end.TradeSeq++
				end.CopySeq++
				cancel := map[int]string{150: "4", 39: "4", 32: "", 31: "", 151: "0", 17: "CANCEL"}
				cancel[11] = "CXL-1"
				tx := join(trade, frame(false, 8, "55", false, cancel))
				cancel[11] = "N/A"
				check(t, end, tx, join(dc, frame(true, 85, "55", false, cancel)), "matched_position")
			})
			t.Run("cancel_reference", func(t *testing.T) {
				end := b
				end.Orders = map[string]workingOrder{}
				end.TradeSeq = 9
				end.CopySeq = 85
				reject := fix.NewMessage("9").SetStr(37, "55").SetStr(11, "R60").SetStr(41, "R55").SetStr(39, "8").SetStr(434, "2").SetStr(58, "(900) rejected")
				prefix := join(trade, fix.Encode(tradePeer, "TRADE", 8, sentTime, reject))
				for _, ref := range []string{"R55", "CXL-1", "R56", "R60"} {
					cancel := map[int]string{150: "4", 39: "4", 32: "", 31: "", 151: "0", 17: "CANCEL", 41: "R55", 11: ref}
					want := "matched_position"
					if ref == "R56" || ref == "R60" {
						want = "trade_ambiguous_request_reference"
					}
					check(t, end, join(prefix, frame(false, 9, "55", false, cancel)), join(dc, frame(true, 85, "55", false, cancel)), want)
				}
			})
			t.Run("duplicate_open_reference", func(t *testing.T) {
				start := a
				start.Orders = map[string]workingOrder{"55": a.Orders["55"], "57": a.Orders["55"]}
				if _, err := start.baseline(); err == nil {
					t.Fatal("один ClOrdID у двух активных заявок")
				}
			})
			t.Run("new_order", func(t *testing.T) {
				end := b
				end.Orders = map[string]workingOrder{"55": b.Orders["55"], "57": {Limit: "11", Side: "1", Ref: "R57", Total: "4", Cum: "0"}}
				end.TradeSeq++
				end.CopySeq++
				newOrder := map[int]string{150: "0", 39: "0", 14: "0", 32: "", 31: "", 151: strconv.Itoa(4), 17: "NEW"}
				check(t, end, join(trade, frame(false, 8, "57", false, newOrder)), join(dc, frame(true, 85, "57", false, newOrder)), "matched_position")
			})
		})
	}
}

// Две ленты синтетические. После восстановления из промежуточного
// снимка снятие остатка не должно повторно менять деньги и позицию.
func checkArchivePosition(t *testing.T, scope positionScope, price, cash string, frame func(bool, int64, string, bool, map[int]string) []byte) {
	t.Helper()
	other := workingOrder{Limit: price, Side: "1", Ref: "R99", Total: "2", Cum: "0"}
	start := positionSnapshot{positionScope: scope, AsOf: time.Date(2026, 12, 10, 10, 59, 0, 0, time.UTC), TradeSeq: 4, CopySeq: 81, Units: "5", Cash: "20000", Orders: map[string]workingOrder{"99": other}}
	mid := start
	mid.AsOf = start.AsOf.Add(75 * time.Second)
	mid.Units, mid.Cash = "6", cash
	mid.TradeSeq, mid.CopySeq = 6, 83
	mid.Orders = map[string]workingOrder{"99": other, "55": {Limit: price, Side: "1", Ref: "R55", Total: "2", Cum: "1"}}
	end := mid
	end.AsOf = start.AsOf.Add(2 * time.Minute)
	end.TradeSeq, end.CopySeq = 7, 84
	end.Orders = map[string]workingOrder{"99": other}
	stream := func(dc bool) ([]byte, []byte) {
		n := start.TradeSeq + 1
		ref := "CXL-1"
		if dc {
			n = start.CopySeq + 1
			ref = "N/A"
		}
		place := map[int]string{150: "0", 39: "0", 14: "0", 32: "", 31: "", 151: "2", 38: "2", 44: price, 17: "NEW"}
		fill := map[int]string{14: "1", 32: "1", 31: price, 38: "2", 44: price}
		cancel := map[int]string{150: "4", 39: "4", 14: "1", 32: "", 31: "", 151: "0", 38: "2", 44: price, 17: "CANCEL", 11: ref, 60: "20261210-11:00:20", 52: "20261210-11:00:20.123456789"}
		first := bytes.Join([][]byte{frame(dc, n, "55", false, place), frame(dc, n+1, "55", false, fill)}, nil)
		if dc {
			first = append(first, frame(dc, n+1, "55", true, fill)...)
		}
		return first, frame(dc, n+2, "55", false, cancel)
	}
	tx, tc := stream(false)
	dc, cc := stream(true)
	check := func(from, to positionSnapshot, trade, copyData []byte, want string, fills int) {
		t.Helper()
		r := positionReview{before: from, after: to}
		got := r.compare(bytes.NewReader(trade), bytes.NewReader(copyData))
		if got != want || got == "matched_position" && (r.result.Fills != fills || r.result.Open != len(to.Orders)) {
			t.Fatalf("%s: got %s %+v, want %s", scope.Symbol, got, r.result, want)
		}
	}
	check(start, mid, tx, dc, "matched_position", 1)
	check(mid, end, tc, cc, "matched_position", 0)
	check(start, end, append(tx, tc...), append(dc, cc...), "matched_position", 1)
	bad := mid
	bad.Cash = start.Cash
	check(start, bad, tx, dc, "gross_cash_mismatch", 0)
	bad = mid
	bad.Units = start.Units
	check(start, bad, tx, dc, "position_mismatch", 0)
	check(mid, end, tc, nil, "drop_copy_incomplete_interval", 0)
}
