package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Сверка одной обычной заявки с постоянным количеством. Порядок её
// исполнений задаёт CumQty, независимо от номеров двух FIX-сессий.
type orderScope struct {
	account, firm, client, clientRef, board, symbol, side, total string
	limit                                                        string
}

type orderFill struct {
	previousID string
	orderScope
	price, qty, cumulative, leaves, status       string
	currency, settlementCurrency, settlementDate string
	executed                                     time.Time
}

type fillStream struct {
	reader             *bufio.Reader
	peer, recipient    string
	bounded            bool
	startTime, endTime time.Time
	previous           reviewFrame
	dropCopy           bool
	tradeNumbers       map[string]bool
	duplicates         int
	last               orderFill
}

var moscowZone = time.FixedZone("MSK", 3*3600)

var fixDecimal = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

func fillDecimal(s string) (*big.Rat, bool) {
	if len(s) > 64 || !fixDecimal.MatchString(s) {
		return nil, false
	}
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return new(big.Rat).SetString(s)
}

// Не исправляем идентификаторы обрезкой: неоднозначный код не подтверждает
// ни принадлежность события клиенту, ни возможность его отфильтровать.
func validScopeIDs(ids ...string) bool {
	for _, id := range ids {
		if !valid(id) || strings.TrimSpace(id) != id {
			return false
		}
	}
	return true
}

func selectedFillFields(raw []byte) (map[string]string, error) {
	fields := make(map[string]string)
	parts := strings.Split(string(raw[:len(raw)-1]), "\x01")
	for i := 0; i < len(parts); i++ {
		tag, value, _ := strings.Cut(parts[i], "=")
		switch tag {
		case "453":
			if fields[tag] != "" {
				return nil, errors.New("invalid_parties")
			}
			fields[tag] = value
			count, err := strconv.Atoi(value)
			if err != nil || count < 0 || count > 4 || count > (len(parts)-i-1)/3 {
				return nil, errors.New("invalid_parties")
			}
			for n := 0; n < count; n++ {
				id, okID := strings.CutPrefix(parts[i+1], "448=")
				role, okRole := strings.CutPrefix(parts[i+3], "452=")
				if !okID || !valid(id) || parts[i+2] != "447=D" || !okRole {
					return nil, errors.New("invalid_parties")
				}
				switch role {
				case "1", "3", "12", "17":
				default:
					return nil, errors.New("invalid_parties")
				}
				key := "party/" + role
				if fields[key] != "" {
					return nil, errors.New("invalid_parties")
				}
				fields[key] = id
				i += 3
			}
		case "448", "447", "452":
			return nil, errors.New("invalid_parties")
		case "1", "11", "14", "15", "17", "31", "32", "37", "38", "39", "40", "41", "44", "54", "55", "60", "64", "75", "150", "151", "167", "336", "423", "6029", "9173", "9412", "9580", "9945", "18181", "434", "84", "58":
			if _, exists := fields[tag]; exists {
				return nil, errors.New("ambiguous_fill_field")
			}
			fields[tag] = value
		}
	}
	return fields, nil
}

func (s *fillStream) report() (map[string]string, error) {
	for {
		raw, err := readWire(s.reader)
		if err == io.EOF {
			return nil, io.EOF
		}
		if err != nil {
			return nil, errors.New("invalid_or_truncated_input")
		}
		f, err := parseReviewFrame(raw)
		if err != nil {
			return nil, err
		}
		if f.from != s.peer || (s.recipient != "" && f.to != s.recipient) {
			return nil, errors.New("unexpected_peer")
		}
		s.recipient = f.to
		if s.bounded {
			stamp, _ := time.Parse(astsTimeLayout, f.sent)
			if !stamp.After(s.startTime) || stamp.After(s.endTime) {
				return nil, errors.New("event_outside_interval")
			}
		}
		if f.poss == "Y" {
			if f.seq != s.previous.seq || f.orig != s.previous.sent || f.digest != s.previous.digest {
				return nil, errors.New("unverified_replay")
			}
			s.duplicates++
			continue
		}
		if (s.bounded || s.previous.seq != 0) && f.seq != s.previous.seq+1 {
			return nil, errors.New("sequence_gap")
		}
		s.previous = f
		switch f.kind {
		case "0", "1":
			continue
		case "8":
		case "9":
			if !s.bounded || s.dropCopy {
				return nil, errors.New("unsupported_frame")
			}
		default:
			return nil, errors.New("unsupported_frame")
		}
		v, err := selectedFillFields(raw)
		if err != nil {
			return nil, err
		}
		if !validScopeIDs(v["37"]) {
			return nil, errors.New("missing_order_id")
		}
		return v, nil
	}
}

func (s *fillStream) next(order, date string) (orderFill, error) {
	for {
		v, err := s.report()
		if err != nil {
			return orderFill{}, err
		}
		if v["37"] != order {
			continue
		}
		// В копии ссылка может отсутствовать только в части сообщений.
		if s.dropCopy && s.last.status != "" && v["150"] == "F" {
			if v["11"] == "N/A" {
				v["11"] = s.last.clientRef
			} else if s.last.clientRef == "N/A" {
				s.last.clientRef = v["11"]
			}
		}
		fill, err := s.checkFill(v, date)
		if err != nil {
			return orderFill{}, err
		}
		s.last = fill
		if v["150"] == "0" {
			continue
		}
		return fill, nil
	}
}

func (s *fillStream) checkFill(v map[string]string, date string) (orderFill, error) {
	var fill orderFill
	if (v["150"] != "F" && v["150"] != "4" && v["150"] != "0") || v["9580"] != "" || (v["423"] != "" && v["423"] != "2") || (v["167"] != "" && v["167"] != "FXSPOT") {
		return fill, errors.New("unsupported_order_event")
	}
	// Для сравнения нужен явный календарный день сделки. SendingTime может
	// относиться к другой дате, особенно при повторной доставке.
	if (v["150"] == "F" && v["75"] == "" && v["9173"] == "") || v["75"] != "" && v["75"] != date || v["9173"] != "" && v["9173"] != date {
		return fill, errors.New("trade_date_mismatch_or_missing")
	}
	if !validScopeIDs(v["11"]) || !validScopeIDs(v["party/1"], v["1"], v["336"], v["55"]) || (v["54"] != "1" && v["54"] != "2") {
		return fill, errors.New("missing_order_scope")
	}
	// Для сверки отдельной заявки роль клиента может отсутствовать.
	if client, present := v["party/3"]; present && !validScopeIDs(client) {
		return fill, errors.New("missing_order_scope")
	}
	stamp, ok := parseMFIXTime(v["60"])
	if !ok {
		return fill, errors.New("invalid_execution_time")
	}
	if v["9412"] != "" {
		us, err := strconv.ParseUint(v["9412"], 10, 32)
		if err != nil || us >= 1000000 {
			return fill, errors.New("invalid_execution_time")
		}
		stamp = stamp.Add(time.Duration(us) * time.Microsecond)
	}
	local := stamp.In(moscowZone)
	if local.Format("20060102") != date {
		return fill, errors.New("execution_date_mismatch")
	}
	total, tOK := fillDecimal(v["38"])
	cum, cOK := fillDecimal(v["14"])
	leaves, lOK := fillDecimal(v["151"])
	if !tOK || !cOK || !lOK || total.Sign() == 0 {
		return fill, errors.New("invalid_fill_amount")
	}
	scope := orderScope{account: v["1"], clientRef: v["11"], firm: v["party/1"], client: v["party/3"], board: v["336"], symbol: v["55"], side: v["54"], total: total.RatString()}
	if s.bounded || v["40"] == "2" || v["44"] != "" {
		if v["150"] == "4" && v["44"] == "" && v["40"] != "1" {
			scope.limit = s.last.limit
		} else {
			limit, ok := fillDecimal(v["44"])
			if !ok || limit.Sign() == 0 || v["40"] != "2" {
				return fill, errors.New("invalid_limit")
			}
			scope.limit = limit.RatString()
		}
	} else if v["40"] == "" {
		scope.limit = s.last.limit
	}
	if !total.IsInt() || !cum.IsInt() || !leaves.IsInt() {
		return fill, errors.New("fractional_lots")
	}
	fill = orderFill{orderScope: scope, cumulative: cum.RatString(), leaves: leaves.RatString(), status: v["39"], executed: stamp}
	priorScope := s.last.orderScope
	if v["150"] == "0" {
		if s.last.status != "" || fill.status != "0" || cum.Sign() != 0 || leaves.Cmp(total) != 0 || v["32"] != "" && v["32"] != "0" {
			return fill, errors.New("invalid_new_order")
		}
		return fill, nil
	}
	if v["150"] == "4" {
		// В ответе на отмену ClOrdID может принадлежать запросу снятия.
		if original, present := v["41"]; present && !(s.dropCopy && original == "N/A") && (!validScopeIDs(original) || original != priorScope.clientRef) {
			return fill, errors.New("inconsistent_original_reference")
		}
		priorScope.clientRef = scope.clientRef
		if (s.last.status != "1" && s.last.status != "0") || priorScope != scope || fill.status != "4" || fill.leaves != "0" || fill.cumulative != s.last.cumulative || stamp.Before(s.last.executed) {
			return fill, errors.New("inconsistent_partial_cancel")
		}
		if v["32"] != "" {
			qty, ok := fillDecimal(v["32"])
			if !ok || qty.Sign() != 0 {
				return fill, errors.New("inconsistent_partial_cancel")
			}
		}
		return fill, nil
	}
	qty, qOK := fillDecimal(v["32"])
	price, pOK := fillDecimal(v["31"])
	if !qOK || !pOK || qty.Sign() == 0 || price.Sign() == 0 {
		return fill, errors.New("invalid_fill_amount")
	}
	if scope.limit != "" {
		limit, _ := new(big.Rat).SetString(scope.limit)
		if scope.side == "1" && price.Cmp(limit) > 0 || scope.side == "2" && price.Cmp(limit) < 0 {
			return fill, errors.New("price_outside_limit")
		}
	}
	previous := new(big.Rat)
	if s.last.status != "" {
		if stamp.Before(s.last.executed) {
			return fill, errors.New("execution_time_regressed")
		}
		previous.SetString(s.last.cumulative)
		if (s.last.status != "1" && s.last.status != "0") || priorScope != scope {
			return fill, errors.New("order_changed")
		}
	}
	if previous.Add(previous, qty).Cmp(cum) != 0 || new(big.Rat).Add(cum, leaves).Cmp(total) != 0 {
		return fill, errors.New("inconsistent_fill_quantity")
	}
	status := "1"
	if leaves.Sign() == 0 {
		status = "2"
	}
	if v["39"] != status {
		return fill, errors.New("inconsistent_order_status")
	}
	fill.price, fill.qty = price.RatString(), qty.RatString()
	fill.currency, fill.settlementCurrency, fill.settlementDate = v["15"], v["6029"], v["64"]
	if fill.settlementDate != "" {
		if _, err := time.Parse("20060102", fill.settlementDate); err != nil {
			return fill, errors.New("invalid_settlement_date")
		}
	}
	return fill, s.checkExecutionID(v, local)
}

func (s *fillStream) checkExecutionID(v map[string]string, local time.Time) error {
	parts := strings.Split(v["17"], "|")
	side := "B"
	if v["54"] == "2" {
		side = "S"
	}
	if len(parts) != 3 || !valid(parts[0]) || parts[1] != side || parts[2] != local.Format("150405") {
		return errors.New("invalid_execution_id")
	}
	if _, err := strconv.ParseUint(parts[0], 10, 64); err != nil || parts[0][0] == '0' {
		return errors.New("invalid_execution_id")
	}
	if s.dropCopy {
		if parts[0] != v["37"] {
			return errors.New("wrong_copy_order_id")
		}
	} else {
		if s.tradeNumbers == nil {
			s.tradeNumbers = make(map[string]bool)
		}
		if s.tradeNumbers[parts[0]] {
			return errors.New("repeated_trade_number")
		}
		s.tradeNumbers[strings.Clone(parts[0])] = true
	}
	return nil
}

type fillResult struct {
	Outcome         string `json:"outcome"`
	Matched         int    `json:"matched_fills"`
	TradeDuplicates int    `json:"trade_duplicates"`
	CopyDuplicates  int    `json:"drop_copy_duplicates"`
}

func compareFills(trade, copyStream *fillStream, order, date string) (out fillResult) {
	for {
		a, ae := trade.next(order, date)
		b, be := copyStream.next(order, date)
		out.TradeDuplicates, out.CopyDuplicates = trade.duplicates, copyStream.duplicates
		// В Drop Copy пользовательский идентификатор может быть недоступен.
		if b.clientRef == "N/A" {
			b.clientRef = a.clientRef
		}
		switch {
		case ae != nil && ae != io.EOF:
			out.Outcome = "trade_" + ae.Error()
		case be != nil && be != io.EOF:
			out.Outcome = "drop_copy_" + be.Error()
		case ae == io.EOF && be == io.EOF:
			switch {
			case out.Matched == 0:
				out.Outcome = "no_fills"
			case trade.last.status == "4":
				out.Outcome = "matched_partial_cancel"
			case trade.last.status != "2":
				out.Outcome = "matching_partial_order"
			default:
				out.Outcome = "matched_filled_order"
			}
		case be == io.EOF && a.status == "4":
			out.Outcome = "missing_drop_copy_cancel"
		case ae == io.EOF && b.status == "4":
			out.Outcome = "missing_trade_cancel"
		case be == io.EOF:
			out.Outcome = "missing_drop_copy_fill"
		case ae == io.EOF:
			out.Outcome = "missing_trade_fill"
		case a != b:
			out.Outcome = "fill_mismatch"
		default:
			if a.status != "4" {
				// Уточняем отсутствующую ссылку только после совпадения исполнения.
				if copyStream.last.clientRef == "N/A" {
					copyStream.last.clientRef = a.clientRef
				}
				out.Matched++
			}
			continue
		}
		return
	}
}

func fillPeers(market string) (string, string) {
	switch market {
	case equity.name:
		return equity.peer, "MFIXDropCopyID"
	case currency.name:
		return currency.peer, "MFIXDropCopyCurrID"
	default:
		return "", ""
	}
}

func fillsCommand(args []string, w io.Writer) int {
	flags := flag.NewFlagSet("review-order-fills", flag.ContinueOnError)
	market := flags.String("market", "", "equity или currency, ASTS Developers")
	order := flags.String("order", "", "биржевой OrderID выбранной заявки")
	date := flags.String("date", "", "календарная дата исполнения YYYYMMDD")
	trade := flags.String("trade", "", "входящие FIX-кадры MFIX Trade")
	copyPath := flags.String("drop-copy", "", "входящие FIX-кадры MFIX Drop Copy")
	if flags.Parse(args) != nil || flags.NArg() != 0 || !validScopeIDs(*order) || *trade == "" || *copyPath == "" {
		return 2
	}
	if _, err := time.Parse("20060102", *date); err != nil {
		return 2
	}
	tradePeer, copyPeer := fillPeers(*market)
	if tradePeer == "" {
		return 2
	}
	t, err := os.Open(*trade)
	if err != nil {
		fmt.Fprintln(w, `{"outcome":"trade_input_unavailable"}`)
		return 1
	}
	defer t.Close()
	d, err := os.Open(*copyPath)
	if err != nil {
		fmt.Fprintln(w, `{"outcome":"drop_copy_input_unavailable"}`)
		return 1
	}
	defer d.Close()
	out := compareFills(&fillStream{reader: bufio.NewReader(t), peer: tradePeer}, &fillStream{reader: bufio.NewReader(d), peer: copyPeer, dropCopy: true}, *order, *date)
	if json.NewEncoder(w).Encode(out) != nil || (out.Outcome != "matched_filled_order" && out.Outcome != "matched_partial_cancel") {
		return 1
	}
	return 0
}
