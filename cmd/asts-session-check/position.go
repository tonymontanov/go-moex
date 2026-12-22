package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"math/big"
	"os"
	"strings"
	"time"
)

// Снимки задают один расчётный разрез. Объём позиции в штуках или базовой
// валюте, деньги в валюте котировки до комиссий. Номера относятся к последнему
// уже учтённому сообщению каждого из двух независимых каналов.
type positionScope struct {
	TradeRecipient string `json:"trade_recipient"`
	CopyRecipient  string `json:"copy_recipient"`
	Market         string `json:"market"`
	Firm           string `json:"firm"`
	Account        string `json:"account"`
	Client         string `json:"client"`
	Board          string `json:"board"`
	Symbol         string `json:"symbol"`
	Date           string `json:"date"`
	Settlement     string `json:"settlement"`
	Unit           string `json:"unit"`
	Quote          string `json:"quote"`
	Lot            string `json:"lot"`
}

type workingOrder struct {
	Limit string `json:"limit"`
	Side  string `json:"side"`
	Total string `json:"total"`
	Cum   string `json:"cum"`
	Ref   string `json:"ref"`
}

type positionSnapshot struct {
	positionScope
	AsOf     time.Time               `json:"as_of"`
	TradeSeq int64                   `json:"trade_seq"`
	CopySeq  int64                   `json:"copy_seq"`
	Units    string                  `json:"units"`
	Cash     string                  `json:"gross_cash"`
	Orders   map[string]workingOrder `json:"open_orders"`
}

func signedAmount(value string) (*big.Rat, bool) {
	n, ok := fillDecimal(strings.TrimPrefix(value, "-"))
	if ok && strings.HasPrefix(value, "-") {
		n.Neg(n)
	}
	return n, ok
}

func (p positionSnapshot) baseline() (map[string]orderFill, error) {
	open := make(map[string]orderFill)
	refs := make(map[string]bool, len(p.Orders))
	for id, o := range p.Orders {
		if refs[o.Ref] || o.Ref == "N/A" {
			return nil, errors.New("ambiguous_request_reference")
		}
		refs[o.Ref] = true
		limit, lok := fillDecimal(o.Limit)
		total, tok := fillDecimal(o.Total)
		cum, cok := fillDecimal(o.Cum)
		if !lok || limit.Sign() == 0 || !validScopeIDs(id, o.Ref) || (o.Side != "1" && o.Side != "2") || !tok || !cok || !total.IsInt() || !cum.IsInt() || total.Cmp(cum) <= 0 {
			return nil, errors.New("invalid_open_order")
		}
		status := "1"
		if cum.Sign() == 0 {
			status = "0"
		}
		open[id] = orderFill{orderScope: orderScope{limit: limit.RatString(), account: p.Account, firm: p.Firm, client: p.Client, board: p.Board, symbol: p.Symbol, side: o.Side, total: total.RatString(), clientRef: o.Ref}, status: status, cumulative: cum.RatString(), leaves: new(big.Rat).Sub(total, cum).RatString()}
	}
	return open, nil
}

// encoding/json при повторе ключа сохраняет последнее значение. До
// декодирования в map проверяем единственность полей и номеров заявок.
// Снимок содержит только три уровня объектов, без массивов.
func uniquePositionFields(d *json.Decoder, depth int) bool {
	if depth > 2 {
		return false
	}
	seen := make(map[string]bool)
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || seen[name] || depth != 1 && strings.ToLower(name) != name {
			return false
		}
		seen[name] = true
		v, err := d.Token()
		if err != nil || v == nil {
			return false
		}
		if delim, ok := v.(json.Delim); ok {
			if delim != '{' || !uniquePositionFields(d, depth+1) {
				return false
			}
		}
	}
	end, err := d.Token()
	return err == nil && end == json.Delim('}')
}

func readPosition(path string) (positionSnapshot, error) {
	var p positionSnapshot
	f, err := os.Open(path)
	if err != nil {
		return p, err
	}
	defer f.Close()
	p.TradeSeq, p.CopySeq = -1, -1
	var raw json.RawMessage
	input := json.NewDecoder(f)
	if input.Decode(&raw) != nil || input.Decode(new(any)) != io.EOF {
		return p, errors.New("invalid_snapshot")
	}
	tokens := json.NewDecoder(bytes.NewReader(raw))
	first, err := tokens.Token()
	if err != nil || first != json.Delim('{') || !uniquePositionFields(tokens, 0) {
		return p, errors.New("invalid_snapshot")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&p) != nil || p.Orders == nil || p.AsOf.IsZero() || p.TradeSeq < 0 || p.CopySeq < 0 || p.TradeSeq > 2147483647 || p.CopySeq > 2147483647 {
		return p, errors.New("invalid_snapshot")
	}
	return p, nil
}

type positionResult struct {
	Replacements   int    `json:"replacements,omitempty"`
	ReplaceRejects int    `json:"replace_rejects,omitempty"`
	Outcome        string `json:"outcome"`
	Fills          int    `json:"matched_fills"`
	Orders         int    `json:"orders_with_events"`
	Open           int    `json:"open_orders"`
}

type orderEvent struct {
	id, status, cumulative string
}

type positionReview struct {
	before, after    positionSnapshot
	events           map[orderEvent]orderFill
	lot, units, cash *big.Rat
	result           positionResult
}

func (r *positionReview) apply(id string, fill orderFill, copySide bool) error {
	key := orderEvent{strings.Clone(id), fill.status, fill.cumulative}
	original, exists := r.events[key]
	if !copySide {
		if exists {
			return errors.New("duplicate_event")
		}
		r.events[key] = fill
		return nil
	}
	if !exists {
		return errors.New("missing_trade_event")
	}
	if original != fill {
		return errors.New("event_mismatch")
	}
	delete(r.events, key)
	if fill.previousID != "" {
		r.result.Replacements++
	}
	if fill.status == "4" || fill.status == "0" {
		return nil
	}
	qty, _ := new(big.Rat).SetString(fill.qty)
	px, _ := new(big.Rat).SetString(fill.price)
	if !qty.IsInt() {
		return errors.New("fractional_lots")
	}
	delta := qty.Mul(qty, r.lot)
	if fill.side == "2" {
		delta.Neg(delta)
	}
	r.units.Add(r.units, delta)
	r.cash.Sub(r.cash, delta.Mul(delta, px))
	r.result.Fills++
	return nil
}

func (r *positionReview) scan(input io.Reader, copySide bool) error {
	p := r.before
	tradePeer, dcPeer := fillPeers(p.Market)
	start, end, peer := p.TradeSeq, r.after.TradeSeq, tradePeer
	if copySide {
		start, end, peer = p.CopySeq, r.after.CopySeq, dcPeer
	}
	recipient := p.TradeRecipient
	if copySide {
		recipient = p.CopyRecipient
	}
	stream := fillStream{bounded: true, recipient: recipient, startTime: p.AsOf, endTime: r.after.AsOf, reader: bufio.NewReader(input), peer: peer, dropCopy: copySide}
	stream.previous.seq = start
	states, err := p.baseline()
	if err != nil {
		return err
	}
	changed := make(map[string]bool)
	retired := make(map[string]bool)
	usedRefs := make(map[string]bool)
	for _, order := range states {
		usedRefs[order.clientRef] = true
	}
	for {
		v, err := stream.report()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		id := v["37"]
		prior, known := states[id]
		if retired[id] {
			return errors.New("retired_order_id")
		}
		if stream.previous.kind == "9" {
			// Отказ не доказывает снятие остатка. Для изменения позиции
			// нужен отдельный Execution Report и его копия.
			if !known || (prior.status != "0" && prior.status != "1") ||
				v["434"] != "2" || v["39"] != "8" || v["150"] != "" || v["84"] != "" || v["9945"] != "" || v["32"] != "" ||
				(v["55"] != "" && v["55"] != p.Symbol) || (v["336"] != "" && v["336"] != p.Board) ||
				(v["party/1"] != "" && v["party/1"] != p.Firm) || (v["party/3"] != "" && v["party/3"] != p.Client) ||
				!validScopeIDs(v["11"]) || v["11"] == "N/A" || v["11"] == prior.clientRef ||
				usedRefs[v["11"]] || (v["41"] != "" && v["41"] != prior.clientRef) ||
				v["1"] != "" && v["1"] != p.Account {
				return errors.New("unverified_replace_reject")
			}
			usedRefs[v["11"]] = true
			r.result.ReplaceRejects++
			continue
		}
		oldID := v["9945"]
		previous, linked := states[oldID]
		if v["150"] != "5" && oldID != "" || v["18181"] != "" && v["18181"] != "0" {
			return errors.New("unsupported_order_event")
		}
		if !validScopeIDs(v["1"], v["55"], v["336"], v["party/1"]) {
			return errors.New("unscoped_report")
		}
		sameAccountAndInstrument := v["1"] == p.Account && v["party/1"] == p.Firm && v["55"] == p.Symbol && v["336"] == p.Board
		if sameAccountAndInstrument && !validScopeIDs(v["party/3"]) {
			return errors.New("unscoped_report")
		}
		if !sameAccountAndInstrument || v["party/3"] != p.Client {
			if known || linked {
				return errors.New("order_scope_changed")
			}
			continue
		}
		if (v["150"] == "F" || v["64"] != "") && v["64"] != p.Settlement || (v["150"] == "F" || v["6029"] != "") && v["6029"] != p.Quote {
			return errors.New("settlement_mismatch")
		}
		if v["15"] != "" && v["15"] != p.Quote {
			return errors.New("currency_mismatch")
		}
		if copySide && v["11"] == "N/A" && known && v["150"] != "4" {
			v["11"] = prior.clientRef
		}
		if v["150"] == "5" {
			if !linked || known || previous.status != "0" || previous.side != v["54"] ||
				previous.cumulative != "0" || v["40"] != "2" || (!copySide && usedRefs[v["11"]]) ||
				!copySide && (v["41"] != previous.clientRef || v["11"] == "N/A" || v["11"] == previous.clientRef) ||
				copySide && v["41"] != "" && v["41"] != "N/A" && v["41"] != previous.clientRef {
				return errors.New("unverified_replacement")
			}
			// Проверяем новый номер как активную заявку без сделок.
			v["150"] = "0"
		}
		stream.last = prior
		fill, err := stream.checkFill(v, p.Date)
		if err != nil {
			return err
		}
		if !fill.executed.After(p.AsOf) || fill.executed.After(r.after.AsOf) || fill.executed.Before(prior.executed) {
			return errors.New("event_outside_interval")
		}
		if oldID != "" {
			if fill.executed.Before(previous.executed) {
				return errors.New("replacement_time_regressed")
			}
			fill.previousID = oldID
			retired[oldID] = true
			delete(states, oldID)
		}
		if copySide && fill.clientRef == "N/A" {
			fill.clientRef = r.events[orderEvent{id, fill.status, fill.cumulative}].clientRef
		}
		if err = r.apply(id, fill, copySide); err != nil {
			return err
		}
		// Биржа может вернуть ссылку самой заявки при снятии.
		// Отдельный запрос отмены занимает собственный ClOrdID.
		cancelRequest := fill.status == "4" && fill.clientRef != prior.clientRef && fill.clientRef != "N/A"
		// Первым отчётом по новому номеру бывает сразу исполнение.
		if !copySide && (!known || cancelRequest) {
			if usedRefs[fill.clientRef] || fill.clientRef == "N/A" {
				return errors.New("ambiguous_request_reference")
			}
			usedRefs[fill.clientRef] = true
		}
		states[strings.Clone(id)] = fill
		changed[strings.Clone(id)] = true
	}
	if stream.previous.seq != end {
		return errors.New("incomplete_interval")
	}
	if !copySide {
		r.result.Orders = len(changed)
	}
	expected, err := r.after.baseline()
	if err != nil {
		return err
	}
	for id, last := range states {
		if last.status == "2" || last.status == "4" {
			continue
		}
		want, ok := expected[id]
		if copySide && last.clientRef == "N/A" {
			last.clientRef = want.clientRef
		}
		if !ok || last.orderScope != want.orderScope || last.cumulative != want.cumulative {
			return errors.New("open_order_mismatch")
		}
		delete(expected, id)
	}
	if len(expected) != 0 {
		return errors.New("missing_open_order")
	}
	return nil
}

func (r *positionReview) compare(trade, dc io.Reader) string {
	p, q := r.before, r.after
	if p.positionScope != q.positionScope || !p.AsOf.Before(q.AsOf) || p.AsOf.In(moscowZone).Format("20060102") != p.Date || q.AsOf.In(moscowZone).Format("20060102") != p.Date {
		return "snapshot_scope_or_time_mismatch"
	}
	peer, _ := fillPeers(p.Market)
	if peer == "" || !validScopeIDs(p.TradeRecipient, p.CopyRecipient, p.Account, p.Client, p.Firm, p.Symbol, p.Board, p.Unit, p.Quote) ||
		p.Unit == p.Quote || (p.Market == equity.name && p.Symbol != p.Unit) {
		return "invalid_scope"
	}
	if p.Market == currency.name && (len(p.Unit) != 3 || len(p.Quote) != 3 || !strings.HasPrefix(p.Symbol, p.Unit+p.Quote)) {
		return "invalid_currency_pair"
	}
	if _, err := time.Parse("20060102", p.Settlement); err != nil || p.Settlement < p.Date {
		return "invalid_settlement"
	}
	lot, lok := fillDecimal(p.Lot)
	units, uok := signedAmount(p.Units)
	cash, cok := signedAmount(p.Cash)
	endUnits, eok := signedAmount(q.Units)
	endCash, fok := signedAmount(q.Cash)
	if !lok || !lot.IsInt() || lot.Sign() == 0 || !uok || !cok || !eok || !fok {
		return "invalid_balances"
	}
	if p.TradeSeq >= q.TradeSeq || p.CopySeq >= q.CopySeq {
		return "empty_interval"
	}
	r.lot, r.units, r.cash = lot, units, cash
	r.events = make(map[orderEvent]orderFill)
	if err := r.scan(trade, false); err != nil {
		return "trade_" + err.Error()
	}
	if err := r.scan(dc, true); err != nil {
		return "drop_copy_" + err.Error()
	}
	if len(r.events) != 0 {
		return "missing_drop_copy_event"
	}
	if units.Cmp(endUnits) != 0 {
		return "position_mismatch"
	}
	if cash.Cmp(endCash) != 0 {
		return "gross_cash_mismatch"
	}
	r.result.Open = len(q.Orders)
	return "matched_position"
}

func positionCommand(args []string, w io.Writer) int {
	flags := flag.NewFlagSet("review-position", flag.ContinueOnError)
	before := flags.String("before", "", "начальный снимок JSON")
	after := flags.String("after", "", "конечный снимок JSON")
	trade := flags.String("trade", "", "запись MFIX Trade")
	dc := flags.String("drop-copy", "", "запись MFIX Drop Copy")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *before == "" || *after == "" || *trade == "" || *dc == "" {
		return 2
	}
	a, ae := readPosition(*before)
	b, be := readPosition(*after)
	r := positionReview{before: a, after: b}
	t, te := os.Open(*trade)
	if te == nil {
		defer t.Close()
	}
	d, de := os.Open(*dc)
	if de == nil {
		defer d.Close()
	}
	switch {
	case ae != nil || be != nil:
		r.result.Outcome = "invalid_snapshot"
	case te != nil || de != nil:
		r.result.Outcome = "input_unavailable"
	default:
		r.result.Outcome = r.compare(t, d)
	}
	if json.NewEncoder(w).Encode(r.result) != nil || r.result.Outcome != "matched_position" {
		return 1
	}
	return 0
}
