package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/tonymontanov/go-moex/forts"
	"github.com/tonymontanov/go-moex/forts/plaza"
	"github.com/tonymontanov/go-moex/internal/simba"
)

// Сравнение тестовых полигонов. Не является разрешением на торговлю.
type candidate struct {
	View                                       *forts.SIMBAView `json:",omitempty"`
	PrefixPackets                              int              `json:",omitempty"`
	low, high                                  int64
	Terms                                      *surveyTerms `json:",omitempty"`
	ID                                         int32
	Symbol, Alt, Status                        string
	MarginBuy, MarginSell, Tick                int64
	Definitions                                [2]int
	DefinitionNS                               [2]uint64 // время приёма последнего определения отдельно по каждой линии
	DefinitionSentNS                           [2]uint64
	Quotes, Executions                         int
	LastQuoteNS                                uint64
	LastQuoteSeq                               uint32
	QuoteAtTransactionEnd                      bool
	Bid, Ask, BidSize, AskSize                 int64
	Snapshots                                  [2]int
	Result                                     string
	Watermark                                  uint32
	BookBid, BookAsk, BookBidSize, BookAskSize int64
	BookTimeNS                                 uint64
}
type surveyReport struct {
	info                              *forts.SIMBAClient
	reference                         *plaza.FuturesDirectory
	definitionAge                     time.Duration
	inc                               map[uint32][]byte
	seen                              map[uint32]byte
	snaps                             [2]map[int32]fragmentSet
	Stand                             string
	Session                           uint32
	First, Last                       uint32
	A, B, Missing, Repaired, Inverted int
	EndNS, CheckedNS                  uint64
	Instruments                       map[int32]*candidate
}
type fragmentSet struct {
	session        uint32
	id             int32
	rpt            uint32
	parts          [][]byte
	seq, watermark uint32
}

func survey(args []string) error { return surveyTo(args, os.Stdout) }

func surveyTo(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("survey", flag.ContinueOnError)
	stand := fs.String("stand", "", "t0 или t1")
	path := fs.String("frames", "", "публичная запись")
	prefix := fs.String("prefix", "", "отдельное подтверждение начала окна с правой границей")
	proof := fs.String("proof", "", "каталог результатов simba-stream")
	refPath := fs.String("refdata", "", "публичный JSON-снимок plaza-feerate -directory")
	maxAge := fs.Duration("definition-max-age", defaultDefinitionAge, "предельный возраст определений A/B на конец записи")
	if err := fs.Parse(args); err != nil {
		return err
	}
	base, ok := map[string]byte{"t0": 100, "t1": 81}[*stand]
	if !ok || fs.NArg() != 0 {
		return errors.New("нужен тестовый контур")
	}
	if *maxAge <= 0 {
		return errors.New("нужен положительный срок актуальности справочника")
	}
	report := surveyReport{Stand: *stand, Instruments: map[int32]*candidate{}, definitionAge: *maxAge}
	if *refPath != "" {
		data, err := os.ReadFile(*refPath)
		if err != nil {
			return err
		}
		report.reference = new(plaza.FuturesDirectory)
		if err = json.Unmarshal(data, report.reference); err != nil {
			return fmt.Errorf("REFDATA: %w", err)
		}
	}
	f, err := os.Open(*path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	if err := report.scan(r, base); err != nil {
		return err
	}
	inc, snaps := report.inc, report.snaps
	le := binary.LittleEndian
	if *proof != "" {
		paths, err := filepath.Glob(filepath.Join(*proof, "*", "*", "verified-at"))
		if err != nil {
			return err
		}
		proofs := make(map[uint32][2][]byte)
		for _, path := range paths {
			dir := filepath.Dir(path)
			a, e := os.ReadFile(filepath.Join(dir, "primary.packet"))
			if e != nil {
				return e
			}
			b, e := os.ReadFile(filepath.Join(dir, "secondary.packet"))
			if e != nil || len(a) < 28 || !bytes.Equal(a, b) {
				return errors.New("расхождение Replay")
			}
			n := le.Uint32(a)
			sid, _, e := orderLogIdentity(a, n)
			if e != nil || sid != report.Session || inc[n] != nil || proofs[n][0] != nil || n < report.First || n > report.Last || filepath.Base(dir) != fmt.Sprint(n) {
				return errors.New("чужое подтверждение")
			}
			stamp, e := os.ReadFile(path)
			if e != nil {
				return e
			}
			verified, e := time.Parse(time.RFC3339Nano, string(bytes.TrimSpace(stamp)))
			if e != nil || verified.After(time.Now()) || verified.UnixNano() < int64(le.Uint64(a[8:])) {
				return errors.New("время Replay")
			}
			proofs[n] = [2][]byte{a, b}
		}
		if err := report.verifyProofs(proofs); err != nil {
			return err
		}
	}
	// Пересчитываем котировки по единому порядку после восстановления.
	for n := report.First; n <= report.Last; n++ {
		raw := inc[n]
		if raw == nil {
			continue
		}
		p, err := simba.ParsePacket(raw, simba.SchemaVersion10)
		if err != nil {
			return err
		}
		h := p.Header()
		for {
			m, ok, e := p.Next()
			if e != nil {
				return e
			}
			if !ok {
				break
			}

			if v, ok := m.OrderExecution(); ok {
				report.get(v.SecurityID).Executions++
			}
			if prices, ok := m.BestPrices(); ok {
				for i := 0; i < prices.Len(); i++ {
					v := prices.Entry(i)
					report.get(v.SecurityID).observeQuote(v, n, h.SendingTime)
				}
			}

		}
	}
	var recovered map[uint32][]byte
	if *prefix != "" {
		recovered, err = report.loadPrefix(*prefix)
		if err != nil {
			return err
		}
	}
	for id, c := range report.Instruments {
		if c.Definitions[0] == 0 || c.Definitions[1] == 0 {
			delete(report.Instruments, id)
			continue
		}
		if !c.agreeTerms() {
			continue
		}
		a, b := snaps[0][id], snaps[1][id]
		if len(a.parts) == 0 || len(b.parts) == 0 {
			c.Result = "snapshot_incomplete"
			continue
		}
		if len(a.parts) != len(b.parts) {
			c.Result = "snapshot_mismatch"
			continue
		}
		same := true
		for i := range a.parts {
			if !bytes.Equal(a.parts[i], b.parts[i]) {
				same = false
			}
		}
		if !same {
			c.Result = "snapshot_mismatch"
			continue
		}
		c.Watermark = a.watermark
		window := inc
		if recovered != nil && a.watermark < report.First && recovered[a.watermark] != nil {
			c.PrefixPackets = int(report.First - a.watermark)
			window = recovered
		}
		at := time.Unix(0, int64(report.EndNS))
		c.Result = checkBookAt(c, a, window, report.Last, at)
		if c.View != nil {
			c.View.SIMBAPhaseView = report.info.Phase(c.View.Session, id, at)
		}
	}
	report.CheckedNS = uint64(time.Now().UnixNano())
	return json.NewEncoder(out).Encode(report)
}

// Only complete gaps bounded by original UDP packets may be inserted.
// Stage all pairs before mutating the archive used by the quote oracle.
func (report *surveyReport) verifyProofs(proofs map[uint32][2][]byte) error {
	for n := report.First + 1; n < report.Last; {
		if proofs[n][0] == nil {
			n++
			continue
		}
		left := n - 1
		var pair [2][][]byte
		for n < report.Last && proofs[n][0] != nil {
			for i, raw := range proofs[n] {
				pair[i] = append(pair[i], raw)
			}
			n++
		}
		if err := forts.VerifySIMBAInterior(report.Session, report.inc[left], report.inc[n], nil, pair); err != nil {
			return err
		}
	}
	for n, pair := range proofs {
		report.inc[n] = pair[0]
	}
	report.Repaired += len(proofs)
	return nil
}

func (c *candidate) observeQuote(v simba.BestPricesEntry, seq uint32, sent uint64) {
	// Новая запись относится только к этому инструменту. Односторонняя
	// котировка отзывает прежнюю цену, счётчик сохраняет историю.
	c.LastQuoteSeq, c.LastQuoteNS = 0, 0
	c.Bid, c.Ask, c.BidSize, c.AskSize = 0, 0, 0, 0
	c.QuoteAtTransactionEnd = false
	if v.MktBidPx > 0 && v.MktOfferPx > v.MktBidPx && v.MktOfferPx != simba.NullDecimalMantissa && v.MktBidSize > 0 && v.MktOfferSize > 0 {
		c.Quotes++
		c.LastQuoteNS = sent
		c.LastQuoteSeq = seq
		c.Bid, c.Ask, c.BidSize, c.AskSize = v.MktBidPx, v.MktOfferPx, v.MktBidSize, v.MktOfferSize
	}
}

func checkBook(c *candidate, s fragmentSet, inc map[uint32][]byte, last uint32) string {
	return checkBookAt(c, s, inc, last, time.Unix(0, math.MaxInt64))
}

func checkBookAt(c *candidate, s fragmentSet, inc map[uint32][]byte, last uint32, at time.Time) (result string) {
	if len(s.parts) == 0 || inc[s.watermark] == nil || s.watermark >= last {
		return "outside_window"
	}
	if len(inc[s.watermark]) < 16 || len(s.parts[0]) < 16 || inc[s.watermark][6]&1 == 0 || binary.LittleEndian.Uint64(inc[s.watermark][8:]) > binary.LittleEndian.Uint64(s.parts[0][8:]) {
		return "invalid_boundary"
	}
	client := forts.NewSIMBAClient(forts.SIMBAClientConfig{Offline: true})
	client.Subscribe(c.ID)
	defer func() {
		client.EndOfInput()
		view := client.Snapshot(c.ID, at)
		if view.Valid && (view.Packet != last || result == "incomplete") {
			view.Valid = false
			view.Reason = result
			view.HasBid, view.HasAsk = false, false
			view.Bid, view.Ask, view.BidSize, view.AskSize = 0, 0, 0, 0
		}
		c.View = &view
		c.BookTimeNS = view.TransactionTime
	}()
	for _, p := range s.parts {
		if err := client.HandlePacket(forts.SIMBAPacket{Channel: forts.SIMBAOrdersSnapshot, Line: 'A', Data: p}); err != nil {
			return "incomplete"
		}
	}
	var previous uint64
	complete := true
	// BestPrices может опережать обновления той же транзакции.
	for n := s.watermark + 1; n <= last; n++ {
		p := inc[n]
		if p == nil {
			return "gap"
		}
		if len(p) < 28 {
			return "short_packet"
		}
		// The survey supplies a contiguous archive, never asynchronous
		// gap recovery. Do not enqueue a misnumbered packet.
		if client.Snapshot(c.ID, at).Packet != n-1 || simba.PacketHeaderSeq(p) != n {
			return "incomplete"
		}
		tx := binary.LittleEndian.Uint64(p[16:])
		if len(p) == 36 && binary.LittleEndian.Uint16(p[30:]) == 1 {
			if err := client.HandlePacket(forts.SIMBAPacket{Channel: forts.SIMBAOrderLog, Line: 'A', Data: p}); err != nil {
				return "incomplete"
			}
			continue
		}
		if !complete && tx != previous {
			return "fragment_time_mismatch"
		}
		previous = tx
		complete = p[6]&1 != 0
		if tx == 0 {
			return "missing_transaction_time"
		}
		if tx > binary.LittleEndian.Uint64(p[8:]) {
			return "clock_inversion"
		}
		if err := client.HandlePacket(forts.SIMBAPacket{Channel: forts.SIMBAOrderLog, Line: 'A', Data: p}); err != nil {
			return "incomplete"
		}
		if n >= c.LastQuoteSeq && complete && c.LastQuoteSeq > s.watermark && binary.LittleEndian.Uint64(inc[c.LastQuoteSeq][16:]) == tx && transactionEnd(p) {
			v := client.Snapshot(c.ID, at)
			c.QuoteAtTransactionEnd = v.Valid && v.HasBid && v.HasAsk && v.Bid == c.Bid && v.Ask == c.Ask && v.BidSize == c.BidSize && v.AskSize == c.AskSize
		}
	}
	st := client.Stats()
	view := client.Snapshot(c.ID, at)
	if !view.Valid || view.Packet != last || view.Watermark != s.watermark || st.Resyncs+st.UnknownOrders+st.DuplicateUpdates+st.EmptyBooks+st.SequenceResets+st.ParseErrors+st.BufferOverflows != 0 || !complete {
		return "incomplete"
	}
	bid, bq, bok := view.Bid, view.BidSize, view.HasBid
	ask, aq, aok := view.Ask, view.AskSize, view.HasAsk
	if !bok || !aok || bid <= 0 || ask <= bid || bq <= 0 || aq <= 0 {
		return "no_two_sides"
	}
	c.BookBid, c.BookAsk, c.BookBidSize, c.BookAskSize = bid, ask, bq, aq
	if c.Quotes == 0 || c.LastQuoteSeq <= s.watermark {
		return "no_quote"
	}
	if !c.QuoteAtTransactionEnd {
		return "quote_mismatch"
	}
	if bid != c.Bid || ask != c.Ask || bq != c.BidSize || aq != c.AskSize {
		return "book_changed_since_quote"
	}
	return "matched"
}

// Конец фрагмента пакета и конец биржевой транзакции — разные признаки.
func transactionEnd(raw []byte) bool {
	p, err := simba.ParsePacket(raw, simba.SchemaVersion10)
	if err != nil || !p.Header().IsLastFragment() {
		return false
	}
	for {
		m, ok, err := p.Next()
		if err != nil || !ok {
			return false
		}
		if u, ok := m.OrderUpdate(); ok && u.MDFlags&mdFlagEndOfTransaction != 0 {
			return true
		}
		if e, ok := m.OrderExecution(); ok && e.MDFlags&mdFlagEndOfTransaction != 0 {
			return true
		}
	}
}

func (report *surveyReport) get(id int32) *candidate {
	if report.Instruments[id] == nil {
		report.Instruments[id] = &candidate{ID: id}
	}
	return report.Instruments[id]
}
func (report *surveyReport) scan(r io.Reader, base byte) error {
	report.info = forts.NewSIMBAClient(forts.SIMBAClientConfig{Offline: true})
	var infoPackets []forts.SIMBAPacket
	report.inc = map[uint32][]byte{}
	report.seen = map[uint32]byte{}
	report.snaps = [2]map[int32]fragmentSet{{}, {}}
	inc, seen, snaps := report.inc, report.seen, report.snaps

	var pending [2]fragmentSet
	// До подтверждения сессии из ORDLOG или справочника держим полные
	// снимки отдельно. Сам снимок не определяет сессию архива.
	type earlySnapshot struct {
		leg byte
		set fragmentSet
	}
	var early []earlySnapshot

	le := binary.LittleEndian
	for total := 0; ; {
		var head [12]byte
		if _, err := io.ReadFull(r, head[:]); err == io.EOF {
			break
		} else if err != nil {
			return err
		}
		group, leg := head[0], head[1]-'A'
		size := int(le.Uint16(head[2:]))
		total += size + 12
		if group < base || group > base+3 || leg > 1 || total > 65<<20 || size < 24 {
			return errors.New("контур или размер архива")
		}
		raw := make([]byte, size)
		if _, err := io.ReadFull(r, raw); err != nil {
			return err
		}
		if le.Uint64(head[4:]) < report.EndNS {
			return errors.New("время приёма убывает")
		}
		report.EndNS = le.Uint64(head[4:])
		p, err := simba.ParsePacket(raw, simba.SchemaVersion10)
		if err != nil {
			return err
		}
		h := p.Header()
		seq := h.MsgSeqNum
		if group == base+2 || group == base+3 {
			if report.EndNS == 0 || report.EndNS > math.MaxInt64 {
				return errors.New("неверное время приёма справочника")
			}
			infoPackets = append(infoPackets, forts.SIMBAPacket{
				Channel: forts.SIMBAChannel(group - base), Line: head[1], Received: time.Unix(0, int64(report.EndNS)), Data: raw,
			})
		}
		if group == base {
			if prev := inc[seq]; prev != nil && !bytes.Equal(prev, raw) {
				return errors.New("расхождение UDP")
			}
			if seen[seq]&(1<<leg) != 0 {
				continue
			}
			seen[seq] |= 1 << leg
			if leg == 0 {
				report.A++
			} else {
				report.B++
			}
			if inc[seq] != nil {
				continue
			}
			inc[seq] = raw
			if report.First == 0 || seq < report.First {
				report.First = seq
			}
			if seq > report.Last {
				report.Last = seq
			}
			if ih, ok := p.Incremental(); ok {
				if ih.TransactTime > h.SendingTime {
					report.Inverted++
				}
				if ih.ExchangeTradingSessionID != simba.NullUint32 {
					if report.Session != 0 && report.Session != ih.ExchangeTradingSessionID {
						return errors.New("смена сессии")
					}
					report.Session = ih.ExchangeTradingSessionID
				}
			}
		}
		for {
			m, ok, err := p.Next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			if v, ok := m.SecurityDefinitionView(); ok && group == base+2 {
				c := report.get(v.SecurityID())
				if c.Symbol != "" && (c.Symbol != string(v.Symbol()) || c.Alt != string(v.SecurityAltID())) {
					return errors.New("смена инструмента")
				}
				if report.Session == 0 {
					report.Session = uint32(v.ExchangeTradingSessionID())
				}
				if v.ExchangeTradingSessionID() <= 0 || uint32(v.ExchangeTradingSessionID()) != report.Session {
					return errors.New("чужой справочник")
				}
				c.Symbol, c.Alt = string(v.Symbol()), string(v.SecurityAltID())
				c.Definitions[leg]++
				c.DefinitionNS[leg] = report.EndNS
				c.DefinitionSentNS[leg] = h.SendingTime
				c.low, c.high = v.LowLimitPx(), v.HighLimitPx()
				c.MarginBuy, c.MarginSell, c.Tick = v.InitialMarginOnBuy(), v.InitialMarginOnSell(), v.MinPriceIncrement()
			}
			if v, ok := m.Snapshot(); ok && group == base+1 {
				q := &pending[leg]
				if h.IsStartOfSnapshot() {
					*q = fragmentSet{session: v.ExchangeTradingSessionID, id: v.SecurityID, rpt: v.RptSeq, seq: seq - 1, watermark: v.LastMsgSeqNumProcessed}
				}
				if q.id != v.SecurityID || q.rpt != v.RptSeq || seq != q.seq+1 || v.LastMsgSeqNumProcessed != q.watermark || q.session == 0 || q.session == simba.NullUint32 || v.ExchangeTradingSessionID != q.session || report.Session != 0 && q.session != report.Session {
					*q = fragmentSet{}
					continue
				}
				q.seq = seq
				q.parts = append(q.parts, raw)
				if h.IsEndOfSnapshot() {
					if report.Session == 0 {
						early = append(early, earlySnapshot{leg, *q})
					} else {
						snaps[leg][v.SecurityID] = *q
						report.get(v.SecurityID).Snapshots[leg]++
					}
					*q = fragmentSet{}
				}
			}

		}
	}
	if report.First == 0 || report.Last-report.First > 500000 || report.Last == simba.NullUint32 {
		return errors.New("нет ограниченного диапазона")
	}
	// Во время клиринга обе линии могут передавать только heartbeat
	// и служебные сообщения. Сессия снимка не заменяет справочник.
	if report.Session == 0 {
		return errors.New("нет подтверждения сессии из определений или обновлений")
	}
	for i := len(early) - 1; i >= 0; i-- {
		item := early[i]
		set, leg := item.set, item.leg
		if set.session != report.Session {
			continue
		}
		report.get(set.id).Snapshots[leg]++
		if _, newer := snaps[leg][set.id]; !newer {
			snaps[leg][set.id] = set
		}
	}
	report.Missing = int(report.Last-report.First+1) - len(inc)
	age := report.definitionAge
	if age == 0 {
		age = defaultDefinitionAge
	}
	at := time.Unix(0, int64(report.EndNS))
	for id, c := range report.Instruments {
		if c.Definitions != [2]int{} {
			report.info.Subscribe(id)
		}
	}
	for _, packet := range infoPackets {
		if err := report.info.HandlePacket(packet); err != nil {
			return err
		}
	}
	for id, c := range report.Instruments {
		if c.Definitions != [2]int{} {
			c.confirmDefinition(report.info.Lookup(int32(report.Session), id, at, age, report.reference))
		}
	}
	return nil
}
