package forts

import (
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"path/filepath"
	"slices"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/internal/twime"
)

type TWIMEHistory struct {
	First, Next  uint64
	SystemEvents int
	Hashes       [][sha256.Size]byte
	proof        *historyProof
}
type historyProof struct {
	raw     twime.History
	addr    string
	login   [sha256.Size]byte
	account string
}

// ReadTWIMEHistory читает историю тестовой сессии по назначенному Unix-туннелю.
// На транзакционном порту запрашивает последние пять ответов, на Recovery
// весь доступный диапазон до 1000 ответов. Курсор задаётся до входа.
// Не влияет на состояние торгового клиента или его рабочий курсор.
func ReadTWIMEHistory(ctx context.Context, cfg moex.TWIMEConfig, expected uint64) (TWIMEHistory, error) {
	var tail bool
	switch cfg.Addr {
	case "spectra-t0.moex.com:59000", "spectra-t1.moex.com:9000":
		tail = true
	case "spectra-t0.moex.com:59001", "spectra-t1.moex.com:9001":
	default:
		return TWIMEHistory{}, errors.New("expected a SPECTRA test endpoint")
	}
	_, port, _ := net.SplitHostPort(cfg.Addr)
	if expected <= 1 || expected == twime.NullUint64 || !filepath.IsAbs(cfg.UnixSocket) || filepath.Base(cfg.UnixSocket) != port {
		return TWIMEHistory{}, errors.New("missing TWIME cursor or tunnel")
	}
	raw, err := twime.ReadHistory(ctx, twime.Config{Addr: cfg.Addr, Credentials: cfg.Credentials, Journal: cfg.Journal, KeepaliveInterval: cfg.KeepaliveInterval, DialTimeout: cfg.DialTimeout, EstablishTimeout: cfg.EstablishTimeout,
		Dialer: func(ctx context.Context, _ string) (net.Conn, error) {
			d := net.Dialer{Timeout: cfg.DialTimeout}
			return d.DialContext(ctx, "unix", cfg.UnixSocket)
		}}, expected, tail)
	if err != nil {
		return TWIMEHistory{}, err
	}
	result := TWIMEHistory{First: raw.First, Next: raw.Next, SystemEvents: raw.SystemEvents, Hashes: slices.Clone(raw.Hashes)}
	if cfg.Journal.Guarded() && cfg.Account != "" {
		result.proof = &historyProof{raw, cfg.Addr, sha256.Sum256([]byte(cfg.Credentials)), cfg.Account}
	}
	return result, nil
}

// RestoreTWIMEExecutions восстанавливает только отчёты и изменение позиции
// от нулевого начального остатка. Вызывается до первого Connect. Начальный
// остаток, принадлежность сделок и итог проверяются независимо по Plaza.
// История не создаёт активных заявок и не уведомляет подписчиков.
func (c *Client) RestoreTWIMEExecutions(h TWIMEHistory, symbol string, session int32) error {
	invalid := errors.New("inconsistent TWIME execution history")
	cfg := c.cfg.TWIME
	p := h.proof
	recovery := map[string]string{"spectra-t0.moex.com:59000": "spectra-t0.moex.com:59001", "spectra-t1.moex.com:9000": "spectra-t1.moex.com:9001"}
	if p == nil || p.addr == "" || recovery[cfg.Addr] != p.addr || cfg.Account != p.account || !cfg.Journal.Guarded() || sha256.Sum256([]byte(cfg.Credentials)) != p.login || session <= 0 || symbol == "" || h.First != 1 || p.raw.First != 1 || h.Next != p.raw.Next || h.Next < 2 || !slices.Equal(h.Hashes, p.raw.Hashes) {
		return invalid
	}
	security, ok := c.SecurityIDFor(symbol)
	if !ok || security <= 0 {
		return invalid
	}
	rows, ok := p.raw.SingleExecutions()
	if !ok {
		return invalid
	}
	cancels := make(map[uint64]cancelAck)
	for _, r := range p.raw.Cancels() {
		if r.TradingSessionID != session || r.Unsolicited() {
			continue
		}
		if previous, found := cancels[r.ClOrdID]; found && previous != r {
			return invalid
		}
		cancels[r.ClOrdID] = r
	}
	replacements := make(map[uint64]replacementAck)
	owners := make(map[int64]uint64)
	successors := make(map[int64]uint64)
	for _, r := range p.raw.Replacements() {
		if r.TradingSessionID != session || r.ClOrdID == twime.NullUint64 {
			continue
		}
		if r.OrderID <= 0 || r.PrevOrderID <= 0 || r.OrderID == r.PrevOrderID || r.OrderQty == twime.NullUint32 {
			return invalid
		}
		if old, ok := replacements[r.ClOrdID]; ok && old != r {
			return invalid
		}
		if owner, ok := owners[r.OrderID]; ok && owner != r.ClOrdID {
			return invalid
		}
		if child, ok := successors[r.PrevOrderID]; ok && child != r.ClOrdID {
			return invalid
		}
		owners[r.OrderID] = r.ClOrdID
		successors[r.PrevOrderID] = r.ClOrdID
		replacements[r.ClOrdID] = r
	}
	fills := make(map[twimeFillKey]twimeFillValue)
	positions := newPositionTracker()
	for _, r := range rows {
		if r.TradingSessionID != session || r.SecurityID != security {
			continue
		}
		if r.OrderID <= 0 || r.TrdMatchID <= 0 || r.LastPx <= 0 || r.LastQty == 0 || r.LastQty == twime.NullUint32 || r.OrderQty == twime.NullUint32 || r.Side != twime.SideBuy && r.Side != twime.SideSell {
			return invalid
		}
		k := twimeFillKey{r.OrderID, r.TrdMatchID, session, security}
		v := twimeFillValue{r.ClOrdID, r.ClOrdLinkID, r.LastPx, r.LastQty, r.OrderQty, r.Side}
		if prev, seen := fills[k]; seen {
			if prev != v {
				return invalid
			}
			continue
		}
		fills[k] = v
		positions.ApplyFill(symbol, sideFromTWIME(r.Side), int64(r.LastQty), decimalFromSIMBAMantissa(r.LastPx), twimeMs(r.Timestamp))
	}
	c.twimeMu.Lock()
	defer c.twimeMu.Unlock()
	c.openOrdersMu.Lock()
	defer c.openOrdersMu.Unlock()
	c.positions.mu.Lock()
	defer c.positions.mu.Unlock()
	if c.twimeLeg != nil || c.twimeNextSeq != 0 || c.twimeRestored || len(c.twimeFills) != 0 || len(c.openOrders) != 0 || len(c.positions.positions) != 0 || c.fillConflict.Load() {
		return invalid
	}
	c.twimeRestoredCancels = cancels
	c.twimeReplacements = replacements
	c.twimeFills = fills
	c.positions.positions = positions.positions
	c.twimeRestored = true
	return nil
}

// TWIMEReplacement возвращает пару номеров при совпадении ссылки владельца.
// В ответе 7018 нет инструмента и стороны. Их проверяет вызывающий код по Plaza.
func (c *Client) TWIMEReplacement(session, link int32, previous int64, price string) (int64, bool) {
	c.openOrdersMu.RLock()
	defer c.openOrdersMu.RUnlock()
	r, ok := c.twimeReplacements[uint64(link)]
	if !ok || session <= 0 || link <= 0 || previous <= 0 || c.fillConflict.Load() || r.TradingSessionID != session ||
		r.ClOrdLinkID != link || r.PrevOrderID != previous || r.OrderQty > 1 || decimalFromSIMBAMantissa(r.Price).String() != price {
		return 0, false
	}
	return r.OrderID, true
}

type cancelAck = twime.OrderCancelResponse

// RecoveredTWIMECancel подтверждает только адресный ответ на отмену одного
// контракта из проверенной истории. В 7017 нет инструмента и стороны.
// Вызывающая сторона обязана независимо проверить заявку по Plaza и WAL.
func (c *Client) RecoveredTWIMECancel(session, link int32, order int64) bool {
	c.openOrdersMu.RLock()
	defer c.openOrdersMu.RUnlock()
	r, ok := c.twimeRestoredCancels[1<<32|uint64(link)]
	return ok && c.twimeRestored && !c.fillConflict.Load() && session > 0 && link > 0 && order > 0 &&
		r.TradingSessionID == session && r.ClOrdLinkID == link && r.OrderID == order &&
		r.OrderQty == 1 && r.Flags.Has(twime.FlagCancel) && !r.Flags.Has(twime.FlagCOD) && !r.Flags.Has(twime.FlagDueToCrossCancel)
}

// TWIMEOrderEvent описывает один ответ для сверки с журналом владельца.
// У отмены и замены инструмент и сторона определяются по исходной заявке.
type TWIMEOrderEvent struct {
	Seq, ClientID           uint64
	Link, Session, Security int32
	Order, Previous, Trade  int64
	Kind, Side, Price       string
	Remaining, Quantity     uint32
}

// OrderEvents возвращает отдельную копию только для полной истории Recovery.
// Неизвестный ответ запрещает использовать частичную последовательность.
func (h TWIMEHistory) OrderEvents() ([]TWIMEOrderEvent, bool) {
	p := h.proof
	if p == nil || h.First != 1 || p.raw.First != 1 || h.Next != p.raw.Next || h.Next < 2 || uint64(len(h.Hashes)) != h.Next-1 || !slices.Equal(h.Hashes, p.raw.Hashes) || (p.addr != "spectra-t0.moex.com:59001" && p.addr != "spectra-t1.moex.com:9001") {
		return nil, false
	}
	rows, ok := p.raw.Replies()
	if !ok {
		return nil, false
	}
	out := make([]TWIMEOrderEvent, 0, len(rows))
	for _, row := range rows {
		e := TWIMEOrderEvent{Seq: row.Seq}
		var side twime.Side
		switch r := row.Message.(type) {
		case twime.NewOrderSingleResponse:
			e.Kind, e.ClientID, e.Link, e.Order, e.Session, e.Security, e.Remaining, side = "new", r.ClOrdID, r.ClOrdLinkID, r.OrderID, r.TradingSessionID, r.SecurityID, r.OrderQty, r.Side
			e.Price = decimalFromSIMBAMantissa(r.Price).String()
		case twime.ExecutionSingleReport:
			e.Kind, e.ClientID, e.Link, e.Order, e.Session, e.Security, e.Remaining, side = "fill", r.ClOrdID, r.ClOrdLinkID, r.OrderID, r.TradingSessionID, r.SecurityID, r.OrderQty, r.Side
			e.Price, e.Quantity, e.Trade = decimalFromSIMBAMantissa(r.LastPx).String(), r.LastQty, r.TrdMatchID
		case twime.OrderCancelResponse:
			if r.Unsolicited() || !r.Flags.Has(twime.FlagCancel) || r.Flags.Has(twime.FlagCOD) || r.Flags.Has(twime.FlagDueToCrossCancel) {
				return nil, false
			}
			e.Kind, e.ClientID, e.Link, e.Order, e.Session, e.Remaining = "cancel", r.ClOrdID, r.ClOrdLinkID, r.OrderID, r.TradingSessionID, r.OrderQty
		case twime.OrderReplaceResponse:
			e.Kind, e.ClientID, e.Link, e.Order, e.Session, e.Remaining, e.Previous = "replace", r.ClOrdID, r.ClOrdLinkID, r.OrderID, r.TradingSessionID, r.OrderQty, r.PrevOrderID
			e.Price = decimalFromSIMBAMantissa(r.Price).String()
		default:
			return nil, false
		}
		if e.Kind == "new" || e.Kind == "fill" {
			switch side {
			case twime.SideBuy:
				e.Side = "buy"
			case twime.SideSell:
				e.Side = "sell"
			default:
				return nil, false
			}
		}
		out = append(out, e)
	}
	return out, true
}
