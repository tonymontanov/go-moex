// t1-disconnect обслуживает единственный тест ED-6.27 через Unix-туннель полигона.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"github.com/tonymontanov/go-moex/internal/twime"
)

const account = "FZ0001v"
const security = 4750368

type request struct {
	Client  uint64
	Link    int32
	Price   int64
	Order   int64
	Session int32
	From    uint64
	Expires int64
}
type message struct {
	Deal                    int64
	Remaining               uint32
	Code                    int32
	Kind                    string
	Client                  uint64
	Order                   int64
	Session, Link, Security int32
	Price                   int64
	Quantity                uint32
	Side                    twime.Side
	COD                     bool
}

func decode(f twime.Frame) (message, bool) {
	switch f.Template() {
	case twime.TemplateBusinessMessageReject:
		r, err := twime.DecodeBusinessMessageReject(f.Body)
		return message{Kind: "reject", Client: r.ClOrdID, Code: r.OrdRejReason}, err == nil
	case twime.TemplateFloodReject:
		r, err := twime.DecodeFloodReject(f.Body)
		return message{Kind: "reject", Client: r.ClOrdID}, err == nil
	case twime.TemplateSessionReject:
		r, err := twime.DecodeSessionReject(f.Body)
		return message{Kind: "reject", Client: r.ClOrdID, Code: int32(r.Reason)}, err == nil
	case twime.TemplateNewOrderSingleResponse:
		r, err := twime.DecodeNewOrderSingleResponse(f.Body)
		return message{Kind: "new", Client: r.ClOrdID, Order: r.OrderID, Session: r.TradingSessionID, Link: r.ClOrdLinkID, Security: r.SecurityID, Price: r.Price, Quantity: r.OrderQty, Side: r.Side}, err == nil
	case twime.TemplateExecutionSingleReport:
		r, err := twime.DecodeExecutionSingleReport(f.Body)
		return message{Kind: "fill", Client: r.ClOrdID, Order: r.OrderID, Deal: r.TrdMatchID, Session: r.TradingSessionID, Link: r.ClOrdLinkID, Security: r.SecurityID, Price: r.LastPx, Quantity: r.LastQty, Remaining: r.OrderQty, Side: r.Side}, err == nil
	case twime.TemplateOrderCancelResponse:
		r, err := twime.DecodeOrderCancelResponse(f.Body)
		return message{Kind: "cancel", Client: r.ClOrdID, Order: r.OrderID, Session: r.TradingSessionID, Link: r.ClOrdLinkID, Quantity: r.OrderQty, COD: r.Flags.Has(twime.FlagCOD)}, err == nil
	}
	return message{}, false
}

func run() error {
	if len(os.Args) == 3 && (os.Args[1] == "verify-entry" || os.Args[1] == "verify-exit") {
		return review(os.Args[2], os.Args[1] == "verify-exit")
	}
	if len(os.Args) != 2 || (os.Args[1] != "new" && os.Args[1] != "cancel" && os.Args[1] != "recover") {
		return errors.New("expected new, cancel or recover")
	}
	mode := os.Args[1]
	if os.Getenv("MOEX_TWIME_ACCOUNT") != account || os.Getenv("MOEX_TWIME_LOGIN") == "" {
		return errors.New("test profile mismatch")
	}
	return exchange(mode, os.Stdin, os.Stdout, os.Getenv("MOEX_TWIME_LOGIN"), func(ctx context.Context, addr string) (net.Conn, error) {
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		return (&net.Dialer{}).DialContext(ctx, "unix", "/work/t1-phase/"+port)
	})
}
func exchange(mode string, reader io.Reader, writer io.Writer, login string, dial func(context.Context, string) (net.Conn, error)) error {
	input := json.NewDecoder(reader)
	var req request
	if err := input.Decode(&req); err != nil {
		return err
	}
	if req.Client == 0 || req.Link <= 0 || req.Link == twime.NullInt32 || req.Session <= 0 || req.Price <= 0 || mode == "cancel" && req.Order <= 0 {
		return errors.New("invalid bound request")
	}
	events := make(chan message, 128)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	port := "9000"
	var from uint64
	if mode == "recover" {
		port = "9001"
		from = req.From
		if from == 0 {
			return errors.New("missing sequence")
		}
	}
	cfg := twime.Config{Addr: "spectra-t1.moex.com:" + port, Credentials: login, NextSeqNo: from, Handler: func(f twime.Frame) {
		v, ok := decode(f)
		if ok && (v.Client == req.Client || (req.Order > 0 && v.Order == req.Order) || v.Link == req.Link) {
			select {
			case events <- v:
			case <-ctx.Done():
			}
		}
	}, Dialer: dial}
	s, err := twime.Dial(ctx, cfg)
	if err != nil {
		return fmt.Errorf("establish: %w", err)
	}
	defer s.Close()
	out := json.NewEncoder(writer)
	if err := out.Encode(map[string]any{"kind": "connected", "from": s.NextSeqNo()}); err != nil {
		return err
	}
	if mode == "recover" {
		// Recovered закрывается до вызова Handler последнего кадра. Ждём само доказательство.
		timer := time.NewTimer(6 * time.Second)
		defer timer.Stop()
		for {
			select {
			case v := <-events:
				if err := out.Encode(v); err != nil {
					return err
				}
				if req.Order == 0 && v.Client == req.Client && (v.Kind == "new" || v.Kind == "reject") ||
					req.Order > 0 && v.Order == req.Order && v.Session == req.Session && (v.Kind == "cancel" || v.Kind == "fill" && v.Remaining == 0) {
					return nil
				}
			case <-s.Done():
				return errors.New("recovery disconnected")
			case <-timer.C:
				return errors.New("requested evidence absent from replay")
			}
		}
	}
	var command string
	if err := input.Decode(&command); err != nil || command != "send" {
		return errors.New("attempt not committed")
	}
	if time.Now().UnixNano() >= req.Expires {
		return errors.New("deadline before send")
	}
	var m twime.Marshaler = twime.NewOrderSingle{ClOrdID: req.Client, ExpireDate: twime.NullTimestamp, Price: req.Price, SecurityID: security, ClOrdLinkID: req.Link, OrderQty: 1, TimeInForce: twime.TimeInForceBOC, Side: twime.SideBuy, ComplianceID: twime.ComplianceAlgorithm, Account: account}
	if mode == "cancel" {
		m = twime.OrderCancelRequest{ClOrdID: req.Client, OrderID: req.Order, SecurityID: security, Account: account}
	}
	if err := s.Send(ctx, m); err != nil {
		return err
	}
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		select {
		case v := <-events:
			if (v.Kind != mode && v.Kind != "reject") || v.Client != req.Client {
				continue
			}
			if err := out.Encode(v); err != nil {
				return err
			}
			if mode == "new" {
				release := make(chan struct{})
				go func() { var ignored string; _ = input.Decode(&ignored); close(release) }()
				select {
				case <-release:
				case <-time.After(65 * time.Second):
				case <-s.Done():
				}
			}
			return nil
		case <-s.Done():
			return errors.New("disconnected before response")
		case <-timer.C:
			return errors.New("response timeout")
		}
	}
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
