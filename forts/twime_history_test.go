package forts

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestTWIMEReplaceHistory(t *testing.T) {
	cancel := twime.OrderCancelResponse{ClOrdID: 42, TradingSessionID: 12, OrderID: 410,
		ClOrdLinkID: 17, OrderQty: 6, Flags: twime.FlagCancel}
	replace := twime.OrderReplaceResponse{ClOrdID: 42, TradingSessionID: 12, PrevOrderID: 410,
		OrderID: 411, ClOrdLinkID: 42, OrderQty: 4, Price: 200000, Flags: twime.FlagReplace}
	for _, test := range []string{"7017", "7018", "unsolicited", "zero", "null-replace", "changed", "same-request", "same-order", "fill"} {
		t.Run(test, func(t *testing.T) {
			r, other := cancel, replace
			var messages []twime.Marshaler
			switch test {
			case "7017":
				messages = []twime.Marshaler{r, r}
			case "7018":
				messages = []twime.Marshaler{other, other}
			case "unsolicited":
				r.ClOrdID = twime.NullUint64
				messages = []twime.Marshaler{r}
			case "zero":
				r.ClOrdID = 0
				messages = []twime.Marshaler{r}
			case "null-replace":
				other.ClOrdID = twime.NullUint64
				messages = []twime.Marshaler{other}
			case "changed":
				r.OrderQty--
				messages = []twime.Marshaler{cancel, r}
			case "same-request":
				other.PrevOrderID++
				other.OrderID++
				messages = []twime.Marshaler{r, other}
			case "same-order":
				other.ClOrdID++
				messages = []twime.Marshaler{other, r}
			case "fill":
				fill := managedExecution(1)
				fill.ClOrdID = r.ClOrdID
				messages = []twime.Marshaler{r, fill}
			}
			h, err := readCheckpointPipe(t, nil, nil, messages...)
			if err != nil {
				t.Fatal(err)
			}
			c := checkpointClient(t)
			err = c.RestoreTWIMEExecutions(h, twSymbol, 12)
			events, ok := h.OrderEvents()
			switch test {
			case "unsolicited":
				if err != nil || ok || len(c.twimeCancels) != 0 {
					t.Fatal("unsolicited cancel bound to request", events, err)
				}
			case "7017", "7018":
				if err != nil || !ok || len(events) != 2 || events[0].ClientID != 42 || events[1].ClientID != 42 ||
					c.RecoveredTWIMECancel(12, 17, 410) {
					t.Fatal("incorrect recovery evidence", events, err)
				}
				if _, ok := c.TWIMEReplacement(12, 42, 410, "2"); ok {
					t.Fatal("multi-contract reply confirmed as a single contract")
				}
				leg := twimeLeg{c: c}
				a := TWIMEApplication{}
				if test == "7017" {
					if events[0].Kind != "cancel" || events[0].Order != 410 || events[0].Link != 17 || events[0].Remaining != 6 {
						t.Fatal(events)
					}
					a.TemplateID, a.Cancel = twime.TemplateOrderCancelResponse, r
				} else {
					if events[0].Kind != "replace" || events[0].Previous != 410 || events[0].Order != 411 || events[0].Remaining != 4 {
						t.Fatal(events)
					}
					a.TemplateID, a.Replace = twime.TemplateOrderReplaceResponse, other
				}
				if err := leg.validateApplication(&a, &twimeReply{}); err != nil || !a.Duplicate || len(c.twimeIntents) != 0 {
					t.Fatal("duplicate after restore", a.Duplicate, err)
				}
				a.Duplicate = false
				a.Cancel.OrderQty++
				a.Replace.OrderQty++
				if err := leg.validateApplication(&a, &twimeReply{}); !errors.Is(err, ErrTWIMEApply) || a.Duplicate {
					t.Fatal("changed replay accepted", err)
				}
			default:
				if !errors.Is(err, errInvalidHistory) || c.twimeRestored || len(c.twimeCancels)+len(c.twimeReplacements) != 0 {
					t.Fatal("conflicting history published", err)
				}
			}
		})
	}
}

func TestHistoryUnixIsolation(t *testing.T) {
	base, err := os.MkdirTemp("", "history-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(base)
	read := func(port string, expected uint64) (TWIMEHistory, error) {
		t.Helper()
		g := twimetest.New(t)
		for i := 1; i <= 12; i++ {
			if i == 2 {
				g.Record(twime.NewOrderSingleResponse{ClOrdID: 65537, ClOrdLinkID: 65537, OrderID: 13, TradingSessionID: 11706, SecurityID: 987734, Price: 123000, OrderQty: 1, Side: twime.SideBuy})
				continue
			}
			if i == 7 {
				g.Record(twime.OrderCancelResponse{ClOrdID: 1<<32 | 65538, ClOrdLinkID: 65538, OrderID: 78, TradingSessionID: 11706, OrderQty: 1, Flags: twime.FlagCancel})
				continue
			}
			if i == 5 || i == 6 {
				g.Record(twime.OrderReplaceResponse{ClOrdID: 65538, ClOrdLinkID: 65538, PrevOrderID: 77, OrderID: 78, TradingSessionID: 11706, Price: 100000, OrderQty: 1})
				continue
			}
			if i == 3 || i == 4 {
				g.Record(twime.ExecutionSingleReport{ClOrdID: 65537, Timestamp: twime.TimestampOf(time.Now()), OrderID: 13, TrdMatchID: 22, LastPx: 123000, LastQty: 1, TradingSessionID: 11706, ClOrdLinkID: 65537, SecurityID: 987734, Side: twime.SideBuy})
				continue
			}
			g.Record(twime.SystemEvent{EventID: int64(i), TradingSessionID: 11706, TradSesEvent: twime.TradSesEventSessionDataReady})
		}
		sock := filepath.Join(base, port)
		l, err := net.Listen("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		go func() {
			u, e := l.Accept()
			if e != nil {
				return
			}
			defer u.Close()
			conn, e := net.DialTimeout("tcp", g.Addr(), time.Second)
			if e != nil {
				return
			}
			defer conn.Close()
			go func() { _, _ = io.Copy(u, conn); _ = u.Close() }()
			_, _ = io.Copy(conn, u)
		}()
		var buf bytes.Buffer
		cfg := moex.TWIMEConfig{Addr: "spectra-t0.moex.com:" + port, UnixSocket: sock, Credentials: "FIXTURE", Account: "FZ0002X", Journal: moex.NewGuardedTWIMEJournal(&buf)}
		result, e := ReadTWIMEHistory(t.Context(), cfg, expected)
		for len(g.Inbound()) > 0 {
			f := <-g.Inbound()
			switch f.Template() {
			case twime.TemplateEstablish, twime.TemplateSequence, twime.TemplateTerminate:
			case twime.TemplateRetransmitRequest:
				if expected != 13 {
					t.Fatal("запрос на чужом курсоре")
				}
			default:
				t.Fatal("торговое сообщение")
			}
		}
		return result, e
	}
	if _, e := read("59001", 12); e == nil {
		t.Fatal("смена курсора")
	}
	tail, e := read("59000", 13)
	if e != nil || tail.First != 8 || tail.Next != 13 || len(tail.Hashes) != 5 {
		t.Fatal(tail, e)
	}
	full, e := read("59001", 13)
	if e != nil || full.First != 1 || full.Next != 13 || full.SystemEvents != 6 || len(full.Hashes) != 12 || !slices.Equal(full.Hashes[7:], tail.Hashes) {
		t.Fatal(full, e)
	}
	if _, ok := tail.OrderEvents(); ok {
		t.Fatal("неполная история")
	}
	events, ok := full.OrderEvents()
	if !ok || len(events) != 6 || events[0].Seq != 2 || events[0].Kind != "new" || events[0].Price != "1.23" || events[1].Trade != 22 || events[3].Previous != 77 || events[5].Kind != "cancel" {
		t.Fatal(events)
	}
	events[0].Link = 0
	if again, _ := full.OrderEvents(); again[0].Link != 65537 {
		t.Fatal("изменяемая история")
	}

	cfg := moex.DefaultConfig()
	var log bytes.Buffer
	cfg.TWIME = moex.TWIMEConfig{Addr: "spectra-t0.moex.com:59000", UnixSocket: filepath.Join(base, "59000"), Credentials: "FIXTURE", Account: "FZ0002X", Journal: moex.NewGuardedTWIMEJournal(&log)}
	client := func(cfg moex.Config) *Client {
		root, e := moex.NewClient(cfg)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { root.Close() })
		c := root.Forts().(*Client)
		c.SetSecurityID("CNYRUBF", 987734)
		return c
	}
	c := client(cfg)
	restore := func(c *Client, h TWIMEHistory) error { return c.RestoreTWIMEExecutions(h, "CNYRUBF", 11706) }
	bad := full
	bad.Hashes = slices.Clone(full.Hashes)
	bad.Hashes[0][0] ^= 1
	if restore(c, tail) == nil || restore(c, bad) == nil {
		t.Fatal("неполная история")
	}
	other := cfg
	other.TWIME.Account = "FZ0002Y"
	if restore(client(other), full) == nil {
		t.Fatal("чужой раздел")
	}
	other = cfg
	other.TWIME.Credentials = "other"
	if restore(client(other), full) == nil {
		t.Fatal("чужой логин")
	}
	if e = restore(c, full); e != nil {
		t.Fatal(e)
	}
	if !c.RecoveredTWIMECancel(11706, 65538, 78) || c.RecoveredTWIMECancel(11705, 65538, 78) || c.RecoveredTWIMECancel(11706, 65537, 78) || c.RecoveredTWIMECancel(11706, 65538, 77) {
		t.Fatal("неверная привязка отмены")
	}
	if id, ok := c.TWIMEReplacement(11706, 65538, 77, "1"); !ok || id != 78 {
		t.Fatal(id, ok)
	}
	if _, ok := c.TWIMEReplacement(11706, 65538, 79, "1"); ok {
		t.Fatal("чужой номер")
	}
	if _, ok := c.TWIMEReplacement(11706, 65538, 77, "2"); ok {
		t.Fatal("чужая цена")
	}
	if restore(c, full) == nil {
		t.Fatal("двойное восстановление")
	}
	v, ok := c.TWIMEExecution(11706, 987734, 13, 22)
	if !ok || v.ClientID != 65537 || v.Quantity != 1 || c.Account().GetSymbolPosition("CNYRUBF").Quantity != 1 || len(c.Trading().GetOpenOrders("")) != 0 {
		t.Fatal(v, ok)
	}
	leg := twimeLeg{c: c}
	report := twime.ExecutionSingleReport{TrdMatchID: 22, ClOrdID: 65537, OrderID: 13, SecurityID: 987734,
		Side: twime.SideBuy, LastPx: 123000, LastQty: 1, ClOrdLinkID: 65537, TradingSessionID: 11706}
	leg.handleApplication(twime.Application{TemplateID: twime.TemplateExecutionSingleReport, Execution: report})
	if c.TWIMEFillConflict() || c.Account().GetSymbolPosition("CNYRUBF").Quantity != 1 {
		t.Fatal("повтор живого исполнения")
	}
	report.LastPx = 124000
	leg.handleApplication(twime.Application{TemplateID: twime.TemplateExecutionSingleReport, Execution: report})
	if !c.TWIMEFillConflict() {
		t.Fatal("изменённый повтор")
	}
}
