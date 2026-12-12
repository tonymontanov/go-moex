package fast

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"
)

func testConfig() Config {
	return Config{Market: "currency", Board: "CETS", Symbol: "GLDRUB_TOM", Holdback: 10 * time.Millisecond, Silence: time.Second, MaxSnapshotAge: time.Minute, MaxDelay: time.Second, MaxFuture: time.Millisecond}
}
func subscriptions() []Subscription {
	var subs []Subscription
	for _, channel := range []string{"OLR", "OLS", "IDF", "ISF"} {
		for _, line := range []string{"A", "B"} {
			group := netip.MustParseAddrPort(fmt.Sprintf("239.255.92.%d:%d", len(subs)+1, 40100+len(subs)))
			subs = append(subs, Subscription{Channel: channel, Line: line, Group: group, Source: netip.MustParseAddr("127.0.0.1"), Interface: "lo"})
		}
	}
	return subs
}

type silent struct{ closed atomic.Bool }

func (r *silent) Run(ctx context.Context, _ func([]byte)) error { <-ctx.Done(); return ctx.Err() }
func (r *silent) Close() error                                  { r.closed.Store(true); return nil }

func TestRunCleanup(t *testing.T) {
	for _, failAt := range []int{0, 3, 8} {
		t.Run(fmt.Sprint(failAt), func(t *testing.T) {
			var opened []*silent
			halt := errors.New("stop")
			listen := func(Subscription) (receiver, error) {
				if len(opened) == failAt {
					return nil, halt
				}
				r := &silent{}
				opened = append(opened, r)
				return r, nil
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err := run(ctx, testConfig(), subscriptions(), time.Millisecond, func(v View) error {
				if v.State != "starting" || v.Book != nil || v.TradingEnabled {
					t.Error(v)
				}
				return halt
			}, listen)
			if !errors.Is(err, halt) || len(opened) != failAt {
				t.Fatal(err)
			}
			for _, r := range opened {
				if !r.closed.Load() {
					t.Fatal("не закрыта подписка")
				}
			}
		})
	}
}

func TestSubscriptionValidation(t *testing.T) {
	for _, bad := range []func([]Subscription){
		func(s []Subscription) { s[1].Group = s[0].Group },
		func(s []Subscription) { s[1].Line = "A" },
		func(s []Subscription) { s[1].Source = netip.Addr{} },
		func(s []Subscription) { s[1].Group = netip.MustParseAddrPort("127.0.0.1:19001") },
		func(s []Subscription) { s[1].Channel = "unknown" },
		func(s []Subscription) { s[1].Interface = "" },
	} {
		subs := subscriptions()
		bad(subs)
		if _, err := routes("equity", subs); err == nil {
			t.Fatal(subs)
		}
	}
	dst, err := routes("equity", subscriptions())
	if err != nil || dst[0].String() != "239.195.1.41:18041" || dst[7].String() != "239.195.1.178:19050" {
		t.Fatal(dst, err)
	}
	if _, err := routes("currency", subscriptions()[:7]); err == nil {
		t.Fatal("принята неполная подписка")
	}
}

type broken struct {
	silent
	corrupt bool
}

func (r *broken) Run(ctx context.Context, handle func([]byte)) error {
	if r.corrupt {
		handle([]byte{1})
		<-ctx.Done()
		return ctx.Err()
	}
	return errors.New("остановка чтения")
}

func TestRunInvalidatesOnFailure(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		var last View
		failed := 0
		err := run(ctx, testConfig(), subscriptions(), time.Millisecond, func(v View) error {
			last = v
			if v.State == "failed" {
				failed++
			}
			return nil
		}, func(Subscription) (receiver, error) { return &broken{corrupt: corrupt}, nil })
		cancel()
		if err == nil || failed != 1 || last.State != "failed" || last.Book != nil || last.TradingEnabled || last.Symbol != "GLDRUB_TOM" {
			t.Fatal(last, err)
		}
	}
}
