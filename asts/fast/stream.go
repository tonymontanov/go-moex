// Package fast наблюдает публичную книгу ASTS по парным линиям FAST.
// Обработчик не создаёт соединений для отправки заявок.
package fast

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"runtime"
	"sync"
	"time"

	"github.com/tonymontanov/go-moex/internal/astsfast"
	"github.com/tonymontanov/go-moex/internal/simba"
)

type Config = astsfast.StreamConfig
type Stream = astsfast.Stream
type View = astsfast.StreamView
type Book = astsfast.StreamBook
type Level = astsfast.Level
type Channel = astsfast.Channel

// New создаёт обработчик без сокетов. Вызывайте Feed и Poll последовательно,
// с монотонным временем приёма, включая интервалы без трафика.
func New(c Config) (*Stream, error) { return astsfast.NewStream(c) }

// Destination возвращает адрес канала Production2 для подачи датаграммы в Feed.
func Destination(market, name, line string) (netip.AddrPort, error) {
	return astsfast.Destination(market, name, line)
}

// Subscription связывает одну физическую группу с каналом FAST. Нужны
// ровно восемь назначений, отдельные A и B для OLR, OLS, IDF, ISF.
type Subscription struct {
	Channel   string         `json:"channel"`
	Line      string         `json:"line"`
	Group     netip.AddrPort `json:"group"`
	Source    netip.Addr     `json:"source"`
	Interface string         `json:"interface"`
}

type receiver interface {
	Run(context.Context, func([]byte)) error
	Close() error
}

func join(sub Subscription) (receiver, error) {
	if runtime.GOOS != "linux" {
		return nil, errors.New("приём ASTS по SSM поддерживается на Linux")
	}
	l, err := simba.Listen(simba.ListenerConfig{GroupAddr: sub.Group.String(), SourceIP: sub.Source.String(), Interface: sub.Interface})
	if err != nil {
		return nil, err
	}
	if !l.SourceSpecific() {
		_ = l.Close()
		return nil, errors.New("подписка ASTS требует фильтра по источнику")
	}
	return l, nil
}

func routes(market string, subs []Subscription) ([]netip.AddrPort, error) {
	if len(subs) != 8 {
		return nil, errors.New("нужны пары A/B для OLR, OLS, IDF и ISF")
	}
	seen, physical := map[netip.AddrPort]bool{}, map[netip.AddrPort]bool{}
	dst := make([]netip.AddrPort, len(subs))
	for i, sub := range subs {
		logical, err := Destination(market, sub.Channel, sub.Line)
		if err != nil {
			return nil, err
		}
		if seen[logical] || physical[sub.Group] {
			return nil, fmt.Errorf("повтор роли или группы %s/%s", sub.Channel, sub.Line)
		}
		if !sub.Group.Addr().Is4() || !sub.Group.Addr().IsMulticast() || sub.Group.Port() == 0 || !sub.Source.Is4() || (!sub.Source.IsGlobalUnicast() && !sub.Source.IsLoopback()) || sub.Interface == "" {
			return nil, fmt.Errorf("для %s/%s нужны IPv4 multicast с портом, источник и интерфейс", sub.Channel, sub.Line)
		}
		seen[logical], physical[sub.Group], dst[i] = true, true, logical
	}
	return dst, nil
}

// Run открывает группы из одной конфигурации рынка. Обработчик emit
// вызывается последовательно, должен возвращаться без долгих блокировок.
// При ошибке чтения или разбора последний вызов передаёт failed без книги.
// При любом выходе из Run полученное ранее состояние больше не актуально.
func Run(ctx context.Context, c Config, subs []Subscription, interval time.Duration, emit func(View) error) error {
	return run(ctx, c, subs, interval, emit, join)
}

func run(parent context.Context, c Config, subs []Subscription, interval time.Duration, emit func(View) error, listen func(Subscription) (receiver, error)) error {
	s, err := New(c)
	if err != nil {
		return err
	}
	if interval <= 0 || interval >= c.Silence || interval >= c.MaxSnapshotAge || emit == nil {
		return errors.New("нужны обработчик и период выдачи меньше сроков свежести")
	}
	dst, err := routes(c.Market, subs)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	readers := make([]receiver, 0, len(subs))
	defer func() {
		cancel()
		for _, r := range readers {
			_ = r.Close()
		}
		wg.Wait()
	}()
	for _, sub := range subs {
		if err := ctx.Err(); err != nil {
			return err
		}
		r, err := listen(sub)
		if err != nil {
			return fmt.Errorf("%s/%s: %w", sub.Channel, sub.Line, err)
		}
		readers = append(readers, r)
	}
	type datagram struct {
		received time.Time
		dst      netip.AddrPort
		data     []byte
	}
	input := make(chan datagram, 256)
	failed := make(chan error, len(readers))
	for i, r := range readers {
		wg.Go(func() {
			err := r.Run(ctx, func(raw []byte) {
				select {
				case input <- datagram{time.Now(), dst[i], append([]byte(nil), raw...)}:
				case <-ctx.Done():
				}
			})
			if err == nil {
				err = errors.New("приёмник остановился")
			}
			failed <- fmt.Errorf("%s/%s: %w", subs[i].Channel, subs[i].Line, err)
		})
	}
	fail := func(cause error) error {
		s.Abort(cause)
		v := View{At: time.Now().UTC(), Market: c.Market, Board: c.Board, Symbol: c.Symbol, State: "failed"}
		return errors.Join(cause, emit(v))
	}
	clock := time.NewTicker(interval)
	defer clock.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-failed:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fail(err)
		case p := <-input:
			if err := s.FeedReceived(time.Now(), p.received, p.dst, p.data); err != nil {
				return fail(err)
			}
		case <-clock.C:
			v, err := s.Poll(time.Now())
			if err != nil {
				return fail(err)
			}
			if err = emit(v); err != nil {
				return err
			}
		}
	}
}
