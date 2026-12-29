package forts

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"runtime"
	"sync"
	"time"

	moex "github.com/tonymontanov/go-moex"
	"github.com/tonymontanov/go-moex/internal/simba"
)

// SIMBAChannel — роль потока, независимая от номеров групп на полигоне.
type SIMBAChannel uint8

const (
	SIMBAOrderLog SIMBAChannel = iota
	SIMBAOrdersSnapshot
	SIMBAInstruments
	SIMBAInstrumentsIncremental
)

// SIMBAPacket сохраняет исходную линию и собственную копию датаграммы.
// Received — время передачи из сокета в пользовательский код, до очереди.
type SIMBAPacket struct {
	Channel  SIMBAChannel
	Line     byte // 'A' или 'B'
	Received time.Time
	Data     []byte
}

// Directory policy for consecutive packets, independent of lookup age.
// A missed reset can leave the next packet number apparently contiguous.
const maxDirectoryPacketGap = time.Second

// HandlePacket accepts ReceiveSIMBA packets and ignores other channels.
// Only FUT-INFO Replay may start a cycle or refresh a definition. A gap
// invalidates that line until its next SequenceReset.
func (d *FuturesDirectory) HandlePacket(packet SIMBAPacket) error {
	_, err := d.handlePacket(packet)
	return err
}

// handlePacket also reports Replay loss to the phase tracker. A valid
// reset can expose a gap and still start a usable new directory cycle.
func (d *FuturesDirectory) handlePacket(packet SIMBAPacket) (gap bool, err error) {
	if packet.Channel != SIMBAInstruments {
		return false, nil
	}
	if packet.Line != 'A' && packet.Line != 'B' {
		return true, errors.New("forts: invalid FUT-INFO line")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	line := &d.lines[packet.Line-'A']
	invalidate := func(err error) (bool, error) {
		line.records = nil
		d.complete = false
		return true, err
	}
	p, err := simba.ParsePacket(packet.Data, 0)
	if err != nil {
		return invalidate(err)
	}
	h := p.Header()
	m, ok, err := p.Next()
	if err != nil {
		return invalidate(err)
	}
	// FUT-INFO Replay uses one unfragmented message per datagram.
	if !ok || h.IsIncremental() || !h.IsLastFragment() || h.SendingTime == 0 || h.SendingTime > math.MaxInt64 || packet.Received.IsZero() {
		return invalidate(errors.New("forts: invalid FUT-INFO replay packet"))
	}
	if _, more, err := p.Next(); err != nil || more {
		return invalidate(errors.New("forts: malformed FUT-INFO datagram"))
	}
	if m.Kind == simba.KindSequenceReset {
		next, ok := m.SequenceReset()
		if !ok || next == 0 || next == simba.NullUint32 || h.SendingTime <= line.generation {
			return invalidate(errors.New("forts: invalid FUT-INFO reset"))
		}
		// The reset closes the old sequence before NewSeqNo starts the next
		// one. Status packets can be lost even after all definitions arrived.
		gap = line.records != nil && (line.total == 0 || uint32(len(line.records)) != line.total || h.MsgSeqNum != line.next)
		d.complete = false
		*line = futureCycle{
			generation: h.SendingTime, lastSent: h.SendingTime, lastReceived: packet.Received, version: p.Version(),
			first: next, next: next, records: make(map[int32]*futureRecord),
		}
		return gap, nil
	}
	if line.records == nil {
		return true, nil // Capture started mid-cycle, or the cycle was lost.
	}
	if h.MsgSeqNum != line.next || h.SendingTime < line.generation || p.Version() != line.version {
		return invalidate(nil)
	}
	line.next++
	if line.total == 0 || uint32(len(line.records)) < line.total {
		receivedGap := packet.Received.Sub(line.lastReceived)
		if h.SendingTime < line.lastSent || h.SendingTime-line.lastSent > uint64(maxDirectoryPacketGap) ||
			receivedGap < 0 || receivedGap > maxDirectoryPacketGap {
			return invalidate(nil)
		}
		line.lastSent, line.lastReceived = h.SendingTime, packet.Received
	}
	if m.Kind != simba.KindSecurityDefinition {
		return false, nil
	}
	v, ok := m.OwnedSecurityDefinition()
	if !ok {
		return invalidate(errors.New("forts: malformed SecurityDefinition"))
	}
	total, session, id := v.TotNumReports(), v.ExchangeTradingSessionID(), v.SecurityID()
	if _, exists := line.records[id]; exists || id <= 0 || session <= 0 || total == simba.NullUint32 ||
		uint32(len(line.records)) >= total || line.total != 0 && (line.total != total || line.session != session) {
		return invalidate(nil)
	}
	line.total, line.session = total, session
	line.records[id] = &futureRecord{received: packet.Received, header: h, view: v}
	d.complete = d.paired()
	return false, nil
}

type packetReceiver interface {
	Run(context.Context, func([]byte)) error
	Close() error
}

// ReceiveSIMBA слушает четыре пары SSM до отмены или первого отказа.
// Обработчик последовательный. Переполнение очереди прерывает подписку.
// После выхода потребитель обязан отозвать опубликованную книгу.
func ReceiveSIMBA(ctx context.Context, c moex.SIMBAConfig, emit func(SIMBAPacket) error) error {
	return ReceiveSIMBAReady(ctx, c, nil, emit)
}

// ReceiveSIMBAReady вызывает joined один раз после открытия всех восьми
// сокетов до первого пакета. Сигнал не подтверждает свежесть данных.
func ReceiveSIMBAReady(ctx context.Context, c moex.SIMBAConfig, joined func(), emit func(SIMBAPacket) error) error {
	if runtime.GOOS != "linux" {
		return errors.New("SIMBA SSM requires Linux")
	}
	return receiveSIMBA(ctx, c, joined, emit, func(cfg simba.ListenerConfig) (packetReceiver, error) {
		l, err := simba.Listen(cfg)
		if err != nil {
			return nil, err
		}
		if !l.SourceSpecific() {
			_ = l.Close()
			return nil, errors.New("SIMBA requires source-specific multicast")
		}
		return l, nil
	})
}

func receiveSIMBA(parent context.Context, c moex.SIMBAConfig, joined func(), emit func(SIMBAPacket) error, listen func(simba.ListenerConfig) (packetReceiver, error)) error {
	if emit == nil || c.NetworkInterface == "" {
		return errors.New("SIMBA needs an interface and a packet handler")
	}
	groups := [...]string{c.IncrementalGroupA, c.IncrementalGroupB, c.SnapshotGroupA, c.SnapshotGroupB, c.InstrumentsGroupA, c.InstrumentsGroupB, c.InstrumentsIncrementalGroupA, c.InstrumentsIncrementalGroupB}
	sources := [2]string{c.SourceIPA, c.SourceIPB}
	seen := make(map[netip.AddrPort]bool)
	for i, g := range groups {
		dst, e := netip.ParseAddrPort(g)
		src, se := netip.ParseAddr(sources[i%2])
		if e != nil || !dst.Addr().Is4() || !dst.Addr().IsMulticast() || dst.Port() == 0 || seen[dst] ||
			se != nil || !src.Is4() || (!src.IsGlobalUnicast() && !src.IsLoopback()) {
			return fmt.Errorf("invalid SIMBA group or source at index %d", i)
		}
		seen[dst] = true
	}
	ctx, stop := context.WithCancelCause(parent)
	var receivers []packetReceiver
	var wg sync.WaitGroup
	defer func() {
		stop(context.Canceled)
		for _, r := range receivers {
			_ = r.Close()
		}
		wg.Wait()
	}()
	for i, g := range groups {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		r, err := listen(simba.ListenerConfig{GroupAddr: g, SourceIP: sources[i%2], Interface: c.NetworkInterface, SocketReadBufferBytes: 8 << 20})
		if err != nil {
			return fmt.Errorf("SIMBA join %d: %w", i, err)
		}
		receivers = append(receivers, r)
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if joined != nil {
		joined()
	}
	packets := make(chan SIMBAPacket, 4096)
	// Сериализуем метку времени с помещением в очередь. Иначе при смене
	// горутин более ранний пакет может получить более позднюю метку.
	var mu sync.Mutex
	for i, r := range receivers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := r.Run(ctx, func(data []byte) {
				mu.Lock()
				defer mu.Unlock()
				if ctx.Err() != nil {
					return
				}
				p := SIMBAPacket{Channel: SIMBAChannel(i / 2), Line: byte('A' + i%2), Received: time.Now(), Data: bytes.Clone(data)}
				select {
				case packets <- p:
				default:
					stop(errors.New("SIMBA packet queue overflow"))
				}
			})
			if err == nil {
				err = errors.New("SIMBA receiver stopped")
			}
			stop(fmt.Errorf("SIMBA receiver %d: %w", i, err))
		}()
	}
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case p := <-packets:
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			if err := emit(p); err != nil {
				return err
			}
		}
	}
}

// SpectraTestFeeds задаёт только общедоступные каналы фьючерсов тестовых
// полигонов. Номер первой группы нужен для совместимых архивов SIMBA.
func SpectraTestFeeds(environment, iface string) (moex.SIMBAConfig, byte, error) {
	var c moex.SIMBAConfig
	var base byte
	var host int
	switch environment {
	case "t0":
		base, host = 100, 250
	case "t1":
		base, host = 81, 243
	default:
		return c, 0, errors.New("expected t0 or t1")
	}
	if iface == "" {
		return c, 0, errors.New("missing SIMBA interface")
	}
	c.NetworkInterface = iface
	c.SourceIPA = fmt.Sprintf("91.203.253.%d", host)
	c.SourceIPB = fmt.Sprintf("91.203.255.%d", host)
	for i, pair := range [][2]*string{
		{&c.IncrementalGroupA, &c.IncrementalGroupB},
		{&c.SnapshotGroupA, &c.SnapshotGroupB},
		{&c.InstrumentsGroupA, &c.InstrumentsGroupB},
		{&c.InstrumentsIncrementalGroupA, &c.InstrumentsIncrementalGroupB},
	} {
		n := int(base) + i
		*pair[0] = fmt.Sprintf("239.195.9.%d:%d", n, 42000+n)
		*pair[1] = fmt.Sprintf("239.195.137.%d:%d", n, 43000+n)
	}
	return c, base, nil
}
