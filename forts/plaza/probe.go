//go:build plazadiag

package plaza

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Только диагностическая сборка. События одного listener идут последовательно
// на потоке cg_conn_process. Содержимое строк и идентификаторы не сохраняем.
type transportProgress struct {
	Connection, Listener                     uint32
	ConnectionActive, Opened, ListenerActive *time.Time
	Calls, Timeouts                          uint64
}

func (p *streamProbe) connection(state uint32, active bool) {
	p.transport.Connection = state
	if active && p.transport.ConnectionActive == nil {
		now := time.Now().UTC()
		p.transport.ConnectionActive = &now
	}
}
func (p *streamProbe) opened() {
	now := time.Now().UTC()
	p.transport.Opened = &now
}
func (p *streamProbe) processed(state uint32, active, timeout bool) {
	p.transport.Listener = state
	p.transport.Calls++
	if timeout {
		p.transport.Timeouts++
	}
	if active && p.transport.ListenerActive == nil {
		now := time.Now().UTC()
		p.transport.ListenerActive = &now
	}
}

type streamProbe struct {
	transport           transportProgress
	online              bool
	onlineAt, lastEvent time.Time
	gap                 time.Duration
	tables              map[string]uint64
	rows, emptyCommits  uint64
	kind                uint32
	total               byMessage
	live                byMessage
}

type messageCounts struct {
	Received          uint64
	Delivered         uint64
	FirstUTC          time.Time
	LastUTC           time.Time
	MaxGapNS          int64
	LastDeliveredUTC  *time.Time `json:",omitempty"`
	MaxDeliveredGapNS int64
	last, delivered   time.Time
}

func (p *streamProbe) receive(kind uint32) {
	p.record(kind, time.Now())
}

func (p *streamProbe) record(kind uint32, at time.Time) {
	if p.total == nil {
		p.total = make(map[uint32]*messageCounts)
		p.live = make(map[uint32]*messageCounts)
	}
	p.kind = kind
	p.total.add(kind, at)
	if p.online {
		p.live.add(kind, at)
		p.gap = max(p.gap, at.Sub(p.lastEvent))
		p.lastEvent = at
	}
}

type byMessage map[uint32]*messageCounts

func (m byMessage) add(kind uint32, at time.Time) {
	c := m[kind]
	if c == nil {
		c = &messageCounts{FirstUTC: at.UTC()}
		m[kind] = c
	}
	if c.Received != 0 {
		c.MaxGapNS = max(c.MaxGapNS, at.Sub(c.last).Nanoseconds())
	}
	c.last = at
	c.LastUTC = at.UTC()
	c.Received++
}

func (c *messageCounts) accept() {
	if c.Delivered > 0 {
		c.MaxDeliveredGapNS = max(c.MaxDeliveredGapNS, c.last.Sub(c.delivered).Nanoseconds())
	}
	c.delivered = c.last
	if c.LastDeliveredUTC == nil {
		c.LastDeliveredUTC = new(time.Time)
	}
	*c.LastDeliveredUTC = c.LastUTC
	c.Delivered++
}

func (p *streamProbe) delivered(event string) {
	p.total[p.kind].accept()
	if p.online {
		p.live[p.kind].accept()
	}
	switch event {
	case "online":
		p.online = true
		p.onlineAt = p.total[p.kind].last
		p.lastEvent = p.onlineAt
	case "begin":
		p.rows = 0
	case "row":
		p.rows++
	case "commit":
		if p.online && p.rows == 0 {
			p.emptyCommits++
		}
	case "close", "life":
		p.online = false
	}
}

func (p *streamProbe) table(name string) {
	if !p.online {
		return
	}
	switch name {
	case "info", "heartbeat", "sys_events", "part", "part_sa", "position", "orders_log", "user_deal", "orders":
	default:
		name = "other"
	}
	if p.tables == nil {
		p.tables = make(map[string]uint64)
	}
	p.tables[name]++
}

func (p *streamProbe) finish(stream Stream) {
	now := time.Now()
	var tail, duration time.Duration
	if !p.onlineAt.IsZero() {
		tail = now.Sub(p.lastEvent)
		duration = now.Sub(p.onlineAt)
	}
	b, err := json.Marshal(struct {
		Transport                      transportProgress
		Stream                         Stream
		Total, AfterOnline             byMessage
		Tables                         map[string]uint64
		EmptyCommits                   uint64
		OnlineNS, MaxSilenceNS, TailNS int64
	}{p.transport, stream, p.total, p.live, p.tables, p.emptyCommits, duration.Nanoseconds(), max(p.gap, tail).Nanoseconds(), tail.Nanoseconds()})
	if err == nil {
		fmt.Fprintf(os.Stderr, "plaza diagnostics: %s\n", b)
	}
}
