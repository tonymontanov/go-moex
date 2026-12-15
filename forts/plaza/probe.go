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
type streamProbe struct {
	online bool
	kind   uint32
	total  byMessage
	live   byMessage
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
	case "close", "life":
		p.online = false
	}
}

func (p *streamProbe) finish(stream Stream) {
	b, err := json.Marshal(struct {
		Stream             Stream
		Total, AfterOnline byMessage
	}{stream, p.total, p.live})
	if err == nil {
		fmt.Fprintf(os.Stderr, "plaza diagnostics: %s\n", b)
	}
}
