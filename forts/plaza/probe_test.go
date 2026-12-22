//go:build plazadiag

package plaza

import (
	"testing"
	"time"
)

func TestProbeTracksDelivery(t *testing.T) {
	var p streamProbe
	t0 := time.Unix(1, 0).UTC()
	send := func(sec int, kind uint32, event string) {
		p.record(kind, t0.Add(time.Duration(sec)*time.Second))
		if event != "" {
			p.delivered(event)
		}
	}
	send(0, 1, "row")
	send(1, 2, "online")
	send(2, 1, "")
	send(3, 3, "commit")
	send(10, 1, "row")
	send(11, 3, "commit")
	send(12, 4, "life")
	send(13, 1, "row")
	if p.total[1].Received != 4 || p.total[1].Delivered != 3 || p.live[1].Received != 2 || p.live[1].Delivered != 1 || p.live[1].MaxGapNS != int64(8*time.Second) || p.live[2] != nil || p.live[3].MaxDeliveredGapNS != int64(8*time.Second) || p.live[1].MaxDeliveredGapNS != 0 || p.live[3].Delivered != 2 || p.online {
		t.Fatal("incorrect raw and delivered counts")
	}
}

func TestProbeIdle(t *testing.T) {
	var p streamProbe
	t0 := time.Unix(1, 0)
	p.record(2, t0)
	p.delivered("online")
	p.record(3, t0.Add(time.Second))
	p.delivered("begin")
	p.record(1, t0.Add(2*time.Second))
	p.table("heartbeat")
	p.record(4, t0.Add(9*time.Second))
	p.delivered("commit")
	p.table("private")
	if p.gap != 7*time.Second || p.emptyCommits != 1 || p.tables["heartbeat"] != 1 || p.tables["other"] != 1 || len(p.tables) != 2 {
		t.Fatal("неверная статистика потока")
	}
}

func TestTransportProgressWithoutMessages(t *testing.T) {
	var p streamProbe
	p.connection(2, false)
	if p.transport.ConnectionActive != nil {
		t.Fatal("ранний ACTIVE")
	}
	p.connection(3, true)
	p.opened()
	p.processed(2, false, true)
	if p.transport.ListenerActive != nil || p.transport.Calls != 1 || p.transport.Timeouts != 1 {
		t.Fatal(p.transport)
	}
	p.processed(3, true, false)
	first := p.transport.ListenerActive
	p.processed(3, true, true)
	if p.transport.ListenerActive == nil || p.transport.ListenerActive != first || p.transport.Opened.Before(*p.transport.ConnectionActive) || first.Before(*p.transport.Opened) || p.transport.Calls != 3 || p.transport.Timeouts != 2 || len(p.total) != 0 {
		t.Fatal(p.transport)
	}
}
