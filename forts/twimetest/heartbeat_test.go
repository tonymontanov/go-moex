package twimetest

import (
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/internal/twime"
)

// Клиент без собственного heartbeat должен получить обещанный сервером Sequence.
func TestAccountServerHeartbeat(t *testing.T) {
	g := NewAccountGateway(t, "FZ0002X", 987734)
	for range 2 {
		c, e := net.DialTimeout("tcp", g.Addr(), time.Second)
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		if e = c.SetDeadline(time.Now().Add(3 * time.Second)); e != nil {
			t.Fatal(e)
		}
		if _, e = c.Write(twime.Establish{KeepaliveInterval: 10000, Timestamp: 1}.Append(nil)); e != nil {
			t.Fatal(e)
		}
		r := twime.NewReader(c)
		check := func(id uint16) twime.Frame {
			t.Helper()
			f, e := r.ReadFrame()
			if e != nil || f.Template() != id {
				t.Fatal("неожиданный ответ", e)
			}
			return f
		}
		check(twime.TemplateEstablishmentAck)
		seq := g.NextSeq()
		if binary.LittleEndian.Uint64(check(twime.TemplateSequence).Body) != seq {
			t.Fatal("неверный курсор")
		}
		g.Push(twime.EmptyBook{})
		check(twime.TemplateEmptyBook)
		if binary.LittleEndian.Uint64(check(twime.TemplateSequence).Body) != seq+1 {
			t.Fatal("устаревший курсор")
		}
		if _, e = c.Write(twime.Terminate{Code: twime.TerminationFinished}.Append(nil)); e != nil {
			t.Fatal(e)
		}
		check(twime.TemplateTerminate)
		c.Close()
	}
}
