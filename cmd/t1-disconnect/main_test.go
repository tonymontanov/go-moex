package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
	"github.com/tonymontanov/go-moex/internal/twime"
)

func TestTrialOverTCP(t *testing.T) {
	g := twimetest.New(t)
	dial := func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", g.Addr())
	}
	req := request{Client: 100, Link: 17, Price: 142000, Session: 6543, Expires: time.Now().Add(time.Minute).UnixNano()}
	serialize := func(r request) string { b, _ := json.Marshal(r); return string(b) + "\n" }
	reader, input := io.Pipe()
	output, writer := io.Pipe()
	defer output.Close()
	done := make(chan error, 1)
	go func() { err := exchange("new", reader, writer, "test", dial); writer.Close(); done <- err }()
	if _, err := io.WriteString(input, serialize(req)); err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(output)
	var conn struct{ From uint64 }
	if err := dec.Decode(&conn); err != nil || conn.From != 1 {
		t.Fatal(conn, err)
	}
	if _, err := fmt.Fprintln(input, `"send"`); err != nil {
		t.Fatal(err)
	}
	var ack message
	if err := dec.Decode(&ack); err != nil || ack.Order != 1000 || ack.Link != 17 || ack.Security != security {
		t.Fatal(ack, err)
	}
	g.Expect(twime.TemplateEstablish, time.Second)
	f := g.Expect(twime.TemplateNewOrderSingle, time.Second)
	if f.Body[37] != byte(twime.TimeInForceBOC) {
		t.Fatalf("expected BOC: %x", f.Body)
	}
	input.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	req.From = conn.From
	var recovered bytes.Buffer
	if err := exchange("recover", bytes.NewBufferString(serialize(req)), &recovered, "test", dial); err != nil {
		t.Fatal(err)
	}
	d := json.NewDecoder(&recovered)
	if d.Decode(&conn) != nil || d.Decode(&ack) != nil || ack.Order != 1000 {
		t.Fatal(recovered.String())
	}
	req.Order = ack.Order
	req.Client++
	var cancel bytes.Buffer
	if err := exchange("cancel", bytes.NewBufferString(serialize(req)+"\"send\"\n"), &cancel, "test", dial); err != nil {
		t.Fatal(err)
	}
	d = json.NewDecoder(&cancel)
	if d.Decode(&conn) != nil || d.Decode(&ack) != nil || ack.Kind != "cancel" || ack.Order != 1000 || ack.Client != 101 {
		t.Fatal(cancel.String())
	}
}
