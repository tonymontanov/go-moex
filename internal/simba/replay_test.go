package simba

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestReplaySessionReplies(t *testing.T) {
	const version = SchemaVersion10
	var logon = sessionPacket(1, version, TemplateLogon, 0, nil)
	var text [256]byte
	var logout = sessionPacket(2, version, TemplateLogout, 256, text[:])
	var missingText = sessionPacket(2, version, TemplateLogout, 0, nil)
	copy(text[:], "range served")
	var withText = sessionPacket(2, version, TemplateLogout, 256, text[:])
	var wrongSchema = func(pkt []byte) []byte {
		var bad = bytes.Clone(pkt)
		binary.LittleEndian.PutUint16(bad[20:22], SchemaID+1)
		return bad
	}
	var heartbeat = sbeMessage(TemplateHeartbeat, 0, nil)
	binary.LittleEndian.PutUint16(heartbeat[6:8], version)
	var packet = incrementalPacket(1, FlagLastFragment, heartbeat)
	for _, tc := range []struct {
		name        string
		first, last []byte
		wantErr     error
		wantText    string
	}{
		{"foreign Logon", wrongSchema(logon), logout, ErrReplayLogon, ""},
		{"unknown Logon version", sessionPacket(1, 11, TemplateLogon, 0, nil), logout, ErrReplayLogon, ""},
		{"truncated Logon", sessionPacket(1, version, TemplateLogon, 1, nil), logout, ErrReplayLogon, ""},
		{"nonempty Logon", sessionPacket(1, version, TemplateLogon, 1, []byte{1}), logout, ErrReplayLogon, ""},
		{"foreign Logout", logon, wrongSchema(withText), ErrReplayLogout, ""},
		{"unknown Logout version", logon, sessionPacket(2, 11, TemplateLogout, 256, text[:]), ErrReplayLogout, ""},
		{"truncated Logout", logon, sessionPacket(2, version, TemplateLogout, 256, text[:255]), ErrReplayLogout, ""},
		{"trailing Logout data", logon, sessionPacket(2, version, TemplateLogout, 0, text[:]), ErrReplayLogout, ""},
		{"short Logout block", logon, sessionPacket(2, version, TemplateLogout, 1, text[:1]), ErrReplayLogout, ""},
		{"foreign rejection", wrongSchema(withText), logout, ErrReplayLogon, ""},
		{"rejected Logon", withText, logout, ErrReplayLogout, "range served"},
		{"missing Logout Text at Logon", missingText, logout, ErrReplayLogon, ""},
		{"missing Logout Text", logon, missingText, ErrReplayLogout, ""},
		{"empty Logout Text", logon, logout, nil, ""},
		{"text Logout", logon, withText, nil, "range served"},
		{"unknown template before Logout", logon, sessionPacket(2, version, 9999, 0, nil), nil, ""},
		{"heartbeat before Logout", logon, sessionPacket(2, version, TemplateHeartbeat, 0, nil), nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A later valid Logout must not mask a malformed reply.
			var replies = bytes.Join([][]byte{tc.first, packet, tc.last, logout}, nil)
			var sent bytes.Buffer
			var conn = struct {
				io.Reader
				io.Writer
			}{bytes.NewReader(replies), &sent}
			var delivered int
			res, err := replaySession(conn, version, 1, 1, func([]byte) { delivered++ })
			if !errors.Is(err, tc.wantErr) || res.LogoutText != tc.wantText {
				t.Fatalf("got %+v, %v; want text %q, error %v", res, err, tc.wantText, tc.wantErr)
			}
			var wantPackets int
			var wantBytes = len(logon)
			if bytes.Equal(tc.first, logon) {
				wantPackets = 1
				wantBytes += packetHeaderSize + sbeHeaderSize + 8
				if tc.wantErr == nil {
					wantBytes += len(logout)
				}
			}
			if delivered != wantPackets || res.Packets != wantPackets || sent.Len() != wantBytes {
				t.Fatalf("delivered %d, result %+v, wrote %d bytes; want %d packets and %d bytes", delivered, res, sent.Len(), wantPackets, wantBytes)
			}
			if tc.wantErr == nil {
				var ack = sent.Bytes()[wantBytes-len(logout):]
				if binary.LittleEndian.Uint16(ack[4:6]) != uint16(len(ack)) ||
					!bytes.Equal(ack[packetHeaderSize:], logout[packetHeaderSize:]) {
					t.Fatal("expected client Logout with an empty 256-byte Text field")
				}
			}
		})
	}
}

// fakeReplayServer speaks the §4.2.6 session: expects Logon, answers
// Logon, expects MarketDataRequest, streams `packets`, sends Logout and
// waits for the client's Logout.
func fakeReplayServer(t *testing.T, packets [][]byte, logoutText string, rejectLogon bool, version uint16) (addr string, done chan error) {
	t.Helper()
	var ln net.Listener
	var err error
	ln, err = net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done = make(chan error, 1)
	go func() {
		defer ln.Close()
		var conn net.Conn
		var aerr error
		conn, aerr = ln.Accept()
		if aerr != nil {
			done <- aerr
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		var buf []byte = make([]byte, 65536)
		var hdr PacketHeader
		var body []byte
		hdr, body, aerr = readPacket(conn, buf)
		if k, valid := sessionKind(body, hdr); aerr != nil || !valid || k != KindLogon || binary.LittleEndian.Uint16(body[6:8]) != version {
			done <- errors.New("expected Logon")
			return
		}
		if rejectLogon {
			var text []byte = make([]byte, 256)
			copy(text, logoutText)
			_, _ = conn.Write(sessionPacket(1, version, TemplateLogout, 256, text))
			done <- nil
			return
		}
		_, _ = conn.Write(sessionPacket(1, version, TemplateLogon, 0, nil))
		hdr, body, aerr = readPacket(conn, buf)
		if k, valid := sessionKind(body, hdr); aerr != nil || !valid || k != KindMarketDataRequest || binary.LittleEndian.Uint16(body[6:8]) != version {
			done <- errors.New("expected MarketDataRequest")
			return
		}
		var beg uint32 = binary.LittleEndian.Uint32(body[sbeHeaderSize : sbeHeaderSize+4])
		var end uint32 = binary.LittleEndian.Uint32(body[sbeHeaderSize+4 : sbeHeaderSize+8])
		for _, p := range packets {
			var s uint32 = PacketHeaderSeq(p)
			if s >= beg && s <= end {
				_, _ = conn.Write(p)
			}
		}
		var text []byte = make([]byte, 256)
		copy(text, logoutText)
		_, _ = conn.Write(sessionPacket(2, version, TemplateLogout, 256, text))
		hdr, body, aerr = readPacket(conn, buf)
		if k, valid := sessionKind(body, hdr); aerr != nil || !valid || k != KindLogout || binary.LittleEndian.Uint16(body[6:8]) != version {
			done <- errors.New("expected client Logout")
			return
		}
		done <- nil
	}()
	return ln.Addr().String(), done
}

func TestReplayClientHappyPath(t *testing.T) {
	var packets [][]byte
	for seq := uint32(10); seq <= 15; seq++ {
		packets = append(packets, incrementalPacket(seq, FlagLastFragment, sbeMessage(TemplateOrderUpdate, orderUpdateSize, orderUpdateBody(1, seq, int64(seq), 1, 1, MDUpdateActionNew, MDEntryTypeBid))))
	}
	var addr string
	var done chan error
	addr, done = fakeReplayServer(t, packets, "range served", false, SchemaVersion9)

	var c ReplayClient = ReplayClient{Addr: addr}
	var got []uint32
	var res ReplayResult
	var err error
	res, err = c.Replay(context.Background(), 12, 14, func(buf []byte) { got = append(got, PacketHeaderSeq(buf)) })
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0] != 12 || got[2] != 14 || res.Packets != 3 || res.FirstSeq != 12 || res.LastSeq != 14 {
		t.Fatalf("got %v res %+v", got, res)
	}
	if res.LogoutText != "range served" {
		t.Fatalf("logout text %q", res.LogoutText)
	}
	if serr := <-done; serr != nil {
		t.Fatal(serr)
	}
}

func TestReplayClientRejectedLogon(t *testing.T) {
	var addr string
	addr, _ = fakeReplayServer(t, nil, "too many connections", true, SchemaVersion9)
	var c ReplayClient = ReplayClient{Addr: addr}
	var _, err = c.Replay(context.Background(), 1, 2, func([]byte) {})
	if !errors.Is(err, ErrReplayLogout) {
		t.Fatalf("expected ErrReplayLogout, got %v", err)
	}
}

func TestReplayClientRangeGuard(t *testing.T) {
	var c ReplayClient = ReplayClient{Addr: "127.0.0.1:1"}
	if _, err := c.Replay(context.Background(), 1, 1001, func([]byte) {}); !errors.Is(err, ErrReplayRange) {
		t.Fatalf("range guard: %v", err)
	}
	if _, err := c.Replay(context.Background(), 5, 4, func([]byte) {}); !errors.Is(err, ErrReplayRange) {
		t.Fatalf("empty range guard: %v", err)
	}
}

// TestListenSourceSpecificLoopback checks the SSM join path compiles and
// either joins or fails with a clear OS error (loopback interfaces on
// many kernels reject IGMPv3 source membership); it must never fall back
// silently.
func TestListenSourceSpecificLoopback(t *testing.T) {
	var l *Listener
	var err error
	l, err = Listen(ListenerConfig{GroupAddr: "239.255.77.1:47001", SourceIP: "127.0.0.1", Interface: "lo"})
	if err != nil {
		t.Skipf("source-specific join not possible here: %v", err)
	}
	defer l.Close()
	if !l.SourceSpecific() {
		t.Fatal("join reported as any-source although SourceIP was set")
	}
}

func TestReplaySessionVersion10(t *testing.T) {
	msg := sbeMessage(TemplateHeartbeat, 0, nil)
	binary.LittleEndian.PutUint16(msg[6:8], SchemaVersion10)
	pkt := incrementalPacket(1, FlagLastFragment, msg)
	addr, done := fakeReplayServer(t, [][]byte{pkt}, "range served", false, SchemaVersion10)
	c := ReplayClient{Addr: addr, Version: SchemaVersion10}
	result, err := c.Replay(context.Background(), 1, 1, func([]byte) {})
	if err != nil {
		t.Fatal(err)
	}
	if result.Packets != 1 || result.FirstSeq != 1 {
		t.Fatalf("replayed %+v", result)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}
