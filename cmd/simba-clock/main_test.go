package main

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/internal/pcap"
)

func TestClock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "clock.pcap")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w, err := pcap.NewWriter(f)
	if err != nil {
		t.Fatal(err)
	}
	// Метки из пакета Т1 №670380. Остальные поля синтетические.
	const sent = 1797336364255659005
	for i, tx := range []uint64{0, sent, sent - 5, sent - 9, sent + 1, 1797336364255983719, sent + 2, sent + 3} {
		b := make([]byte, 86)
		le := binary.LittleEndian
		le.PutUint32(b, 670375+uint32(i))
		le.PutUint16(b[4:], 86)
		le.PutUint16(b[6:], 9)
		le.PutUint64(b[8:], sent)
		le.PutUint64(b[16:], tx)
		le.PutUint32(b[24:], 11763)
		copy(b[28:], []byte{50, 0, 15, 0, 68, 77, 10, 0})
		if i == 7 {
			b[34] = 8
		}
		if err := w.WriteUDP(time.Unix(0, 0), [4]byte{}, [4]byte{239, 195, 20, 81}, 1, 20081, b); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	r, err := scan(path)
	if err != nil {
		t.Fatal(err)
	}
	c := r.Streams["239.195.20.81:20081/v10/11763"]
	if len(r.Streams) != 2 || c == nil || c.Packets != 7 || c.Zero != 1 || c.Equal != 1 || c.Inverted != 3 || c.MaxInversionNS != 324714 || c.MinPositiveDelayNS != 5 || c.Worst == nil || c.Worst.Seq != 670380 {
		t.Fatalf("report=%+v counts=%+v", r, c)
	}
}
