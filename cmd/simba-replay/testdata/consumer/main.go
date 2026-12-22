// Command consumer reads a T1 recording using only the public SDK.
package main

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"os"
	"time"

	"github.com/tonymontanov/go-moex/forts"
)

func main() {
	client := forts.NewSIMBAClient(forts.SIMBAClientConfig{Offline: true})
	client.Subscribe(42)
	var at time.Time
	var header [12]byte
	var buffer [65535]byte
	for {
		if _, err := io.ReadFull(os.Stdin, header[:]); err == io.EOF {
			break
		} else if err != nil {
			panic(err)
		}
		raw := buffer[:binary.LittleEndian.Uint16(header[2:])]
		if _, err := io.ReadFull(os.Stdin, raw); err != nil {
			panic(err)
		}
		at = time.Unix(0, int64(binary.LittleEndian.Uint64(header[4:])))
		if err := client.HandlePacket(forts.SIMBAPacket{
			Channel: forts.SIMBAChannel(header[0] - 81), Line: header[1], Received: at, Data: raw,
		}); err != nil {
			panic(err)
		}
	}
	client.EndOfInput()
	if err := json.NewEncoder(os.Stdout).Encode(client.Snapshot(42, at)); err != nil {
		panic(err)
	}
}
