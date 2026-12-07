// Command spectra-sim запускает локальный счёт ED-6.27 для испытаний перезапуска клиента.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/tonymontanov/go-moex/forts/twimetest"
)

const account = "TEST001"
const instrument = 4750368

type reply struct {
	Event      string `json:"event"`
	TWIME      string `json:"twime,omitempty"`
	Account    string `json:"account,omitempty"`
	Instrument int32  `json:"instrument,omitempty"`
	Capture    string `json:"plaza_ndjson,omitempty"`
}

func run(in io.Reader, out io.Writer) error {
	sim, err := twimetest.ListenAccountGateway(account, instrument)
	if err != nil {
		return err
	}
	defer sim.Close()
	writer := json.NewEncoder(out)
	if err := writer.Encode(reply{Event: "ready", TWIME: sim.Addr(), Account: account, Instrument: instrument}); err != nil {
		return err
	}
	lines := bufio.NewScanner(in)
	for lines.Scan() {
		var message reply
		switch lines.Text() {
		case "snapshot":
			var capture bytes.Buffer
			if err := sim.WriteCapture(&capture); err != nil {
				return err
			}
			message = reply{Event: "snapshot", Capture: capture.String()}
		case "lose-next-ack":
			sim.LoseNextCreateAck()
			message.Event = "armed"
		case "quit":
			return nil
		default:
			message.Event = "unknown_command"
		}
		if err := writer.Encode(message); err != nil {
			return err
		}
	}
	return lines.Err()
}

func main() {
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
