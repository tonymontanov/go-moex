// Command spectra-sim запускает локальный счёт ED-6.27 для испытаний перезапуска клиента.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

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
	dir := flag.String("run-dir", "", "каталог 0700 или 02770 для локального Unix-сокета ED-6.27")
	lose := flag.Bool("lose-next-ack", false, "потерять первое подтверждение в режиме -run-dir")
	flag.Parse()
	var err error
	switch {
	case flag.NArg() != 0 || (*lose && *dir == ""):
		flag.Usage()
		os.Exit(2)
	case *dir != "":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		err = serveVenue(ctx, *dir, *lose)
	default:
		err = run(os.Stdin, os.Stdout)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
