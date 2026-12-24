package plaza

import (
	"context"
	"errors"
	"strings"
)

// Failure содержит только этап чтения, известное имя потока и числовой код.
// Текст ошибки SDK и значения полей сообщений в диагностику не попадают.
type Failure struct {
	Stage  string `json:"stage"`
	Stream Stream `json:"stream,omitempty"`
	Code   uint32 `json:"code,omitempty"`
}
type readFailure struct {
	detail Failure
	cause  error
}

func (f *readFailure) Error() string { return f.cause.Error() }
func (f *readFailure) Unwrap() error { return f.cause }

func failed(stage string, stream Stream, code uint32, err error) error {
	var inner *readFailure
	if errors.As(err, &inner) {
		if inner.detail.Stream != "" || stream == "" {
			return err
		}
		stage, code = inner.detail.Stage, inner.detail.Code
	}
	return &readFailure{Failure{stage, stream, code}, err}
}
func nativeFailure(op string, code uint32, err error) error {
	stage, name, _ := strings.Cut(op, " ")
	switch stage {
	case "env_open", "conn_new", "conn_open", "conn_getstate", "conn_process", "lsn_new", "lsn_open", "lsn_getstate", "lsn_getscheme", "check_new", "check_open", "check_state":
	default:
		stage = "decode"
	}
	return failed(stage, Stream(name), code, err)
}
func DescribeFailure(err error) Failure {
	var f *readFailure
	switch {
	case errors.Is(err, context.Canceled):
		return Failure{Stage: "cancelled"}
	case errors.Is(err, context.DeadlineExceeded):
		return Failure{Stage: "timeout"}
	case errors.As(err, &f):
		d := f.detail
		switch d.Stream {
		case Book, Trades, Positions, Participant, Clearing, Profile, Directory, FeeRate:
		default:
			d.Stream = ""
		}
		return d
	default:
		return Failure{Stage: "unavailable"}
	}
}
