package plaza

import (
	"context"
	"errors"
	"testing"
)

func TestDescribeFailure(t *testing.T) {
	raw := errors.New("private")
	for _, tt := range []struct {
		err  error
		want Failure
	}{
		{raw, Failure{Stage: "unavailable"}},
		{failed("event", Book, 0, nativeFailure("lsn_getscheme", 7, raw)), Failure{"lsn_getscheme", Book, 7}},
		{nativeFailure("lsn_new "+string(Trades), 42, raw), Failure{"lsn_new", Trades, 42}},
		{nativeFailure("secret private", 12, raw), Failure{"decode", "", 12}},
		{failed("apply", Participant, 0, context.Canceled), Failure{Stage: "cancelled"}},
	} {
		if got := DescribeFailure(tt.err); got != tt.want {
			t.Fatal(got)
		}
		if !errors.Is(tt.err, raw) && !errors.Is(tt.err, context.Canceled) {
			t.Fatal("утрачена причина")
		}
	}
}
