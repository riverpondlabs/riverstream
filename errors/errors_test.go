package errors

import (
	stderrors "errors"
	"fmt"
	"testing"
)

func TestEveryCodeHasAName(t *testing.T) {
	if len(Codes) != len(codeNames)-1 {
		t.Fatalf("Codes lists %d codes, but codeNames has %d entries besides the first", len(Codes), len(codeNames)-1)
	}
	for i, code := range Codes {
		if int(code) != i+1 {
			t.Errorf("Codes[%d] = %d (%s), which is out of order", i, code, code)
		}
		if codeNames[code] == "" {
			t.Errorf("code %d has no name", code)
		}
	}
}

func TestZeroCodeIsNoCode(t *testing.T) {
	var code Code
	if code == Codes[0] || code.String() != "" {
		t.Errorf("the zero code is %q, and the first code is %q", code, Codes[0])
	}
	if Of(nil) != 0 || Of(stderrors.New("plain")) != 0 {
		t.Error("Of returns a code for an error that carries none")
	}
}

func TestErrorMessages(t *testing.T) {
	cause := stderrors.New("disk on fire")
	cases := []struct {
		err  error
		want string
	}{
		{New(UnknownStream, "stream %q", "orders"), `unknown stream: stream "orders"`},
		{Bare(UnknownStream), "unknown stream"},
		{Wrap(cause, Unavailable), "unavailable: disk on fire"},
		{Wrapf(cause, Unavailable, "append to %q", "orders"), `unavailable: append to "orders": disk on fire`},
		{UnknownStream, "unknown stream"},
	}
	for _, c := range cases {
		if got := c.err.Error(); got != c.want {
			t.Errorf("message = %q, want %q", got, c.want)
		}
	}
}

func TestErrorsIsMatchesTheCode(t *testing.T) {
	cause := stderrors.New("cause")
	err := Wrapf(fmt.Errorf("inner: %w", cause), UnknownPartition, "partition %d", 3)
	if !stderrors.Is(err, UnknownPartition) {
		t.Error("errors.Is does not match the code")
	}
	if stderrors.Is(err, UnknownStream) {
		t.Error("errors.Is matches another code")
	}
	if !stderrors.Is(err, cause) {
		t.Error("errors.Is does not reach the cause")
	}
	if got := Of(err); got != UnknownPartition {
		t.Errorf("Of = %v, want %v", got, UnknownPartition)
	}

	// A code on its own is an error that matches itself and nothing else.
	if !stderrors.Is(UnknownStream, UnknownStream) || stderrors.Is(UnknownStream, UnknownPartition) {
		t.Error("a code on its own does not work as a sentinel")
	}
}

func TestUnwrapReturnsTheCause(t *testing.T) {
	cause := stderrors.New("cause")
	if (*Error)(nil).Unwrap() != nil {
		t.Error("Unwrap of a nil error is not nil")
	}
	if New(UnknownStream, "x").Unwrap() != nil {
		t.Error("Unwrap of an error without a cause is not nil")
	}
	if got := stderrors.Unwrap(Wrap(cause, Unavailable)); got != cause {
		t.Errorf("errors.Unwrap = %v, want the cause", got)
	}
}

func TestErrorOfNilIsNotNil(t *testing.T) {
	var err *Error
	if err.Error() != "<nil>" {
		t.Errorf("a nil error prints %q", err.Error())
	}
}
