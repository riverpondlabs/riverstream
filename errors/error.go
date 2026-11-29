package errors

import (
	stderrors "errors"
	"fmt"
)

// Error is an error that carries a Code. The engine, the storage backends and
// their callers fail with it.
type Error struct {
	// Code names what went wrong.
	Code Code
	// Msg says what was being done when it went wrong, such as
	// `append to stream "orders" partition 3`.
	Msg string
	// Cause is the underlying failure, if there is one.
	Cause error
}

// New returns an Error with the code and a message.
func New(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// Bare returns an Error with only its code, for when the code says it all.
func Bare(code Code) *Error {
	return &Error{Code: code}
}

// Wrap returns an Error with the code and the cause, for when the cause says
// what went wrong.
func Wrap(cause error, code Code) *Error {
	return &Error{Code: code, Cause: cause}
}

// Wrapf returns an Error with the code, a message and the cause.
func Wrapf(cause error, code Code, format string, args ...any) *Error {
	return &Error{Code: code, Msg: fmt.Sprintf(format, args...), Cause: cause}
}

func (e *Error) Error() string {
	switch {
	case e == nil:
		return "<nil>"
	case e.Cause != nil && e.Msg != "":
		return e.Code.String() + ": " + e.Msg + ": " + e.Cause.Error()
	case e.Cause != nil:
		return e.Code.String() + ": " + e.Cause.Error()
	case e.Msg != "":
		return e.Code.String() + ": " + e.Msg
	default:
		return e.Code.String()
	}
}

// Unwrap returns the cause.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Is reports whether target is this error's code. It is what makes
// errors.Is(err, errors.UnknownStream) work.
func (e *Error) Is(target error) bool {
	if e == nil {
		return false
	}
	code, ok := target.(Code)
	return ok && code == e.Code
}

// Of returns the code an error carries, or zero if it carries none. It looks
// through wrapped errors.
func Of(err error) Code {
	for err != nil {
		if e, ok := err.(*Error); ok {
			return e.Code
		}
		err = stderrors.Unwrap(err)
	}
	return 0
}
