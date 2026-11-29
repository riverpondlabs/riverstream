package record

import (
	"errors"
	"fmt"
)

var (
	// ErrCorrupt reports a record batch that is not a well-formed version 2
	// batch: a truncated header, a length that does not fit, a record that
	// does not consume the bytes it declares, or another message format
	// version.
	ErrCorrupt = errors.New("record: corrupt record batch")

	// ErrCRCMismatch reports a record batch whose CRC does not match its
	// contents.
	ErrCRCMismatch = errors.New("record: record batch CRC mismatch")

	// ErrTooLarge reports a batch whose decoded records would exceed the
	// size limit the caller set.
	ErrTooLarge = errors.New("record: decoded records exceed the size limit")

	// ErrUnknownCodec reports a batch compressed with a codec this package
	// does not know.
	ErrUnknownCodec = errors.New("record: unknown compression codec")

	// ErrEmptyBatch reports an attempt to build a batch without records.
	ErrEmptyBatch = errors.New("record: batch has no records")
)

// corruptf reports a malformed batch. The format string describes what is
// wrong, in the present tense ("record length 12 exceeds the 4 bytes left").
func corruptf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}
