//go:build unix

package pebble

import (
	stderrors "errors"
	"syscall"
)

// locked reports whether a failure to open a store is its directory lock
// being held, which a process holds while its store is open.
func locked(err error) bool {
	return stderrors.Is(err, syscall.EWOULDBLOCK)
}
