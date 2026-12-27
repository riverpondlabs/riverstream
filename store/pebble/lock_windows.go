//go:build windows

package pebble

import (
	stderrors "errors"

	"golang.org/x/sys/windows"
)

// locked reports whether a failure to open a store is its directory lock
// being held, which a process holds while its store is open.
func locked(err error) bool {
	return stderrors.Is(err, windows.ERROR_LOCK_VIOLATION)
}
