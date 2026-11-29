//go:build windows

package sqlite

import "golang.org/x/sys/windows"

// diskSpace returns the size of the volume dir is on, and how much of it is
// free for this process. Both are -1 when the volume cannot be told of.
func diskSpace(dir string) (total, usable int64) {
	path, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return -1, -1
	}
	// What is free to this process is less than what is free when a quota
	// holds it back, and it is the room that can be used.
	var available, size, free uint64
	if err := windows.GetDiskFreeSpaceEx(path, &available, &size, &free); err != nil {
		return -1, -1
	}
	return int64(size), int64(available)
}
