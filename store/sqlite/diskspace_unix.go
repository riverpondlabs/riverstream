//go:build unix

package sqlite

import "golang.org/x/sys/unix"

// diskSpace returns the size of the volume dir is on, and how much of it is
// free for this process. Both are -1 when the volume cannot be told of.
func diskSpace(dir string) (total, usable int64) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return -1, -1
	}
	// The sizes are counted in blocks of the file system's own, which are
	// as long as it says.
	block := uint64(st.Bsize)
	return int64(st.Blocks * block), int64(st.Bavail * block)
}
