package pebble

import (
	"github.com/riverpondlabs/riverstream/internal/disk"
	"github.com/riverpondlabs/riverstream/store"
)

// Location says where the store is, as it is now: the directory it is kept
// in, and the room left on the volume of it.
func (b *Backend) Location() store.Location {
	total, usable := disk.Space(b.dir)
	return store.Location{Dir: b.dir, TotalBytes: total, UsableBytes: usable}
}
