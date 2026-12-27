package sqlite

import (
	"github.com/riverpondlabs/riverstream/internal/disk"
	"github.com/riverpondlabs/riverstream/store"
)

// Location says where the database is, as it is now: for a file, the
// directory it is in and the room left on the volume of it; for a memory
// database, nowhere on a disk.
func (b *Backend) Location() store.Location {
	if b.memory {
		return store.Location{Dir: memory, TotalBytes: -1, UsableBytes: -1}
	}
	total, usable := disk.Space(b.dir)
	return store.Location{Dir: b.dir, TotalBytes: total, UsableBytes: usable}
}
