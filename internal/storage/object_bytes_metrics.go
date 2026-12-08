package storage

import (
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"syscall"
)

const (
	byteRemovalReplaced = iota
	byteRemovalDeleted
)

// Process-local mutation counters, not an inventory. Reuse publication lengths
// and existing lstat metadata; collecting these metrics never walks directories.
// Logical path sizes intentionally count hard-link aliases independently.
type objectByteMetrics struct {
	written       [len(inodeKinds)]atomic.Uint64
	linked        [len(inodeKinds)]atomic.Uint64
	removed       [len(inodeKinds)][2]atomic.Uint64
	sharedUnlinks [len(inodeKinds)][2]atomic.Uint64
}

func (s *FileStore) recordObjectBytesPublished(key string, previous os.FileInfo, size int64) {
	if size > 0 {
		s.inodes.objectBytes.written[inodeObjectKind(key)].Add(uint64(size))
	}
	s.recordObjectBytesRemoved(key, previous, byteRemovalReplaced)
}

func (s *FileStore) recordObjectBytesRemoved(key string, previous os.FileInfo, reason int) {
	if previous == nil || previous.Size() <= 0 {
		return
	}
	kind, size := inodeObjectKind(key), uint64(previous.Size())
	s.inodes.objectBytes.removed[kind][reason].Add(size)
	if stat, ok := previous.Sys().(*syscall.Stat_t); ok && stat.Nlink > 1 {
		// This unlink was observed to have another hard link. It must not be
		// interpreted as evidence that the underlying data blocks were freed.
		s.inodes.objectBytes.sharedUnlinks[kind][reason].Add(size)
	}
}

func (m *objectByteMetrics) write(w io.Writer) {
	fmt.Fprint(w, "# HELP graphdb_local_object_bytes_added_total Logical object bytes published or linked since process start, including replacement payloads; not disk inventory or physical IO.\n# TYPE graphdb_local_object_bytes_added_total counter\n")
	for k, kind := range inodeKinds {
		fmt.Fprintf(w, "graphdb_local_object_bytes_added_total{kind=%q,method=\"written\"} %d\n", kind, m.written[k].Load())
		fmt.Fprintf(w, "graphdb_local_object_bytes_added_total{kind=%q,method=\"linked\"} %d\n", kind, m.linked[k].Load())
	}
	fmt.Fprint(w, "# HELP graphdb_local_object_bytes_removed_total Logical object bytes unlinked by successful replacement or deletion since process start; includes historical objects and does not guarantee block reclamation.\n# TYPE graphdb_local_object_bytes_removed_total counter\n")
	for k, kind := range inodeKinds {
		for r, reason := range []string{"replaced", "deleted"} {
			fmt.Fprintf(w, "graphdb_local_object_bytes_removed_total{kind=%q,reason=%q} %d\n", kind, reason, m.removed[k][r].Load())
		}
	}
	fmt.Fprint(w, "# HELP graphdb_local_object_shared_unlink_bytes_total Subset of removed logical bytes whose pre-unlink metadata showed multiple hard links; these unlinks do not prove physical space was freed.\n# TYPE graphdb_local_object_shared_unlink_bytes_total counter\n")
	for k, kind := range inodeKinds {
		for r, reason := range []string{"replaced", "deleted"} {
			fmt.Fprintf(w, "graphdb_local_object_shared_unlink_bytes_total{kind=%q,reason=%q} %d\n", kind, reason, m.sharedUnlinks[k][r].Load())
		}
	}
}
