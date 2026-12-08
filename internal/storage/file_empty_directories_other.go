//go:build !linux

package storage

import "io"

// Portable fallback retains live streaming readers between batches. On restart
// it replays a directory in bounded chunks, not the entire tree. Concurrent
// edits can change directory ordering; later complete passes revisit omissions.
func seekEmptyDirectoryFrame(frame *emptyDirectoryFrame) error { return nil }

func readEmptyDirectoryFrame(frame *emptyDirectoryFrame) ([]string, error) {
	if frame.replay < frame.Offset {
		names, err := frame.file.Readdirnames(int(min(32, frame.Offset-frame.replay)))
		frame.replay += int64(len(names))
		return nil, err
	}
	names, err := frame.file.Readdirnames(32)
	frame.Offset += int64(len(names))
	frame.replay = frame.Offset
	if len(names) != 0 && err == io.EOF {
		err = nil
	}
	return names, err
}
