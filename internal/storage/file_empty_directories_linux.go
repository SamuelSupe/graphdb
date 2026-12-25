//go:build linux

package storage

import (
	"errors"
	"io"

	"golang.org/x/sys/unix"
)

// Persist the opaque directory cookie plus all names already fetched after it.
// ReadDirent avoids os.File's hidden read-ahead buffer when saving that cookie.
func seekEmptyDirectoryFrame(frame *emptyDirectoryFrame) error {
	_, err := frame.file.Seek(frame.Offset, io.SeekStart)
	return err
}

func readEmptyDirectoryFrame(frame *emptyDirectoryFrame) ([]string, error) {
	var buf [4096]byte
	var n int
	var err error
	for {
		n, err = unix.ReadDirent(int(frame.file.Fd()), buf[:])
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, io.EOF
	}
	_, _, names := unix.ParseDirent(buf[:n], -1, nil)
	frame.Offset, err = frame.file.Seek(0, io.SeekCurrent)
	return names, err
}
