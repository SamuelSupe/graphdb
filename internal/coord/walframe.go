package coord

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

const (
	FrameHeaderSize = 14 // 4 magic + 1 ver + 1 op + 4 payloadLen + 4 headerCRC
	FrameCRCSize    = 4
)

// WrapFrame encodes a 14-byte headerCRC-protected WAL frame followed by payload and full CRC32.
func WrapFrame(dst []byte, magic string, ver, op uint8, payload []byte) []byte {
	start := len(dst)
	total := FrameHeaderSize + len(payload) + FrameCRCSize
	if cap(dst)-start < total {
		grown := make([]byte, start, start+total)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+total]
	f := dst[start:]
	copy(f[0:4], magic)
	f[4], f[5] = ver, op
	binary.BigEndian.PutUint32(f[6:10], uint32(len(payload)))
	binary.BigEndian.PutUint32(f[10:14], crc32.ChecksumIEEE(f[0:10]))
	copy(f[FrameHeaderSize:], payload)
	binary.BigEndian.PutUint32(f[FrameHeaderSize+len(payload):], crc32.ChecksumIEEE(f[:FrameHeaderSize+len(payload)]))
	return dst
}

// VerifyFrameHeader validates magic, version, headerCRC, and returns (op, payloadLen).
func VerifyFrameHeader(h [FrameHeaderSize]byte, magic string, ver uint8, maxPayload int64) (uint8, int64, bool) {
	if string(h[0:4]) != magic || h[4] != ver ||
		crc32.ChecksumIEEE(h[0:10]) != binary.BigEndian.Uint32(h[10:14]) {
		return 0, 0, false
	}
	n := int64(binary.BigEndian.Uint32(h[6:10]))
	if n <= 0 || n > maxPayload {
		return 0, 0, false
	}
	return h[5], n, true
}

func WriteCRCFile(path string, payload []byte) error {
	buf := make([]byte, len(payload)+4)
	copy(buf, payload)
	binary.BigEndian.PutUint32(buf[len(payload):], crc32.ChecksumIEEE(payload))
	return AtomicWriteFile(path, buf)
}

func ReadCRCFile(path string, minPayload int, corruptErr error) ([]byte, bool, error) {
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if len(raw) < minPayload+4 {
		return nil, false, fmt.Errorf("%w: truncated %s", corruptErr, filepath.Base(path))
	}
	payload := raw[:len(raw)-4]
	if crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(raw[len(raw)-4:]) {
		return nil, false, fmt.Errorf("%w: CRC mismatch in %s", corruptErr, filepath.Base(path))
	}
	return payload, true, nil
}

func AtomicWriteFile(finalPath string, data []byte) error {
	dir := filepath.Dir(finalPath)
	f, err := os.CreateTemp(dir, filepath.Base(finalPath)+".tmp.*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := Fdatasync(f); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, finalPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	SyncDir(dir)
	return nil
}

func SyncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}
