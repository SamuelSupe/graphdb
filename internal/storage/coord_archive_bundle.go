package storage

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"path"
	"strconv"
	"strings"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
)

const (
	controlArchiveBundlesSubdir = "_bundles"
	controlArchiveBundleMagic   = "GARC1"
	controlArchiveBundleVersion = uint8(1)
	defaultArchiveBundleBytes   = 512 << 10 // 512 KiB max rollup bundle payload
)

type controlArchiveBundleEntry struct {
	ObjectKey string
	Rev       uint64
	Deleted   bool
	Data      []byte
}

func encodeControlArchiveBundle(entries []controlArchiveBundleEntry) []byte {
	est := 16
	for _, e := range entries {
		est += 20 + len(e.ObjectKey) + len(e.Data)
	}
	w := coord.BinWriter{B: make([]byte, 0, est)}
	w.B = append(w.B, controlArchiveBundleMagic...)
	w.U8(controlArchiveBundleVersion)
	w.U32(uint32(len(entries)))
	for _, e := range entries {
		w.Str(e.ObjectKey)
		w.U64(e.Rev)
		w.Bool(e.Deleted)
		w.Bytes(e.Data)
	}
	sum := crc32.ChecksumIEEE(w.B)
	w.B = binary.BigEndian.AppendUint32(w.B, sum)
	return w.B
}

func decodeControlArchiveBundle(raw []byte) ([]controlArchiveBundleEntry, error) {
	minLen := len(controlArchiveBundleMagic) + 1 + 4 + 4
	if len(raw) < minLen {
		return nil, fmt.Errorf("control archive bundle truncated (%d bytes)", len(raw))
	}
	if string(raw[:len(controlArchiveBundleMagic)]) != controlArchiveBundleMagic {
		return nil, fmt.Errorf("control archive bundle invalid magic")
	}
	payload := raw[:len(raw)-4]
	wantCRC := binary.BigEndian.Uint32(raw[len(raw)-4:])
	if crc32.ChecksumIEEE(payload) != wantCRC {
		return nil, fmt.Errorf("control archive bundle CRC mismatch")
	}
	rd := coord.BinReader{B: payload[len(controlArchiveBundleMagic):]}
	ver := rd.U8()
	if rd.Err != nil || ver != controlArchiveBundleVersion {
		return nil, fmt.Errorf("control archive bundle unsupported version %d", ver)
	}
	n := uint64(rd.U32())
	if rd.Err != nil {
		return nil, rd.Err
	}
	if n > uint64(len(rd.B)-rd.Pos)/17 {
		return nil, fmt.Errorf("control archive bundle count %d exceeds payload bounds", n)
	}
	out := make([]controlArchiveBundleEntry, 0, min(int(n), 4096))
	for range n {
		out = append(out, controlArchiveBundleEntry{
			ObjectKey: rd.Str(),
			Rev:       rd.U64(),
			Deleted:   rd.Bool(),
			Data:      rd.Bytes(),
		})
		if rd.Err != nil {
			return nil, rd.Err
		}
	}
	if rd.Pos != len(rd.B) {
		return nil, fmt.Errorf("control archive bundle trailing bytes")
	}
	return out, nil
}

func controlArchiveBundleKey(prefix string, maxRev uint64) string {
	var nonce [6]byte
	_, _ = rand.Read(nonce[:])
	name := fmt.Sprintf("r%020d-%s.arc", maxRev, hex.EncodeToString(nonce[:]))
	return path.Join(prefix, controlArchivesDirName, controlArchiveBundlesSubdir, name)
}

func parseControlArchiveBundleMaxRev(baseName string) (uint64, bool) {
	if !strings.HasPrefix(baseName, "r") || !strings.HasSuffix(baseName, ".arc") {
		return 0, false
	}
	stem := strings.TrimSuffix(strings.TrimPrefix(baseName, "r"), ".arc")
	revStr, _, ok := strings.Cut(stem, "-")
	if !ok || revStr == "" {
		return 0, false
	}
	rev, err := strconv.ParseUint(revStr, 10, 64)
	return rev, err == nil && rev > 0
}
