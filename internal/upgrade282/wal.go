package upgrade282

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"strconv"
	"strings"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

const (
	accepted = iota + 1
	prepared
	published
	finalized
	failed
)

// v2.8.2 archives walk each directory in lexical order. The checkpoint and
// durable tail precede the zero-padded segments, so only live IDs are needed.
// A retained terminal frame can legitimately outlive its accepted segment.
type walScan struct {
	pending                         map[string]bool
	through, next                   uint64
	tailStart, tailLast, tailOffset uint64
	tailSeen                        bool
}

func newWALScan() *walScan { return &walScan{pending: make(map[string]bool)} }

func (w *walScan) scan(key string, r io.Reader, size int64) error {
	switch key {
	case ".lock":
		return nil
	case ".checkpoint":
		if w.next != 0 || w.tailStart != 0 {
			return errors.New("out-of-order WAL checkpoint")
		}
		return w.checkpoint(r)
	case ".durable":
		if w.next != 0 {
			return errors.New("out-of-order WAL durable tail")
		}
		return w.durable(r, size)
	}
	name, ok := strings.CutSuffix(key, ".wal")
	start, err := strconv.ParseUint(name, 10, 64)
	if !ok || err != nil || len(name) != 20 || start == 0 ||
		(w.next != 0 && start != w.next) ||
		(w.next == 0 && w.through != 0 && start-1 > w.through) {
		return fmt.Errorf("invalid or discontinuous WAL segment %q", key)
	}
	w.next = start
	var offset uint64
	for {
		if start == w.tailStart && offset == w.tailOffset && w.next-1 == w.tailLast {
			w.tailSeen = true
		}
		if offset == uint64(size) {
			break
		}
		// Zero denotes an uninitialized stream. After wrapping it would
		// also allow the next segment to establish an unrelated new start.
		if w.next == math.MaxUint64 {
			return errors.New("ingest WAL sequence exhausted")
		}
		n, err := w.frame(r, uint64(size)-offset)
		if err != nil {
			return fmt.Errorf("ingest WAL LSN %d: %w", w.next, err)
		}
		offset += n
		w.next++
	}
	return nil
}

func (w *walScan) finish(required bool) error {
	if w.through != 0 && (w.tailStart == 0 || w.through > w.tailLast) {
		return errors.New("checkpoint exceeds durable WAL boundary")
	}
	if ((required || w.through != 0) && w.next == 0) ||
		(w.tailStart != 0 && !w.tailSeen) || (w.next != 0 && w.next <= w.through) {
		return errors.New("incomplete ingest WAL: recover v2.8.2 before taking a new archive")
	}
	if len(w.pending) != 0 {
		return fmt.Errorf("ingest WAL contains nonterminal requests (%d): drain v2.8.2 and repeat runtime-backup", len(w.pending))
	}
	return nil
}

type envelope struct {
	ID          string `json:"record_id"`
	Tenant      string `json:"tenant_id"`
	AcceptedLSN uint64 `json:"accepted_lsn"`
	Items       []struct {
		ID string `json:"record_id"`
	} `json:"items"`
}

func (w *walScan) frame(r io.Reader, remaining uint64) (uint64, error) {
	var h [20]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, err
	}
	be := binary.BigEndian
	kind, lsn, n := h[6], be.Uint64(h[8:16]), be.Uint32(h[16:])
	if string(h[:4]) != "GIWL" || be.Uint16(h[4:6]) != 1 || kind < accepted || kind > failed ||
		lsn != w.next || n > 64<<20 || uint64(n)+24 > remaining {
		return 0, errors.New("invalid frame header")
	}
	body := make([]byte, n+4)
	if _, err := io.ReadFull(r, body); err != nil {
		return 0, err
	}
	if crc32.Update(crc32.Checksum(h[:], crcTable), crcTable, body[:n]) != be.Uint32(body[n:]) {
		return 0, errors.New("frame checksum mismatch")
	}
	if lsn > w.through {
		var e envelope
		if err := json.Unmarshal(body[:n], &e); err != nil {
			return 0, err
		}
		if kind == prepared && len(e.Items) > 0 {
			for _, item := range e.Items {
				if item.ID == "" {
					return 0, errors.New("missing prepared record ID")
				}
				w.pending[item.ID] = true
			}
		} else {
			if e.ID == "" || kind == accepted && (e.Tenant == "" || w.pending[e.ID]) {
				return 0, errors.New("invalid WAL record identity")
			}
			switch kind {
			case finalized, failed:
				delete(w.pending, e.ID)
			case accepted, prepared, published:
				w.pending[e.ID] = true
			}
		}
	}
	return uint64(n) + 24, nil
}

func (w *walScan) checkpoint(r io.Reader) error {
	var expected [4]byte
	if _, err := io.ReadFull(r, expected[:]); err != nil {
		return err
	}
	sum := crc32.New(crcTable)
	d := json.NewDecoder(io.TeeReader(r, sum))
	// The v1 writer emits this exact field order. Decode envelopes one at a
	// time to avoid retaining all prepared requests in a large checkpoint.
	token := func(want any) bool { t, err := d.Token(); return err == nil && t == want }
	if !token(json.Delim('{')) || !token("version") || !token(float64(1)) ||
		!token("through_lsn") || d.Decode(&w.through) != nil || w.through == 0 ||
		!token("pending") || !token(json.Delim('[')) {
		return errors.New("invalid WAL checkpoint header")
	}
	for d.More() {
		var e envelope
		if d.Decode(&e) != nil || e.ID == "" || e.Tenant == "" || e.AcceptedLSN == 0 || e.AcceptedLSN > w.through || w.pending[e.ID] {
			return errors.New("invalid WAL checkpoint record")
		}
		w.pending[e.ID] = true
	}
	if !token(json.Delim(']')) || !token(json.Delim('}')) || d.Decode(new(any)) != io.EOF || sum.Sum32() != binary.BigEndian.Uint32(expected[:]) {
		return errors.New("invalid WAL checkpoint checksum or trailer")
	}
	return nil
}

func (w *walScan) durable(r io.Reader, size int64) error {
	bad := errors.New("invalid durable WAL boundary")
	if size != 88 && size != 36 {
		return bad
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return err
	}
	be := binary.BigEndian
	valid := func(b []byte, version byte) bool {
		return string(b[:4]) == "GIWD" && b[4] == version && b[5] <= 1 && crc32.Checksum(b[:len(b)-4], crcTable) == be.Uint32(b[len(b)-4:])
	}
	b := buf
	if size == 88 {
		// Clean v2.8.2 shutdown leaves two consecutive CRC-protected slots.
		// Leave salvage of a torn update to the source server.
		a, c := buf[:44], buf[44:]
		x, y := be.Uint64(a[8:]), be.Uint64(c[8:])
		if !valid(a, 2) || !valid(c, 2) || x%2 != 0 || y%2 != 1 || max(x, y)-min(x, y) != 1 {
			return bad
		}
		b = a
		if y > x {
			b = c
		}
	} else if !valid(b, 1) {
		return bad
	}
	if b[5] == 1 && w.through == 0 {
		return errors.New("required WAL checkpoint missing")
	}
	data := b[len(b)-28:]
	w.tailStart, w.tailOffset, w.tailLast = be.Uint64(data), be.Uint64(data[8:]), be.Uint64(data[16:])
	if w.tailStart == 0 || w.tailLast < w.tailStart-1 {
		return bad
	}
	return nil
}
