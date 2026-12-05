package codec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
)

func ContentHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type trimTrailingNewlineWriter struct {
	dst        io.Writer
	hasPending bool
	pending    byte
}

func (w *trimTrailingNewlineWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.hasPending {
		var b [1]byte
		b[0] = w.pending
		if _, err := w.dst.Write(b[:]); err != nil {
			return 0, err
		}
		w.hasPending = false
	}
	if len(p) > 1 {
		if _, err := w.dst.Write(p[:len(p)-1]); err != nil {
			return 0, err
		}
	}
	w.pending = p[len(p)-1]
	w.hasPending = true
	return len(p), nil
}

func (w *trimTrailingNewlineWriter) flush() error {
	if w.hasPending && w.pending != '\n' {
		var b [1]byte
		b[0] = w.pending
		_, err := w.dst.Write(b[:])
		w.hasPending = false
		return err
	}
	w.hasPending = false
	return nil
}

// HashJSON computes sha256(json.Marshal(value)) by streaming through
// json.NewEncoder without materializing the full JSON buffer in memory.
func HashJSON(value any) (string, error) {
	h := sha256.New()
	tw := trimTrailingNewlineWriter{dst: h}
	if err := json.NewEncoder(&tw).Encode(value); err != nil {
		return "", err
	}
	if err := tw.flush(); err != nil {
		return "", err
	}
	var sum [sha256.Size]byte
	return hex.EncodeToString(h.Sum(sum[:0])), nil
}
