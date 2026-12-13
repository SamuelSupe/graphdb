package coord

import (
	"encoding/binary"
	"fmt"
	"time"
)

// BinWriter is a zero-reflection binary encoder shared by WAL, Snapshots, and RPC.
type BinWriter struct{ B []byte }

func (w *BinWriter) U8(v uint8) { w.B = append(w.B, v) }
func (w *BinWriter) Bool(v bool) {
	if v {
		w.B = append(w.B, 1)
	} else {
		w.B = append(w.B, 0)
	}
}
func (w *BinWriter) U32(v uint32)   { w.B = binary.BigEndian.AppendUint32(w.B, v) }
func (w *BinWriter) U64(v uint64)   { w.B = binary.BigEndian.AppendUint64(w.B, v) }
func (w *BinWriter) Str(s string)   { w.U32(uint32(len(s))); w.B = append(w.B, s...) }
func (w *BinWriter) Bytes(p []byte) { w.U32(uint32(len(p))); w.B = append(w.B, p...) }
func (w *BinWriter) Time(t time.Time) {
	if t.IsZero() {
		w.U64(0)
	} else {
		w.U64(uint64(t.UnixNano()))
	}
}
func (w *BinWriter) Entry(e Entry) {
	w.Str(e.Key)
	w.Bytes(e.Value)
	w.U64(e.Revision)
	w.Time(e.CreatedAt)
	w.Time(e.UpdatedAt)
	w.Time(e.ExpiresAt)
}

const leaseWireHasEndpointFlag = uint64(1) << 63

func (w *BinWriter) Lease(l Lease) {
	w.Str(l.Namespace)
	w.Str(l.OwnerID)
	w.Str(l.FenceToken)
	w.U64(uint64(l.FenceEpoch))
	w.Time(l.ExpiresAt)
	var updatedRaw uint64
	if !l.UpdatedAt.IsZero() {
		updatedRaw = uint64(l.UpdatedAt.UnixNano()) &^ leaseWireHasEndpointFlag
	}
	if l.OwnerEndpoint != "" {
		w.U64(updatedRaw | leaseWireHasEndpointFlag)
		w.Str(l.OwnerEndpoint)
	} else {
		w.U64(updatedRaw)
	}
}
func (w *BinWriter) Cond(c CASCondition) {
	var flags uint8
	if c.MustNotExist {
		flags |= 1
	}
	if c.MustExist {
		flags |= 2
	}
	if c.RequireFence != nil {
		flags |= 4
	}
	if c.Ephemeral {
		flags |= 8
	}
	w.U8(flags)
	w.U64(c.ExpectedRevision)
	if c.RequireFence != nil {
		w.Str(c.RequireFence.Namespace)
		w.Str(c.RequireFence.OwnerID)
		w.Str(c.RequireFence.FenceToken)
		w.U64(uint64(c.RequireFence.FenceEpoch))
	}
}

// BinReader is the zero-reflection binary decoder matching BinWriter.
type BinReader struct {
	B   []byte
	Pos int
	Err error
}

func (r *BinReader) U8() uint8 {
	if r.Err != nil || r.Pos+1 > len(r.B) {
		r.Err = fmt.Errorf("coord wire: truncated u8")
		return 0
	}
	v := r.B[r.Pos]
	r.Pos++
	return v
}
func (r *BinReader) Bool() bool { return r.U8() != 0 }
func (r *BinReader) U32() uint32 {
	if r.Err != nil || r.Pos+4 > len(r.B) {
		r.Err = fmt.Errorf("coord wire: truncated u32")
		return 0
	}
	v := binary.BigEndian.Uint32(r.B[r.Pos : r.Pos+4])
	r.Pos += 4
	return v
}
func (r *BinReader) U64() uint64 {
	if r.Err != nil || r.Pos+8 > len(r.B) {
		r.Err = fmt.Errorf("coord wire: truncated u64")
		return 0
	}
	v := binary.BigEndian.Uint64(r.B[r.Pos : r.Pos+8])
	r.Pos += 8
	return v
}
func (r *BinReader) Str() string {
	n := int(r.U32())
	if r.Err != nil || n < 0 || r.Pos+n > len(r.B) {
		r.Err = fmt.Errorf("coord wire: truncated str")
		return ""
	}
	s := string(r.B[r.Pos : r.Pos+n])
	r.Pos += n
	return s
}
func (r *BinReader) Bytes() []byte {
	n := int(r.U32())
	if r.Err != nil || n < 0 || r.Pos+n > len(r.B) {
		r.Err = fmt.Errorf("coord wire: truncated bytes")
		return nil
	}
	out := make([]byte, n)
	copy(out, r.B[r.Pos:r.Pos+n])
	r.Pos += n
	return out
}
func (r *BinReader) Time() time.Time {
	ns := int64(r.U64())
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}
func (r *BinReader) Entry() Entry {
	return Entry{
		Key: r.Str(), Value: r.Bytes(), Revision: r.U64(),
		CreatedAt: r.Time(), UpdatedAt: r.Time(), ExpiresAt: r.Time(),
	}
}
func (r *BinReader) Lease() Lease {
	l := Lease{
		Namespace:  r.Str(),
		OwnerID:    r.Str(),
		FenceToken: r.Str(),
		FenceEpoch: int64(r.U64()),
		ExpiresAt:  r.Time(),
	}
	updatedRaw := r.U64()
	hasEndpoint := updatedRaw&leaseWireHasEndpointFlag != 0
	updatedRaw &^= leaseWireHasEndpointFlag
	if updatedRaw != 0 {
		l.UpdatedAt = time.Unix(0, int64(updatedRaw)).UTC()
	}
	if hasEndpoint {
		l.OwnerEndpoint = r.Str()
	}
	return l
}
func (r *BinReader) Cond() CASCondition {
	flags := r.U8()
	c := CASCondition{MustNotExist: flags&1 != 0, MustExist: flags&2 != 0, Ephemeral: flags&8 != 0, ExpectedRevision: r.U64()}
	if flags&4 != 0 {
		c.RequireFence = &FenceCheck{
			Namespace: r.Str(), OwnerID: r.Str(), FenceToken: r.Str(), FenceEpoch: int64(r.U64()),
		}
	}
	return c
}
