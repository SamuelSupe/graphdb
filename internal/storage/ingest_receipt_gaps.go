package storage

import "strings"

// Current and legacy forms of a batch, alias and alias used as a batch ID.
// Charge both bounds per interval and the two pagination keys up front.
const (
	maxReceiptGaps         = 6
	maxReceiptGapKey       = 1024
	receiptDirectoryCharge = receiptDirectoryBytes + 1024 + (2+2*maxReceiptGaps)*maxReceiptGapKey
)

type receiptGap struct{ after, before string }

// Coverage alone never proves absence. The same Bloom filter records
// subsequent writes and mutations racing each LIST, including ambiguous PUTs.
func (d *receiptDirectory) covers(key string) bool {
	if d.ready || key <= d.through {
		return true
	}
	for _, gap := range d.gaps[:d.seeks] {
		if gap.after != "" && key > gap.after && (gap.before == "" || key < gap.before) {
			return true
		}
	}
	return false
}

func (d *receiptDirectory) uncoveredReceiptKey(candidates []ingestRecordLookupCandidate) string {
	for _, c := range candidates {
		if len(c.key) <= maxReceiptGapKey && !d.covers(c.key) {
			return c.key
		}
	}
	return ""
}

// Nothing sorts between StartAfter and its first successor. Neither
// boundary is part of the interval, even on a truncated page.
func (d *receiptDirectory) rememberReceiptGap(prefix, after string, items []ObjectInfo, next string) {
	gap := receiptGap{after: strings.Clone(after)}
	switch len(items) {
	case 0:
		if next != "" {
			return
		}
	case 1:
		first := items[0].Key
		if !strings.HasPrefix(first, prefix) || first <= after || len(first) > maxReceiptGapKey || (next != "" && next != first) {
			return
		}
		gap.before = strings.Clone(first)
	default:
		return
	}
	d.gaps[d.seeks-1] = gap
}

// When half the bits are set, drop ALL old coverage before clearing bits.
// Relearn only the active tail. The source may now have millions of objects.
func (d *receiptDirectory) restartReceiptTail() {
	d.ready = false
	d.after, d.through = "", ""
	d.tailOnly = true
	d.seeks, d.pages, d.occupied = 0, 0, 0
	clear(d.gaps[:])
	clear(d.bits[:])
}
