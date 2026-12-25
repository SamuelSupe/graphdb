// Package partition stores immutable graph fragments and their replicated
// transaction state. Fragment roots never imply a graph-wide publication.
package partition

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/SamuelSupe/graphdb/v2/internal/storage"
)

const (
	pageEntries    = 64
	pageBytes      = 256 << 10
	MaxValueBytes  = 1 << 20
	MaxChanges     = 4096
	MaxChangeBytes = 8 << 20

	// A single incident-edge mutation can update several rows in the same
	// fragment. The transaction dependency and byte limits still apply.
	maxFragmentChanges = 32768
)

type Row struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value,omitempty"`
}

type Root struct {
	Hash  string `json:"hash,omitempty"`
	First string `json:"first,omitempty"`
	Last  string `json:"last,omitempty"`
	Count int64  `json:"count,omitempty"`
}

type treePage struct {
	Rows     []Row  `json:"rows,omitempty"`
	Children []Root `json:"children,omitempty"`
}

// Pages are reused only within one batched read. A process-wide cache would
// need coordination with GC, migration retirement and corruption detection.
type treeReadCache struct {
	pages map[Root]treePage
	bytes int
}

type Tree struct {
	balanceLeaves   bool
	balanceBranches bool
	cache           *treeReadCache
	logicalDigests  *LogicalDigestCache
	saved           func(context.Context, string) error
	onReplace       func(key string, oldVal, newVal json.RawMessage)
	Objects         storage.ObjectStore
	Prefix          string
}

func isLowerHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	var out [sha256.Size * 2]byte
	hex.Encode(out[:], sum[:])
	return string(out[:])
}

func validDigest(s string) bool {
	return isLowerHex(s, sha256.Size*2)
}

func (t Tree) pageKey(hash string) string { return t.Prefix + "/" + hash[:2] + "/" + hash }

func jsonStringEscapedBytes(s string) int {
	n := len(s)
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '\n' || c == '\r' || c == '\t' || c == '"' || c == '\\':
			n++
		case c < 0x20 || c == '<' || c == '>' || c == '&':
			n += 5
		case c == 0xe2 && i+2 < len(s) && s[i+1] == 0x80 && (s[i+2] == 0xa8 || s[i+2] == 0xa9):
			n += 3
		}
	}
	return n
}

func rowEncodedBytes(row Row) int {
	return jsonStringEscapedBytes(row.Key) + len(row.Value)
}

func branchChildBytes(child Root) int {
	return 112 + jsonStringEscapedBytes(child.First) + jsonStringEscapedBytes(child.Last)
}

func (root Root) validPageRef() bool {
	return validDigest(root.Hash) && root.Count > 0 && root.First != "" && root.First <= root.Last
}

func (c *treeReadCache) put(root Root, p treePage, encodedBytes int) {
	if c == nil {
		return
	}
	if _, exists := c.pages[root]; exists {
		return
	}
	// Encoded bytes bound retained strings/raw values; the extra terms cover
	// decoded slices, root keys and map entries. Stop caching when either cap fills.
	size := encodedBytes + 64*len(p.Rows) + 96*len(p.Children) + len(root.Hash) + len(root.First) + len(root.Last) + 128
	if len(c.pages) < 128 && c.bytes+size <= 4<<20 {
		if c.pages == nil {
			c.pages = make(map[Root]treePage)
		}
		c.pages[root] = p
		c.bytes += size
	}
}

func (t Tree) load(ctx context.Context, root Root) (treePage, error) {
	if !root.validPageRef() {
		return treePage{}, fmt.Errorf("%w: invalid fragment root", ErrPartitionCorrupt)
	}
	if err := ctx.Err(); err != nil {
		return treePage{}, err
	}
	if t.cache != nil {
		if page, ok := t.cache.pages[root]; ok {
			return page, nil
		}
	}
	p, data, err := t.loadWithData(ctx, root)
	if err != nil {
		return p, err
	}
	t.cache.put(root, p, len(data))
	return p, nil
}

func (t Tree) loadWithData(ctx context.Context, root Root) (treePage, []byte, error) {
	if !root.validPageRef() {
		return treePage{}, nil, fmt.Errorf("%w: invalid fragment root", ErrPartitionCorrupt)
	}
	if err := ctx.Err(); err != nil {
		return treePage{}, nil, err
	}
	data, err := t.Objects.Get(ctx, t.pageKey(root.Hash))
	return decodeTreePage(root, data, err)
}

func decodeTreePage(root Root, data []byte, err error) (treePage, []byte, error) {
	if errors.Is(err, storage.ErrNotFound) {
		return treePage{}, nil, fmt.Errorf("%w: required fragment page %s is missing", ErrPartitionCorrupt, root.Hash)
	}
	if err != nil {
		return treePage{}, nil, err
	}
	if sha256Hex(data) != root.Hash {
		return treePage{}, nil, fmt.Errorf("%w: fragment page checksum mismatch", ErrPartitionCorrupt)
	}
	var p treePage
	if !parseFastTreePage(data, root, &p) {
		if err := json.Unmarshal(data, &p); err != nil {
			return p, nil, fmt.Errorf("%w: malformed fragment page: %v", ErrPartitionCorrupt, err)
		}
	}
	var count int64
	first, last := "", ""
	if len(p.Children) > 0 && len(p.Rows) > 0 || len(p.Children) > pageEntries || len(p.Rows) > pageEntries {
		return p, nil, fmt.Errorf("%w: invalid fragment page shape", ErrPartitionCorrupt)
	}
	// Unmarshal validated each raw JSON value while decoding the page.
	for i, row := range p.Rows {
		if row.Key == "" || len(row.Value) == 0 || i > 0 && last >= row.Key {
			return p, nil, fmt.Errorf("%w: invalid fragment row ordering", ErrPartitionCorrupt)
		}
		if i == 0 {
			first = row.Key
		}
		last = row.Key
		count++
	}
	for i, child := range p.Children {
		if !validDigest(child.Hash) || child.Count <= 0 || child.First == "" || child.First > child.Last || i > 0 && last >= child.First {
			return p, nil, fmt.Errorf("%w: invalid fragment child ordering", ErrPartitionCorrupt)
		}
		if i == 0 {
			first = child.First
		}
		last = child.Last
		count += child.Count
	}
	if first != root.First || last != root.Last || count != root.Count {
		return p, nil, fmt.Errorf("%w: fragment root metadata mismatch", ErrPartitionCorrupt)
	}
	return p, data, nil
}

func (t Tree) save(ctx context.Context, p treePage) (Root, error) {
	if len(p.Rows) == 0 && len(p.Children) == 0 {
		return Root{}, nil
	}
	data, err := json.Marshal(p)
	if err != nil {
		return Root{}, err
	}
	root := Root{Hash: sha256Hex(data)}
	if len(p.Rows) > 0 {
		root.First, root.Last, root.Count = p.Rows[0].Key, p.Rows[len(p.Rows)-1].Key, int64(len(p.Rows))
	} else {
		root.First, root.Last = p.Children[0].First, p.Children[len(p.Children)-1].Last
		for _, child := range p.Children {
			root.Count += child.Count
		}
	}
	_, err = t.Objects.PutConditional(ctx, t.pageKey(root.Hash), data, storage.PutCondition{IfNoneMatch: true})
	if errors.Is(err, storage.ErrConflict) {
		existing, readErr := t.Objects.Get(ctx, t.pageKey(root.Hash))
		if readErr != nil {
			return Root{}, readErr
		}
		if !bytes.Equal(existing, data) {
			return Root{}, fmt.Errorf("immutable fragment page changed")
		}
		err = nil
	}
	if err == nil && t.saved != nil {
		err = t.saved(ctx, root.Hash)
	}
	if err == nil {
		t.cache.put(root, p, len(data))
	}
	return root, err
}

func (t Tree) Get(ctx context.Context, root Root, key string) (json.RawMessage, bool, error) {
	for depth := 0; root.Hash != ""; depth++ {
		if depth > 32 {
			return nil, false, fmt.Errorf("%w: fragment tree depth exceeded", ErrPartitionCorrupt)
		}
		if key < root.First || key > root.Last {
			return nil, false, nil
		}
		p, err := t.load(ctx, root)
		if err != nil {
			return nil, false, err
		}
		if len(p.Children) == 0 {
			i := sort.Search(len(p.Rows), func(i int) bool { return p.Rows[i].Key >= key })
			if i < len(p.Rows) && p.Rows[i].Key == key {
				return p.Rows[i].Value, true, nil
			}
			return nil, false, nil
		}
		i := sort.Search(len(p.Children), func(i int) bool { return p.Children[i].Last >= key })
		if i == len(p.Children) {
			return nil, false, nil
		}
		root = p.Children[i]
	}
	return nil, false, nil
}

// Scan visits keys in byte order, including start. Returning false releases
// the current page without decoding the rest of the tree.
func (t Tree) Scan(ctx context.Context, root Root, prefix, start string, visit func(Row) (bool, error)) error {
	var scan func(Root, int) (bool, error)
	scan = func(ref Root, depth int) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if ref.Hash == "" || ref.Last < start || ref.Last < prefix {
			return true, nil
		}
		if depth > 32 {
			return false, fmt.Errorf("%w: fragment tree depth exceeded", ErrPartitionCorrupt)
		}
		if ref.First >= prefix && !strings.HasPrefix(ref.First, prefix) {
			return false, nil
		}
		p, err := t.load(ctx, ref)
		if err != nil {
			return false, err
		}
		for _, child := range p.Children {
			more, err := scan(child, depth+1)
			if err != nil || !more {
				return more, err
			}
		}
		for _, row := range p.Rows {
			if row.Key < start || row.Key < prefix {
				continue
			}
			if !strings.HasPrefix(row.Key, prefix) {
				return false, nil
			}
			more, err := visit(row)
			if err != nil || !more {
				return more, err
			}
		}
		return true, nil
	}
	_, err := scan(root, 0)
	return err
}

// Update writes only paths touched by the batch. Empty values delete keys;
// callers retain the old immutable root until graph publication and GC agree.
func (t Tree) Update(ctx context.Context, root Root, changes []Row) (Root, error) {
	return t.updateRows(ctx, root, changes, MaxChanges)
}

func (t Tree) updateRows(ctx context.Context, root Root, changes []Row, maxChanges int) (Root, error) {
	if len(changes) > maxChanges {
		return Root{}, fmt.Errorf("%w: fragment change count exceeded", storage.ErrInvalidArgument)
	}
	edits := append([]Row(nil), changes...)
	sort.Slice(edits, func(i, j int) bool { return edits[i].Key < edits[j].Key })
	bytes := 0
	for i, row := range edits {
		bytes += len(row.Key) + len(row.Value)
		if row.Key == "" || len(row.Key) > 4096 || !utf8.ValidString(row.Key) || len(row.Value) > MaxValueBytes || len(row.Value) > 0 && !json.Valid(row.Value) || i > 0 && row.Key == edits[i-1].Key {
			return Root{}, fmt.Errorf("%w: invalid fragment change", storage.ErrInvalidArgument)
		}
	}
	if bytes > MaxChangeBytes {
		return Root{}, fmt.Errorf("%w: fragment change byte budget exceeded", storage.ErrInvalidArgument)
	}
	if len(edits) == 0 {
		return root, nil
	}
	refs, err := t.update(ctx, root, edits, 0)
	if err != nil {
		return Root{}, err
	}
	for len(refs) > 1 {
		refs, err = t.saveBranches(ctx, refs, true)
		if err != nil {
			return Root{}, err
		}
	}
	if len(refs) == 0 {
		return Root{}, nil
	}
	return refs[0], nil
}

func (t Tree) update(ctx context.Context, ref Root, edits []Row, depth int) ([]Root, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if depth > 32 {
		return nil, fmt.Errorf("%w: fragment tree depth exceeded", ErrPartitionCorrupt)
	}
	p := treePage{}
	if ref.Hash != "" {
		var err error
		p, err = t.load(ctx, ref)
		if err != nil {
			return nil, err
		}
	}
	if len(p.Children) > 0 {
		out := make([]Root, 0, len(p.Children)+1)
		touched := make([]bool, 0, len(p.Children)+1)
		at := 0
		hasShrink := false
		for i, child := range p.Children {
			end := len(edits)
			if i+1 < len(p.Children) {
				end = at + sort.Search(len(edits)-at, func(j int) bool { return edits[at+j].Key > child.Last })
			}
			if end == at {
				out = append(out, child)
				touched = append(touched, false)
			} else {
				next, err := t.update(ctx, child, edits[at:end], depth+1)
				if err != nil {
					return nil, err
				}
				for _, n := range next {
					if n.Count < child.Count {
						hasShrink = true
					}
					out = append(out, n)
					touched = append(touched, true)
				}
				if len(next) == 0 {
					hasShrink = true
				}
			}
			at = end
		}
		if t.balanceBranches && hasShrink && len(out) > 1 {
			var err error
			out, err = t.coalesceUnderfullChildren(ctx, out, touched)
			if err != nil {
				return nil, err
			}
		}
		return t.saveBranches(ctx, out, depth == 0)
	}
	rows := make([]Row, 0, len(p.Rows)+len(edits))
	i, j := 0, 0
	for i < len(p.Rows) || j < len(edits) {
		if j == len(edits) || i < len(p.Rows) && p.Rows[i].Key < edits[j].Key {
			rows = append(rows, p.Rows[i])
			i++
			continue
		}
		var oldVal json.RawMessage
		if i < len(p.Rows) && p.Rows[i].Key == edits[j].Key {
			oldVal = p.Rows[i].Value
			i++
		}
		if t.onReplace != nil {
			t.onReplace(edits[j].Key, oldVal, edits[j].Value)
		}
		if len(edits[j].Value) > 0 {
			rows = append(rows, edits[j])
		}
		j++
	}
	var refs []Root
	if t.balanceLeaves && ref.Hash != "" {
		if split := balancedLeafSplit(rows); split != 0 {
			left, err := t.save(ctx, treePage{Rows: rows[:split]})
			if err != nil {
				return nil, err
			}
			right, err := t.save(ctx, treePage{Rows: rows[split:]})
			if err != nil {
				return nil, err
			}
			return []Root{left, right}, nil
		}
	}
	for len(rows) > 0 {
		end, total := 0, 0
		for end < len(rows) && end < pageEntries {
			size := rowEncodedBytes(rows[end])
			if end > 0 && total+size > pageBytes {
				break
			}
			total += size
			end++
		}
		next, err := t.save(ctx, treePage{Rows: rows[:end]})
		if err != nil {
			return nil, err
		}
		refs = append(refs, next)
		rows = rows[end:]
	}
	return refs, nil
}

// Prefer two similarly populated leaves when an existing leaf overflows.
// Both halves must fit the original budgets, including the singleton exception
// for a large value. Bulk edits that need more leaves use the existing packing.
func balancedLeafSplit(rows []Row) int {
	if len(rows) < 2 || len(rows) > 2*pageEntries {
		return 0
	}
	total := 0
	for _, row := range rows {
		total += rowEncodedBytes(row)
	}
	if len(rows) <= pageEntries && total <= pageBytes {
		return 0
	}
	best, left := 0, 0
	middle := (len(rows) + 1) / 2
	for i, row := range rows[:len(rows)-1] {
		left += rowEncodedBytes(row)
		split := i + 1
		rightCount := len(rows) - split
		if split > pageEntries || rightCount > pageEntries ||
			(split > 1 && left > pageBytes) || (rightCount > 1 && total-left > pageBytes) {
			continue
		}
		if split <= middle || best == 0 {
			best = split
			continue
		}
		if split-middle < middle-best {
			best = split
		}
		break
	}
	return best
}

func (t Tree) coalesceUnderfullChildren(ctx context.Context, children []Root, touched []bool) ([]Root, error) {
	if len(children) < 2 {
		return children, nil
	}
	merged := make([]Root, 0, len(children))
	mergedTouched := make([]bool, 0, len(children))
	for i, child := range children {
		isTouched := i < len(touched) && touched[i]
		if len(merged) == 0 {
			merged = append(merged, child)
			mergedTouched = append(mergedTouched, isTouched)
			continue
		}
		prevIdx := len(merged) - 1
		if !isTouched && !mergedTouched[prevIdx] {
			merged = append(merged, child)
			mergedTouched = append(mergedTouched, false)
			continue
		}
		prev := merged[prevIdx]
		if prev.Count > pageEntries*pageEntries/4 && child.Count > pageEntries*pageEntries/4 {
			merged = append(merged, child)
			mergedTouched = append(mergedTouched, isTouched)
			continue
		}
		var leftPage, rightPage treePage
		var err error
		if mergedTouched[prevIdx] {
			leftPage, err = t.load(ctx, prev)
			if err != nil {
				return nil, err
			}
			if (len(leftPage.Children) == 0 && ((prev.Count > pageEntries/4 && child.Count > pageEntries/4) || prev.Count+child.Count > pageEntries)) ||
				len(leftPage.Children) >= pageEntries {
				merged = append(merged, child)
				mergedTouched = append(mergedTouched, isTouched)
				continue
			}
			rightPage, err = t.load(ctx, child)
			if err != nil {
				return nil, err
			}
		} else {
			rightPage, err = t.load(ctx, child)
			if err != nil {
				return nil, err
			}
			if (len(rightPage.Children) == 0 && ((prev.Count > pageEntries/4 && child.Count > pageEntries/4) || prev.Count+child.Count > pageEntries)) ||
				len(rightPage.Children) >= pageEntries {
				merged = append(merged, child)
				mergedTouched = append(mergedTouched, isTouched)
				continue
			}
			leftPage, err = t.load(ctx, prev)
			if err != nil {
				return nil, err
			}
		}
		if len(leftPage.Children) > 0 && len(rightPage.Children) > 0 &&
			(len(leftPage.Children) <= pageEntries/4 || len(rightPage.Children) <= pageEntries/4) &&
			len(leftPage.Children)+len(rightPage.Children) <= pageEntries {
			totalBytes := 0
			for _, c := range leftPage.Children {
				totalBytes += branchChildBytes(c)
			}
			for _, c := range rightPage.Children {
				totalBytes += branchChildBytes(c)
			}
			if totalBytes <= pageBytes {
				combined := make([]Root, 0, len(leftPage.Children)+len(rightPage.Children))
				combined = append(combined, leftPage.Children...)
				combined = append(combined, rightPage.Children...)
				ref, err := t.save(ctx, treePage{Children: combined})
				if err != nil {
					return nil, err
				}
				merged[prevIdx] = ref
				mergedTouched[prevIdx] = true
				continue
			}
		}
		if len(leftPage.Children) == 0 && len(rightPage.Children) == 0 &&
			(len(leftPage.Rows) <= pageEntries/4 || len(rightPage.Rows) <= pageEntries/4) &&
			len(leftPage.Rows)+len(rightPage.Rows) <= pageEntries {
			totalBytes := 0
			for _, row := range leftPage.Rows {
				totalBytes += rowEncodedBytes(row)
			}
			for _, row := range rightPage.Rows {
				totalBytes += rowEncodedBytes(row)
			}
			if totalBytes <= pageBytes {
				combined := make([]Row, 0, len(leftPage.Rows)+len(rightPage.Rows))
				combined = append(combined, leftPage.Rows...)
				combined = append(combined, rightPage.Rows...)
				ref, err := t.save(ctx, treePage{Rows: combined})
				if err != nil {
					return nil, err
				}
				merged[prevIdx] = ref
				mergedTouched[prevIdx] = true
				continue
			}
		}
		merged = append(merged, child)
		mergedTouched = append(mergedTouched, isTouched)
	}
	return merged, nil
}

func (t Tree) saveBranches(ctx context.Context, children []Root, allowUnwrap bool) ([]Root, error) {
	if !t.balanceBranches {
		var refs []Root
		for len(children) > 0 {
			if len(children) == 1 {
				refs = append(refs, children[0])
				break
			}
			end, total := 0, 0
			for end < len(children) && end < pageEntries {
				size := branchChildBytes(children[end])
				if end > 0 && total+size > pageBytes {
					break
				}
				total += size
				end++
			}
			ref, err := t.save(ctx, treePage{Children: children[:end]})
			if err != nil {
				return nil, err
			}
			refs = append(refs, ref)
			children = children[end:]
		}
		return refs, nil
	}
	if len(children) == 0 {
		return nil, nil
	}
	if len(children) == 1 {
		if allowUnwrap {
			return children, nil
		}
		ref, err := t.save(ctx, treePage{Children: children})
		if err != nil {
			return nil, err
		}
		return []Root{ref}, nil
	}
	groups := (len(children) + pageEntries - 1) / pageEntries
	base := len(children) / groups
	extra := len(children) % groups
	fitsBalanced := true
	offset := 0
	for g := 0; g < groups; g++ {
		size := base
		if g < extra {
			size++
		}
		total := 0
		for _, child := range children[offset : offset+size] {
			total += branchChildBytes(child)
		}
		if size > 1 && total > pageBytes {
			fitsBalanced = false
			break
		}
		offset += size
	}
	if fitsBalanced {
		refs := make([]Root, 0, groups)
		offset = 0
		for g := 0; g < groups; g++ {
			size := base
			if g < extra {
				size++
			}
			ref, err := t.save(ctx, treePage{Children: children[offset : offset+size]})
			if err != nil {
				return nil, err
			}
			refs = append(refs, ref)
			offset += size
		}
		return refs, nil
	}
	var refs []Root
	for len(children) > 0 {
		end, total := 0, 0
		for end < len(children) && end < pageEntries {
			size := branchChildBytes(children[end])
			if end > 0 && total+size > pageBytes {
				break
			}
			total += size
			end++
		}
		ref, err := t.save(ctx, treePage{Children: children[:end]})
		if err != nil {
			return nil, err
		}
		refs = append(refs, ref)
		children = children[end:]
	}
	return refs, nil
}
