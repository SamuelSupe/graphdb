package partition

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"sort"
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

// MoveRoots is called during capture, before the home group admits writes.
// New pins can only refer to the current root. Old pins can renew only while
// they are still alive, so this plan includes every view eligible to resume.
func (s Store) MoveRoots(ctx context.Context, g Graph, id uint8, now time.Time) ([]Root, error) {
	roots := []Root{g.Roots[id]}
	seenRoots := map[Root]bool{g.Roots[id]: true}
	seenVersions := map[int64]bool{g.Version: true}
	err := s.walkObjects(ctx, s.pinPrefix(g.Tenant, g.Generation), func(object storage.ObjectInfo) error {
		var pin Pin
		if err := s.load(ctx, object.Key, &pin); err != nil {
			return err
		}
		if !now.Before(pin.KeepUntil) || !pin.KeepUntil.After(g.HistoryCutoff) || seenVersions[pin.Version] {
			return nil
		}
		view, err := s.Snapshot(ctx, g.Tenant, g.Generation, pin.Version)
		if err != nil {
			return err
		}
		seenVersions[pin.Version] = true
		root := view.Roots[id]
		if root.Hash != "" && !seenRoots[root] {
			roots = append(roots, root)
			seenRoots[root] = true
		}
		return nil
	})
	return roots, err
}

type movePageCursor struct {
	Root int   `json:"root"`
	Path []int `json:"path"`
}

// The cursor names the next DFS path, so each batch seeks through its ancestor
// chain without re-listing the partition or scanning discarded versions.
func (s Store) exportReachablePages(ctx context.Context, state DataState, raw string) (PageExport, error) {
	var cursor movePageCursor
	if raw != "" {
		data, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || json.Unmarshal(data, &cursor) != nil || cursor.Root < 0 ||
			cursor.Root >= len(state.CaptureViews) || len(cursor.Path) > 32 {
			return PageExport{}, invalid("invalid reachable move cursor")
		}
	}
	tree := s.Tree(state.Tenant, state.Generation, state.Partition)
	tree.cache = &treeReadCache{}
	out := PageExport{}
	bytes := 0
	seen := map[string]bool{}
	treeContainsRef := func(root, target Root) (bool, error) {
		cur := root
		for depth := 0; cur.Hash != ""; depth++ {
			if cur == target {
				return true, nil
			}
			if depth > 32 {
				return false, ErrPartitionCorrupt
			}
			if target.First < cur.First || target.Last > cur.Last {
				return false, nil
			}
			p, err := tree.load(ctx, cur)
			if err != nil {
				return false, err
			}
			if len(p.Children) == 0 {
				return false, nil
			}
			i := sort.Search(len(p.Children), func(i int) bool { return p.Children[i].Last >= target.First })
			if i == len(p.Children) || target.First < p.Children[i].First || target.Last > p.Children[i].Last {
				return false, nil
			}
			cur = p.Children[i]
		}
		return false, nil
	}
	seenInPriorViews := func(viewIdx int, target Root) (bool, error) {
		if viewIdx == 0 || target.Hash == "" {
			return false, nil
		}
		// Always check view 0 (the newest root) plus up to 16 immediately preceding views.
		start := max(0, viewIdx-16)
		if start > 0 {
			found, err := treeContainsRef(state.CaptureViews[0], target)
			if err != nil || found {
				return found, err
			}
		}
		for prev := viewIdx - 1; prev >= start; prev-- {
			found, err := treeContainsRef(state.CaptureViews[prev], target)
			if err != nil || found {
				return found, err
			}
		}
		return false, nil
	}
	for index := cursor.Root; index < len(state.CaptureViews); index++ {
		var visit func(Root, []int, []int) error
		visit = func(root Root, path, seek []int) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if root == (Root{}) && len(path) == 0 && len(seek) == 0 {
				return nil
			}
			if len(path) > 32 {
				return ErrPartitionCorrupt
			}
			if len(seek) == 0 {
				if seen[root.Hash] {
					return nil
				}
				if prior, err := seenInPriorViews(index, root); err != nil {
					return err
				} else if prior {
					seen[root.Hash] = true
					return nil
				}
			}
			var page treePage
			if len(seek) != 0 {
				var err error
				page, err = tree.load(ctx, root)
				if err != nil {
					return err
				}
			} else {
				var data []byte
				var err error
				page, data, err = tree.loadWithData(ctx, root)
				if err != nil {
					return err
				}
				if len(out.Objects) >= moveBatchPages || (bytes+len(data) > moveBatchBytes && len(out.Objects) > 0) {
					next, _ := json.Marshal(movePageCursor{Root: index, Path: path})
					out.Next = base64.RawURLEncoding.EncodeToString(next)
					return nil
				}
				out.Objects = append(out.Objects, PageObject{Hash: root.Hash, Data: data})
				bytes += len(data)
			}
			start := 0
			var childSeek []int
			if len(seek) != 0 {
				start, childSeek = seek[0], seek[1:]
				if start < 0 || start >= len(page.Children) {
					return invalid("invalid reachable move cursor path")
				}
			}
			for i := start; i < len(page.Children); i++ {
				if err := visit(page.Children[i], append(path, i), childSeek); err != nil {
					return err
				}
				if out.Next != "" {
					return nil
				}
				childSeek = nil
			}
			seen[root.Hash] = true
			return nil
		}
		if err := visit(state.CaptureViews[index], nil, cursor.Path); err != nil {
			return PageExport{}, err
		}
		if out.Next != "" {
			break
		}
		cursor.Path = nil
	}
	return out, nil
}
