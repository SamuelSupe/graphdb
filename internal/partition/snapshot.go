package partition

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"

	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

// ValidateSnapshot reads a captured local replica, including uncommitted roots.
// Remote partitions are validated by their own replica snapshots.
func (s Store) ValidateSnapshot(ctx context.Context, group string) error {
	prefix := path.Join(s.Prefix, "control/graphs") + "/"
	type validatedPageKey struct {
		prefix string
		ref    Root
	}
	validatedPages := map[validatedPageKey]struct{}{}
	verifiedPageKeys := map[string]struct{}{}
	verifyPageObject := func(pages Tree, hash, label string) error {
		if !validDigest(hash) {
			return fmt.Errorf("invalid %s page digest", label)
		}
		pageKey := pages.pageKey(hash)
		if _, ok := verifiedPageKeys[pageKey]; ok {
			return nil
		}
		data, err := s.Objects.Get(ctx, pageKey)
		if err != nil {
			return err
		}
		if err := verifyObject(hash, data); err != nil {
			return err
		}
		verifiedPageKeys[pageKey] = struct{}{}
		return nil
	}
	var validateTree func(tree Tree, ref Root, depth int) error
	validateTree = func(tree Tree, ref Root, depth int) error {
		if ref.Hash == "" {
			return nil
		}
		if depth > 32 {
			return fmt.Errorf("%w: fragment tree depth exceeded", ErrPartitionCorrupt)
		}
		key := validatedPageKey{prefix: tree.Prefix, ref: ref}
		if _, ok := validatedPages[key]; ok {
			return nil
		}
		page, err := tree.load(ctx, ref)
		if err != nil {
			return err
		}
		for _, child := range page.Children {
			if err := validateTree(tree, child, depth+1); err != nil {
				return err
			}
		}
		validatedPages[key] = struct{}{}
		verifiedPageKeys[tree.pageKey(ref.Hash)] = struct{}{}
		return nil
	}
	validateRoot := func(tenant string, generation int64, id uint8, root Root) error {
		return validateTree(s.Tree(tenant, generation, id), root, 0)
	}
	verifiedData := map[string]struct{}{}
	validateRoots := func(view Graph, current Graph) error {
		for i, root := range view.Roots {
			if current.Partitions[i].Group != group {
				continue
			}
			dataKey := s.dataKey(view.Tenant, view.Generation, uint8(i))
			if _, ok := verifiedData[dataKey]; !ok {
				if _, err := s.Data(ctx, view.Tenant, view.Generation, uint8(i)); err != nil {
					if current.State == "initializing" && current.ConversionAttempt != 0 && root == (Root{}) && errors.Is(err, storage.ErrNotFound) {
						continue
					}
					return fmt.Errorf("required graph partition missing: %w", err)
				}
				verifiedData[dataKey] = struct{}{}
			}
			if err := validateRoot(view.Tenant, view.Generation, uint8(i), root); err != nil {
				return err
			}
		}
		return nil
	}
	verifiedViews := map[string]bool{}
	graphByTenant := map[string]Graph{}
	verifyView := func(g Graph, version int64) error {
		key := s.viewKey(g.Tenant, g.Generation, version)
		if verifiedViews[key] {
			return nil
		}
		view, err := s.Snapshot(ctx, g.Tenant, g.Generation, version)
		if err != nil {
			return err
		}
		if err := validateRoots(view, g); err != nil {
			return err
		}
		verifiedViews[key] = true
		return nil
	}
	checkedAbandoned := map[string]bool{}
	return s.walkObjects(ctx, prefix, func(object storage.ObjectInfo) error {
		key := object.Key
		if !strings.HasSuffix(key, ".json") {
			return nil
		}
		// Only the component after tenant and generation identifies the record family.
		parts := strings.SplitN(strings.TrimPrefix(key, prefix), "/", 4)
		var family string
		if len(parts) == 4 {
			family = parts[2]
			if generation, err := strconv.ParseInt(parts[1], 10, 64); err == nil && generation > 0 {
				scope := parts[0] + "/" + parts[1]
				abandoned, checked := checkedAbandoned[scope]
				if !checked {
					abandoned, err = s.isAbandoned(ctx, parts[0], generation)
					if err != nil {
						return err
					}
					checkedAbandoned[scope] = abandoned
				}
				if abandoned {
					return nil
				}
			}
		}
		var raw json.RawMessage
		if err := s.load(ctx, key, &raw); err != nil {
			return err
		}
		if strings.HasSuffix(key, "/state.json") {
			var state DataState
			if err := json.Unmarshal(raw, &state); err != nil {
				return err
			}
			if key != s.dataKey(state.Tenant, state.Generation, state.Partition) || state.Epoch == 0 {
				return fmt.Errorf("partition snapshot scope mismatch")
			}
			verifiedData[key] = struct{}{}
			if err := validateRoot(state.Tenant, state.Generation, state.Partition, state.Root); err != nil {
				return err
			}
			if state.GC != nil && state.GC.Phase != "cleanup" {
				if !validTokenID(state.GC.ID) {
					return fmt.Errorf("invalid partition GC identity")
				}
				for _, root := range state.GC.Stack {
					if err := validateRoot(state.Tenant, state.Generation, state.Partition, root); err != nil {
						return err
					}
				}
				if err := s.gcTree(state, "seen").Scan(ctx, state.GC.Seen, "", "", func(Row) (bool, error) { return true, nil }); err != nil {
					return err
				}
				pages := s.Tree(state.Tenant, state.Generation, state.Partition)
				verifyMarked := func(hash string) error {
					return verifyPageObject(pages, hash, "marked")
				}
				if len(state.GC.Pending) > gcPendingLimit || !state.GC.Buffered && len(state.GC.Pending) > 0 {
					return fmt.Errorf("invalid pending GC marks")
				}
				for i, hash := range state.GC.Pending {
					if i > 0 && state.GC.Pending[i-1] >= hash {
						return fmt.Errorf("invalid pending GC mark order")
					}
					if err := verifyMarked(hash); err != nil {
						return err
					}
				}
				if err := s.gcTree(state, "marks").Scan(ctx, state.GC.Marked, "", "", func(row Row) (bool, error) {
					return true, verifyMarked(row.Key)
				}); err != nil {
					return err
				}
			}
			if state.MoveVerify != nil {
				if err := validateRoot(state.Tenant, state.Generation, state.Partition, state.MoveVerify.Root); err != nil {
					return err
				}
			}
			if state.Capture != "" {
				if !validTokenID(state.Capture) {
					return fmt.Errorf("invalid partition delta capture identity")
				}
				for _, root := range state.CaptureViews {
					if err := validateRoot(state.Tenant, state.Generation, state.Partition, root); err != nil {
						return err
					}
				}
				pages := s.Tree(state.Tenant, state.Generation, state.Partition)
				if err := s.deltaTree(state.Tenant, state.Generation, state.Partition, state.Capture).Scan(ctx, state.CaptureRoot, "", "", func(row Row) (bool, error) {
					return true, verifyPageObject(pages, row.Key, "captured")
				}); err != nil {
					return err
				}
			}
			if state.Prepared != nil {
				if err := validateRoot(state.Tenant, state.Generation, state.Partition, state.Prepared.Base); err != nil {
					return err
				}
				if err := validateRoot(state.Tenant, state.Generation, state.Partition, state.Prepared.Root); err != nil {
					return err
				}
			}
		} else if strings.HasSuffix(key, "/graph.json") || family == "views" {
			var g Graph
			if err := json.Unmarshal(raw, &g); err != nil {
				return err
			}
			if g.Format != FormatVersion || storage.ValidateTenantID(g.Tenant) != nil || g.Generation <= 0 {
				return fmt.Errorf("invalid graph snapshot scope")
			}
			if family == "views" {
				if key != s.viewKey(g.Tenant, g.Generation, g.Version) {
					return fmt.Errorf("graph read view snapshot scope mismatch")
				}
				// Historical views without a live pin can remain until
				// pruning. A move intentionally omits their unreachable pages.
				return nil
			}
			if key != s.graphKey(g.Tenant) {
				return fmt.Errorf("graph control snapshot scope mismatch")
			}
			graphByTenant[g.Tenant] = g
			if err := validateRoots(g, g); err != nil {
				return err
			}
			if g.GC != nil && g.GC.Phase == "starting" {
				for _, version := range g.GC.Versions {
					if version != g.Version {
						if err := verifyView(g, version); err != nil {
							return err
						}
					}
				}
			}
			if g.Active != nil {
				for _, input := range g.Active.Inputs {
					if _, err := s.Input(ctx, g.Tenant, g.Generation, input); err != nil {
						return err
					}
				}
			}
		} else if family == "transactions" {
			var txn Transaction
			if err := json.Unmarshal(raw, &txn); err != nil {
				return err
			}
			if key != s.txnKey(txn.Tenant, txn.Generation, txn.Identity) {
				return fmt.Errorf("transaction snapshot scope mismatch")
			}
			for _, input := range txn.Inputs {
				if _, err := s.Input(ctx, txn.Tenant, txn.Generation, input); err != nil {
					return err
				}
			}
		} else if family == "pins" {
			var pin Pin
			if err := json.Unmarshal(raw, &pin); err != nil {
				return err
			}
			tenant := parts[0]
			if !validTokenID(pin.ID) || key != s.pinKey(tenant, pin.Generation, pin.ID) {
				return fmt.Errorf("read pin snapshot scope mismatch")
			}
			g, ok := graphByTenant[tenant]
			if !ok {
				var err error
				g, err = s.GetGraph(ctx, tenant)
				if err != nil {
					return err
				}
				graphByTenant[tenant] = g
			}
			if pin.Generation != g.Generation {
				return fmt.Errorf("read pin generation mismatch")
			}
			if pin.KeepUntil.After(g.HistoryCutoff) {
				if err := verifyView(g, pin.Version); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (s Store) walkObjects(ctx context.Context, prefix string, visit func(storage.ObjectInfo) error) error {
	if paged, ok := s.Objects.(interface {
		ListPage(context.Context, string, string, int) ([]storage.ObjectInfo, string, error)
	}); ok {
		cursor := ""
		for {
			objects, next, err := paged.ListPage(ctx, prefix, cursor, 128)
			if err != nil {
				return err
			}
			for _, object := range objects {
				if err := visit(object); err != nil {
					return err
				}
			}
			if next == "" {
				return nil
			}
			if next <= cursor {
				return fmt.Errorf("object listing made no progress")
			}
			cursor = next
		}
	}
	objects, err := s.Objects.List(ctx, prefix)
	if err != nil {
		return err
	}
	for _, object := range objects {
		if err := visit(object); err != nil {
			return err
		}
	}
	return nil
}

// verifyObject is shared by replica transfer and snapshot checks.
func verifyObject(key string, data []byte) error {
	base := path.Base(key)
	if !validDigest(base) || sha256Hex(data) != base {
		return fmt.Errorf("partition object checksum mismatch")
	}
	if len(data) == 0 {
		return errors.New("empty partition object")
	}
	return nil
}
