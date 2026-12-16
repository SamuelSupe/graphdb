package storage

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/storage/backend"
)

var errGCPaused = errors.New("gc checkpoint paused")

type gcCheckpointRunner struct {
	options        GCOptions
	checkpoint     GCCheckpoint
	prefixSeen     map[string]struct{}
	started        time.Time
	visited        int
	bytes          int64
	lastVisitedKey string
	listing        *gcListingRequest
	readers        func() (gcReaderWatermark, error)
	// Only a few repeated boundaries need parsing; object keys are transient.
	// This fixed cache cannot grow with tenant size or candidate count.
	positions    [4]gcCheckpointPosition
	positionNext int
}

type gcListing struct {
	after, next string
	items       []ObjectInfo
	limit       int
	err         error
}

const (
	gcBatchDuration = 50 * time.Millisecond
	gcBatchBytes    = 16 << 20
	// S3 charges per listing. A fetched page may span multiple 512-object
	// lock slices, but never enlarges the amount of work in a slice.
	gcRemotePageSize = 1000
)

func newGCCheckpointRunner(options GCOptions) *gcCheckpointRunner {
	return &gcCheckpointRunner{
		options: options,
		started: time.Now(),
		checkpoint: GCCheckpoint{
			Cursor:     options.CheckpointCursor,
			MaxDeletes: options.MaxDeletes,
			DryRun:     options.DryRun,
		},
		prefixSeen: map[string]struct{}{},
	}
}

// Yield between objects, including ones that are retained rather than deleted.
// A single object is always allowed so a large object cannot stall the cursor.
func (r *gcCheckpointRunner) visit(object ObjectInfo) error {
	if r.options.listings == nil {
		r.checkpoint.VisitedObjects++
		r.recordObject(object.Key, "visited")
		return nil
	}
	if r.visited == 0 && r.options.remoteCandidates {
		// Fetching remote roots can exhaust the entire slice before the
		// first candidate, causing one new root scan per retained file.
		// Bound the candidate work independently, still yielding between
		// objects on the same time, count and byte budgets.
		r.started = time.Now()
	}
	if r.visitBudgetSpent() {
		if r.lastVisitedKey != "" && r.lastVisitedKey < object.Key && r.lastVisitedKey > r.checkpoint.Cursor {
			r.pauseAt(r.lastVisitedKey)
		} else {
			r.pauseBeforeObject(object.Key)
		}
		return errGCPaused
	}
	r.recordVisit(object)
	return nil
}

func (r *gcCheckpointRunner) visitBudgetSpent() bool {
	return r.visited > 0 && (r.visited >= 512 || r.bytes >= gcBatchBytes || (!r.options.deterministicTime && time.Since(r.started) >= gcBatchDuration))
}

func (r *gcCheckpointRunner) recordVisit(object ObjectInfo) {
	r.visited++
	r.checkpoint.VisitedObjects++
	r.recordObject(object.Key, "visited")
	r.bytes += object.Size
	if object.Key != "" {
		r.lastVisitedKey = object.Key
	}
}

func (r *gcCheckpointRunner) addPrefix(prefix string) {
	if prefix == "" {
		return
	}
	if _, ok := r.prefixSeen[prefix]; ok {
		return
	}
	r.prefixSeen[prefix] = struct{}{}
	r.checkpoint.ScannedPrefixes = append(r.checkpoint.ScannedPrefixes, prefix)
}

func (r *gcCheckpointRunner) readerWatermark() (gcReaderWatermark, error) {
	if r.readers == nil {
		return gcReaderWatermark{}, nil
	}
	return r.readers()
}

func (r *gcCheckpointRunner) deleteKey(ctx context.Context, objects ObjectStore, key string) (bool, error) {
	return r.deleteKeyWithCursor(ctx, objects, key, true)
}

func (r *gcCheckpointRunner) deleteKeyIgnoringCursor(ctx context.Context, objects ObjectStore, key string) (bool, error) {
	return r.deleteKeyWithCursor(ctx, objects, key, false)
}

func (r *gcCheckpointRunner) deleteExistingKeyIgnoringCursor(
	ctx context.Context,
	objects ObjectStore,
	key string,
) (bool, error) {
	exists, err := objectExists(withExpectedObjectNotFound(ctx), objects, key)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}
	return r.deleteKeyIgnoringCursor(ctx, objects, key)
}

func (r *gcCheckpointRunner) planExistingKeyIgnoringLimit(
	ctx context.Context,
	objects ObjectStore,
	key string,
) error {
	exists, err := objectExists(withExpectedObjectNotFound(ctx), objects, key)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	r.checkpoint.ScannedKeys++
	r.checkpoint.LastKey = key
	r.checkpoint.Planned++
	r.recordObject(key, "planned")
	r.checkpoint.PlannedKeys = append(r.checkpoint.PlannedKeys, key)
	return objectContextErr(ctx)
}

func (r *gcCheckpointRunner) deleteKeyWithCursor(ctx context.Context, objects ObjectStore, key string, honorCursor bool) (bool, error) {
	return r.deleteKeyWithCondition(ctx, objects, key, honorCursor, "")
}

func (r *gcCheckpointRunner) limitReached() bool {
	if r.options.MaxDeletes <= 0 {
		return false
	}
	return r.checkpoint.Deleted+r.checkpoint.Planned >= r.options.MaxDeletes
}

func (r *gcCheckpointRunner) pause() {
	r.checkpoint.Paused = true
	r.checkpoint.NextCursor = r.checkpoint.LastKey
}

func (r *gcCheckpointRunner) pauseAt(key string) {
	if key == "" {
		return
	}
	r.checkpoint.LastKey = key
	r.checkpoint.NextCursor = key
	r.checkpoint.Paused = true
}

func (r *gcCheckpointRunner) pauseBeforeObject(key string) {
	if key == "" {
		return
	}
	// Listing cursors are exclusive. A strict prefix of the current key makes
	// that task visible again without rescanning previously completed tasks.
	cursor := key[:len(key)-1]
	r.checkpoint.NextCursor = cursor
	r.checkpoint.Paused = true
}

func (r *gcCheckpointRunner) scanPageLimit() int {
	if r.options.MaxDeletes <= 0 {
		return 0
	}
	limit := 512
	if r.options.remoteCandidates {
		limit = gcRemotePageSize
	}
	return max(64, min(limit, r.options.MaxDeletes*2))
}

func (r *gcCheckpointRunner) pageCursor(prefix string) (string, bool) {
	cursor := r.options.CheckpointCursor
	if cursor == "" {
		return "", false
	}
	if strings.HasPrefix(cursor, prefix) {
		return cursor, false
	}
	return "", r.comparePositions(cursor, prefix) > 0
}

func (r *gcCheckpointRunner) listPage(ctx context.Context, objects ObjectStore, prefix string) ([]ObjectInfo, string, bool, error) {
	r.addPrefix(prefix)
	cursor, skip := r.pageCursor(prefix)
	if skip {
		delete(r.options.listings, prefix)
		return nil, "", true, nil
	}
	items, next, err := r.loadListing(ctx, objects, prefix, cursor, r.scanPageLimit())
	return items, next, false, err
}

func (r *gcCheckpointRunner) pauseAfterPage(next string) error {
	if r.checkpoint.Paused {
		return errGCPaused
	}
	if next == "" {
		return nil
	}
	r.pauseAt(next)
	return errGCPaused
}

func (r *gcCheckpointRunner) result() GCCheckpoint {
	out := r.checkpoint
	out.Completed = !out.Paused
	if r.options.orderedIndex {
		out.LastKey = encodeGCIndexFilePosition(out.LastKey)
		out.NextCursor = encodeGCIndexFilePosition(out.NextCursor)
	}
	return out
}

func gcPaused(err error) bool {
	return errors.Is(err, errGCPaused)
}

type gcCheckpointPosition struct {
	cursor string
	value  gcIndexPosition
}

// Receipt GC must not unlink a newer result published after validation.
func (r *gcCheckpointRunner) deleteKeyIfMatch(ctx context.Context, objects ObjectStore, key, etag string) (bool, error) {
	if etag == "" {
		r.deferRecheck(key)
		return false, nil
	}
	return r.deleteKeyWithCondition(ctx, objects, key, true, etag)
}

func (r *gcCheckpointRunner) deferRetiring(s *TenantStore, key string, modified, now time.Time, grace time.Duration) bool {
	until := s.gcRetirementDeadline(key, modified, now, grace, r.options.DryRun)
	if until.IsZero() {
		return false
	}
	r.deferRecheck(key)
	if r.options.remoteCandidates && !r.options.DryRun {
		cp := &r.checkpoint
		cp.DeferredGrace++
		if cp.GraceRetryAt.IsZero() || until.Before(cp.GraceRetryAt) {
			cp.GraceRetryAt = until
		}
	}
	return true
}

func (r *gcCheckpointRunner) deferRecheck(key string) {
	r.checkpoint.DeferredFiles++
	r.recordObject(key, "deferred_recheck")
}

func (r *gcCheckpointRunner) deleteKeyWithCondition(ctx context.Context, objects ObjectStore, key string, honorCursor bool, etag string) (bool, error) {
	if key == "" {
		return false, nil
	}
	if r.checkpoint.Paused {
		return false, errGCPaused
	}
	if honorCursor && r.checkpoint.Cursor != "" && r.comparePositions(key, r.checkpoint.Cursor) <= 0 {
		r.checkpoint.SkippedByCursor++
		return false, nil
	}
	if r.limitReached() {
		r.pause()
		return false, errGCPaused
	}
	r.checkpoint.ScannedKeys++
	r.checkpoint.LastKey = key
	// All retention paths preflight view protection, not only index files and
	// dry runs. Avoid filesystem permits and error spans for known deferrals.
	if r.deferPinnedKey(key) {
		return false, objectContextErr(ctx)
	}
	if _, err := r.readerWatermark(); err != nil {
		return false, err
	}
	if r.options.DryRun {
		r.checkpoint.Planned++
		r.recordObject(key, "planned")
		r.checkpoint.PlannedKeys = append(r.checkpoint.PlannedKeys, key)
		if r.limitReached() {
			r.pause()
		}
		return false, objectContextErr(ctx)
	}
	ctx = r.withDeleteGuard(ctx)
	if r.options.fenceCheck != nil {
		if err := r.options.fenceCheck(ctx); err != nil {
			return false, err
		}
	}
	var deleteErr error
	if v, _ := ctx.Value(gcViewKey{}).(*gcView); v != nil && !v.canDelete(key) {
		deleteErr = errGCViewPinned
	} else if etag != "" {
		deleteErr = objects.DeleteConditional(ctx, key, PutCondition{IfMatch: etag})
		if errors.Is(deleteErr, ErrConflict) || errors.Is(deleteErr, ErrConditionalDeleteUnsupported) {
			// A changed object must be revalidated. Never fall back to an
			// unconditional delete when the store cannot provide this fence.
			r.deferRecheck(key)
			return false, nil
		}
		if errors.Is(deleteErr, ErrNotFound) {
			return false, nil
		}
	} else {
		deleteErr = objects.Delete(ctx, key)
	}
	if err := deleteErr; err != nil {
		if errors.Is(err, errGCViewPinned) {
			// Delete rechecks under the directory barrier. A reader/root may
			// change between preflight and that check, or finish just after it.
			if !r.deferPinnedKey(key) {
				r.checkpoint.DeferredFiles++
				r.recordObject(key, "deferred_recheck")
			}
			return false, nil
		}
		r.checkpoint.FailedKeys = append(r.checkpoint.FailedKeys, key)
		return false, err
	}
	r.recordDeleted(ctx, key)
	if r.limitReached() {
		r.pause()
	}
	return true, objectContextErr(ctx)
}

func (r *gcCheckpointRunner) deferPinnedKey(key string) bool {
	blocked, epoch := r.options.view.deletionBlock(key)
	if blocked == gcDeletionAllowed {
		return false
	}
	r.checkpoint.DeferredFiles++
	if blocked == gcDeletionRootChanged {
		r.checkpoint.DeferredRootChanges++
		r.recordObject(key, "deferred_root_changed")
	} else {
		r.checkpoint.DeferredReadViews++
		r.recordObject(key, "deferred_read_view")
		v := r.options.view
		barrier := r.checkpoint.ReadViewBarrier
		// Most candidates share the same oldest reader. Retain one hint per
		// batch without allocating a barrier for every deferred file.
		if barrier == nil || barrier.runtime != v.runtime || barrier.gate != v.gate || epoch < barrier.epoch {
			r.checkpoint.ReadViewBarrier = barrier.Merge(&GCReadViewBarrier{runtime: v.runtime, gate: v.gate, epoch: epoch})
		}
	}
	return true
}

func (r *gcCheckpointRunner) comparePositions(a, b string) int {
	if r.options.orderedIndex {
		return r.parsedPosition(a).compare(r.parsedPosition(b))
	}
	return strings.Compare(a, b)
}

// Ordinary keys require no envelope decode and are never retained. Keep only
// encoded cursor boundaries, which recur throughout page search and deletion.
func (r *gcCheckpointRunner) parsedPosition(cursor string) gcIndexPosition {
	if !strings.Contains(cursor, gcIndexVersionsPath+gcIndexCursorMarker) {
		return gcIndexObjectPosition(cursor, false)
	}
	for _, entry := range r.positions {
		if entry.cursor == cursor {
			return entry.value
		}
	}
	position := parseGCIndexPosition(cursor)
	r.positions[r.positionNext] = gcCheckpointPosition{cursor: cursor, value: position}
	r.positionNext = (r.positionNext + 1) % len(r.positions)
	return position
}

func (r *gcCheckpointRunner) loadListing(ctx context.Context, objects ObjectStore, prefix, cursor string, limit int) ([]ObjectInfo, string, error) {
	if r.options.listings != nil {
		page, exists := r.options.listings[prefix]
		if !exists || page.limit != limit || r.comparePositions(cursor, page.after) < 0 || (page.next != "" && r.comparePositions(cursor, page.next) >= 0) {
			if r.options.deferListings {
				// Return to RunGC before enumerating directories. It releases the
				// tenant lock and reloads the roots in the next batch; candidates
				// alone never authorize a deletion.
				r.checkpoint.Paused = true
				r.checkpoint.NextCursor = r.checkpoint.LastKey
				if r.checkpoint.NextCursor == "" {
					r.checkpoint.NextCursor = r.options.CheckpointCursor
				}
				if cursor == "" && len(prefix) > 1 {
					boundary := prefix[:len(prefix)-1]
					if r.checkpoint.NextCursor == "" || r.comparePositions(r.checkpoint.NextCursor, boundary) < 0 {
						r.checkpoint.NextCursor = boundary
					}
				}
				r.listing = &gcListingRequest{prefix: prefix, after: cursor, limit: limit}
				return nil, "", errGCPaused
			}
			var err error
			page = gcListing{after: cursor, limit: limit}
			page.items, page.next, err = listObjectPage(r.options.candidateListingContext(ctx), objects, prefix, cursor, limit)
			if err != nil {
				return nil, "", err
			}
			r.options.listings[prefix] = page
		}
		if page.err != nil {
			return nil, "", page.err
		}
		start := sort.Search(len(page.items), func(i int) bool { return r.comparePositions(page.items[i].Key, cursor) > 0 })
		return page.items[start:], page.next, objectContextErr(ctx)
	}
	return listObjectPage(ctx, objects, prefix, cursor, limit)
}

func (r *gcCheckpointRunner) withDeleteGuard(ctx context.Context) context.Context {
	if r.options.view != nil {
		ctx = context.WithValue(ctx, gcViewKey{}, r.options.view)
	} else if ctxView, _ := ctx.Value(gcViewKey{}).(*gcView); ctxView != nil {
		r.options.view = ctxView
	}
	if view := r.options.view; view != nil {
		ctx = backend.WithDeleteGuard(ctx, func(k string) error {
			if !view.canDelete(k) {
				return errGCViewPinned
			}
			return nil
		})
	}
	return ctx
}

func (r *gcCheckpointRunner) recordDeleted(ctx context.Context, key string) {
	r.checkpoint.Deleted++
	if changes, _ := ctx.Value(gcFileChangesKey{}).(*gcFileChanges); changes != nil {
		changes.files.Add(1)
	}
	r.recordObject(key, "deleted")
	r.checkpoint.DeletedKeys = append(r.checkpoint.DeletedKeys, key)
}
