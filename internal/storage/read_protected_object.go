package storage

import (
	"context"
	"errors"
	"sync"
)

type ReadProtectionConfig struct {
	MaxConcurrent int
	Singleflight  bool
}

type ReadProtectedObjectStore struct {
	Inner        ObjectStore
	limit        chan struct{}
	singleflight bool

	mu    sync.Mutex
	reads map[protectedReadKey]*readObjectCall
}

type protectedReadKey struct {
	key  string
	head bool
}

type indexRevalidationKey struct{}
type indexRevalidation struct {
	key   string
	share bool
}

func revalidatingIndex(ctx context.Context) indexRevalidation {
	if ctx == nil {
		return indexRevalidation{}
	}
	v, _ := ctx.Value(indexRevalidationKey{}).(indexRevalidation)
	return v
}

// Only an expiring immutable index entry can join a HEAD. A lease, manifest,
// GC decision or explicit health check always gets its own observation.
func (s *TenantStore) revalidateIndexMeta(ctx context.Context, key string) (ObjectMeta, error) {
	if ctx != nil && isImmutableDataPlaneKey(key) {
		ctx = context.WithValue(ctx, indexRevalidationKey{}, indexRevalidation{key: key, share: s.s3IndexOptimizations})
	}
	return objectMeta(ctx, s.Objects, key)
}

type readObjectCall struct {
	condition string
	done      chan struct{}
	data      []byte
	meta      ObjectMeta
	err       error
	canceled  bool
	joined    bool
}

func NewReadProtectedObjectStore(inner ObjectStore, config ReadProtectionConfig) *ReadProtectedObjectStore {
	store := &ReadProtectedObjectStore{Inner: inner, singleflight: config.Singleflight}
	if config.MaxConcurrent > 0 {
		store.limit = make(chan struct{}, config.MaxConcurrent)
	}
	if config.Singleflight {
		store.reads = map[protectedReadKey]*readObjectCall{}
	}
	return store
}

func (s *ReadProtectedObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	data, _, err := s.read(ctx, protectedReadKey{key: key})
	return data, err
}

func (s *ReadProtectedObjectStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	return s.read(ctx, protectedReadKey{key: key})
}

func (s *ReadProtectedObjectStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	req := protectedReadKey{key: key, head: true}
	if check := revalidatingIndex(ctx); s.singleflight && check.share && check.key == key {
		_, meta, err := s.read(ctx, req)
		return meta, err
	}
	_, meta, err := s.loadWithMeta(ctx, req)
	return meta, err
}

func (s *ReadProtectedObjectStore) Put(ctx context.Context, key string, data []byte) error {
	err := s.Inner.Put(ctx, key, data)
	s.invalidateRead(key)
	return err
}

func (s *ReadProtectedObjectStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	meta, err := s.Inner.PutConditional(ctx, key, data, condition)
	s.invalidateRead(key)
	return meta, err
}

func (s *ReadProtectedObjectStore) Delete(ctx context.Context, key string) error {
	err := s.Inner.Delete(ctx, key)
	s.invalidateRead(key)
	return err
}

func (s *ReadProtectedObjectStore) DeleteConditional(ctx context.Context, key string, condition PutCondition) error {
	err := s.Inner.DeleteConditional(ctx, key, condition)
	s.invalidateRead(key)
	return err
}

func (s *ReadProtectedObjectStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	release, err := s.acquireRead(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return s.Inner.List(ctx, prefix)
}

func (s *ReadProtectedObjectStore) read(ctx context.Context, req protectedReadKey) ([]byte, ObjectMeta, error) {
	if !s.singleflight {
		return s.loadWithMeta(ctx, req)
	}
	for {
		call, owner, err := s.beginRead(ctx, req)
		if err != nil {
			return nil, ObjectMeta{Key: req.key}, err
		}
		if !owner {
			select {
			case <-call.done:
				if call.canceled && ctx.Err() == nil {
					continue
				}
				return cloneReadCall(call)
			case <-ctx.Done():
				return nil, ObjectMeta{Key: req.key}, ctx.Err()
			}
		}
		return s.runReadOwner(ctx, req, call)
	}
}

func (s *ReadProtectedObjectStore) runReadOwner(ctx context.Context, req protectedReadKey, call *readObjectCall) ([]byte, ObjectMeta, error) {
	finished := false
	defer func() {
		if !finished {
			call.err = errors.New("object read aborted")
			s.finishRead(req, call)
		}
	}()
	call.data, call.meta, call.err = s.loadWithMeta(ctx, req)
	call.canceled = loadCanceledByContext(ctx, call.err)
	unique := s.finishRead(req, call)
	finished = true
	if unique {
		return call.data, call.meta, call.err
	}
	return cloneReadCall(call)
}

func (s *ReadProtectedObjectStore) loadWithMeta(ctx context.Context, req protectedReadKey) ([]byte, ObjectMeta, error) {
	release, err := s.acquireRead(ctx)
	if err != nil {
		return nil, ObjectMeta{Key: req.key}, err
	}
	defer release()
	if req.head {
		meta, err := objectMeta(ctx, s.Inner, req.key)
		return nil, meta, err
	}
	return s.Inner.GetWithMeta(ctx, req.key)
}

func (s *ReadProtectedObjectStore) acquireRead(ctx context.Context) (func(), error) {
	if s.limit == nil {
		return func() {}, nil
	}
	select {
	case s.limit <- struct{}{}:
		return func() { <-s.limit }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *ReadProtectedObjectStore) beginRead(ctx context.Context, req protectedReadKey) (*readObjectCall, bool, error) {
	if err := objectContextErr(ctx); err != nil {
		return nil, false, err
	}
	condition := manifestCondition(ctx, req.key)
	s.mu.Lock()
	defer s.mu.Unlock()
	// A normal GET can satisfy a version probe. A conditional GET may
	// have no body, and is shareable only with the same validator.
	if call := s.reads[req]; call != nil && (call.condition == "" || call.condition == condition) {
		call.joined = true
		return call, false, nil
	}
	call := &readObjectCall{done: make(chan struct{}), condition: condition}
	s.reads[req] = call
	return call, true, nil
}

func (s *ReadProtectedObjectStore) finishRead(req protectedReadKey, call *readObjectCall) bool {
	s.mu.Lock()
	if s.reads[req] == call {
		delete(s.reads, req)
	}
	unique := !call.joined
	s.mu.Unlock()
	close(call.done)
	return unique
}

func cloneReadCall(call *readObjectCall) ([]byte, ObjectMeta, error) {
	data := append([]byte(nil), call.data...)
	return data, call.meta, call.err
}

// A reader starting after a mutation must not join an older GET. Existing
// callers retain their own result; finishRead cannot remove a newer call.
func (s *ReadProtectedObjectStore) invalidateRead(key string) {
	s.mu.Lock()
	delete(s.reads, protectedReadKey{key: key})
	delete(s.reads, protectedReadKey{key: key, head: true})
	s.mu.Unlock()
}
