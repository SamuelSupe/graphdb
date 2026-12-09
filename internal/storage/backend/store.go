// Package backend defines the unified object storage backend contract,
// conditional write/delete invariants, and in-memory backend implementation.
package backend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	ErrNotFound                     = errors.New("object not found")
	ErrConflict                     = errors.New("object write conflict")
	ErrLeaseHeld                    = errors.New("writer lease is held")
	ErrConditionalWriteUnsupported  = errors.New("conditional write unsupported")
	ErrConditionalDeleteUnsupported = errors.New("conditional delete unsupported")
	ErrTenantDisabled               = errors.New("tenant disabled")
	ErrTenantDeleted                = errors.New("tenant deleted")
)

type ObjectInfo struct {
	Key          string
	Size         int64
	ETag         string
	LastModified time.Time
}

type ObjectMeta struct {
	Key          string
	ETag         string
	LastModified time.Time
	Exists       bool
}

type BeforeImage struct {
	Data []byte
	Meta ObjectMeta
}

type deleteGuardKey struct{}

// WithDeleteGuard attaches a delete-time validation callback evaluated right
// before an object is removed.
func WithDeleteGuard(ctx context.Context, guard func(key string) error) context.Context {
	if ctx == nil || guard == nil {
		return ctx
	}
	return context.WithValue(ctx, deleteGuardKey{}, guard)
}

// CheckDeleteGuard invokes any delete-time guard attached to ctx.
func CheckDeleteGuard(ctx context.Context, key string) error {
	if ctx == nil {
		return nil
	}
	if guard, _ := ctx.Value(deleteGuardKey{}).(func(string) error); guard != nil {
		return guard(key)
	}
	return nil
}

type PutCondition struct {
	before      *BeforeImage
	IfMatch     string
	IfNoneMatch bool
}

// WithBeforeImage attaches an optional pre-read image for rollback or fence
// verification without exposing internal fields across package boundaries.
func (c PutCondition) WithBeforeImage(data []byte, meta ObjectMeta) PutCondition {
	c.before = &BeforeImage{Data: data, Meta: meta}
	return c
}

// BeforeImage returns the attached before-image, if any.
func (c PutCondition) BeforeImage() *BeforeImage {
	return c.before
}

// ClearBeforeImage returns a copy of c without the attached before-image.
func (c PutCondition) ClearBeforeImage() PutCondition {
	c.before = nil
	return c
}

type ObjectStore interface {
	Get(ctx context.Context, key string) ([]byte, error)
	GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error)
	Put(ctx context.Context, key string, data []byte) error
	PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error)
	Delete(ctx context.Context, key string) error
	DeleteConditional(ctx context.Context, key string, condition PutCondition) error
	List(ctx context.Context, prefix string) ([]ObjectInfo, error)
}

func ContextErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

func ValidateKey(key string) error {
	if key == "" {
		return fmt.Errorf("object key is required")
	}
	return nil
}

func ValidateStrictKey(key string) error {
	if key == "" {
		return fmt.Errorf("object key is required")
	}
	if strings.ContainsRune(key, 0) || strings.Contains(key, "\\") || strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/") {
		return fmt.Errorf("invalid object key %q", key)
	}
	for _, part := range strings.Split(key, "/") {
		if part == "" || part == "." || part == ".." || len(part) > 255 {
			return fmt.Errorf("invalid object key %q", key)
		}
	}
	return nil
}

func CheckCondition(condition PutCondition, currentETag string, exists bool) error {
	if condition.IfNoneMatch && exists {
		return ErrConflict
	}
	if condition.IfMatch != "" {
		if !exists || currentETag != condition.IfMatch {
			return ErrConflict
		}
	}
	return nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// MemoryStore is an in-memory ObjectStore implementing conditional ETag,
// pagination, batch delete, and change-listener semantics for testing and dev.
type MemoryStore struct {
	mu               sync.RWMutex
	objects          map[string][]byte
	etags            map[string]string
	modified         map[string]time.Time
	listeners        map[uint64]func(string)
	removalListeners map[uint64]func(string, bool)
	listenerID       uint64
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		objects:  map[string][]byte{},
		etags:    map[string]string{},
		modified: map[string]time.Time{},
	}
}

func (s *MemoryStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ContextErr(ctx); err != nil {
		return nil, err
	}
	if err := ValidateKey(key); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	data, ok := s.objects[key]
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), data...), nil
}

func (s *MemoryStore) GetWithMeta(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if err := ContextErr(ctx); err != nil {
		return nil, ObjectMeta{Key: key}, err
	}
	if err := ValidateKey(key); err != nil {
		return nil, ObjectMeta{Key: key}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	data, ok := s.objects[key]
	if !ok {
		return nil, ObjectMeta{Key: key}, ErrNotFound
	}
	return append([]byte(nil), data...), ObjectMeta{
		Key:          key,
		ETag:         s.etags[key],
		LastModified: s.modified[key],
		Exists:       true,
	}, nil
}

func (s *MemoryStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	if err := ContextErr(ctx); err != nil {
		return ObjectMeta{Key: key}, err
	}
	if err := ValidateKey(key); err != nil {
		return ObjectMeta{Key: key}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.objects[key]; !ok {
		return ObjectMeta{Key: key}, ErrNotFound
	}
	return ObjectMeta{
		Key:          key,
		ETag:         s.etags[key],
		LastModified: s.modified[key],
		Exists:       true,
	}, nil
}

func (s *MemoryStore) Put(ctx context.Context, key string, data []byte) error {
	_, err := s.PutConditional(ctx, key, data, PutCondition{})
	return err
}

func (s *MemoryStore) PutConditional(ctx context.Context, key string, data []byte, condition PutCondition) (ObjectMeta, error) {
	if err := ContextErr(ctx); err != nil {
		return ObjectMeta{Key: key}, err
	}
	if err := ValidateKey(key); err != nil {
		return ObjectMeta{Key: key}, err
	}
	changed := false
	defer func() {
		if changed {
			s.changed(key, false)
		}
	}()
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.objects[key]
	currentETag := s.etags[key]
	currentMod := s.modified[key]
	if err := ContextErr(ctx); err != nil {
		return ObjectMeta{Key: key, ETag: currentETag, LastModified: currentMod, Exists: exists}, err
	}
	if err := CheckCondition(condition, currentETag, exists); err != nil {
		return ObjectMeta{Key: key, ETag: currentETag, LastModified: currentMod, Exists: exists}, err
	}
	changed = true
	now := time.Now().UTC()
	s.objects[key] = append([]byte(nil), data...)
	s.etags[key] = sha256Hex(data)
	if s.modified == nil {
		s.modified = map[string]time.Time{}
	}
	s.modified[key] = now
	return ObjectMeta{Key: key, ETag: s.etags[key], LastModified: now, Exists: true}, nil
}

func (s *MemoryStore) Delete(ctx context.Context, key string) error {
	return s.DeleteConditional(ctx, key, PutCondition{})
}

func (s *MemoryStore) DeleteConditional(ctx context.Context, key string, condition PutCondition) error {
	if err := ContextErr(ctx); err != nil {
		return err
	}
	if err := ValidateKey(key); err != nil {
		return err
	}
	changed := false
	defer func() {
		if changed {
			s.changed(key, true)
		}
	}()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ContextErr(ctx); err != nil {
		return err
	}
	if err := CheckDeleteGuard(ctx, key); err != nil {
		return err
	}
	exists := false
	currentETag := ""
	if _, ok := s.objects[key]; ok {
		exists = true
		currentETag = s.etags[key]
	}
	if err := CheckCondition(condition, currentETag, exists); err != nil {
		return err
	}
	changed = true
	delete(s.objects, key)
	delete(s.etags, key)
	delete(s.modified, key)
	return nil
}

func (s *MemoryStore) DeleteBatch(ctx context.Context, keys []string) error {
	if err := ContextErr(ctx); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	for _, key := range keys {
		if err := ValidateKey(key); err != nil {
			return err
		}
	}
	s.mu.Lock()
	for _, key := range keys {
		delete(s.objects, key)
		delete(s.etags, key)
		delete(s.modified, key)
	}
	s.mu.Unlock()
	for _, key := range keys {
		s.changed(key, true)
	}
	return nil
}

func (s *MemoryStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if err := ContextErr(ctx); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	items := make([]ObjectInfo, 0)
	for key, data := range s.objects {
		if err := ContextErr(ctx); err != nil {
			return nil, err
		}
		if strings.HasPrefix(key, prefix) {
			items = append(items, ObjectInfo{
				Key:          key,
				Size:         int64(len(data)),
				ETag:         s.etags[key],
				LastModified: s.modified[key],
			})
		}
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].Key < items[j].Key
	})
	return items, nil
}

func (s *MemoryStore) ListPage(ctx context.Context, prefix string, after string, limit int) ([]ObjectInfo, string, error) {
	items, err := s.List(ctx, prefix)
	if err != nil {
		return nil, "", err
	}
	start := sort.Search(len(items), func(i int) bool { return items[i].Key > after })
	items = items[start:]
	if limit <= 0 || len(items) <= limit {
		return items, "", nil
	}
	page := append([]ObjectInfo(nil), items[:limit]...)
	return page, page[len(page)-1].Key, nil
}

type memoryReadSeekCloser struct {
	*bytes.Reader
	etag string
}

func (memoryReadSeekCloser) Close() error         { return nil }
func (r memoryReadSeekCloser) ObjectETag() string { return r.etag }

func (s *MemoryStore) OpenReader(ctx context.Context, key string) (interface {
	io.Reader
	io.ReaderAt
	io.Seeker
	io.Closer
}, error) {
	if err := ContextErr(ctx); err != nil {
		return nil, err
	}
	if err := ValidateKey(key); err != nil {
		return nil, err
	}
	s.mu.RLock()
	data, ok := s.objects[key]
	etag := s.etags[key]
	s.mu.RUnlock()
	if !ok {
		return nil, ErrNotFound
	}
	return memoryReadSeekCloser{Reader: bytes.NewReader(data), etag: etag}, nil
}

func (s *MemoryStore) OnChange(listener func(string)) func() {
	s.mu.Lock()
	s.listenerID++
	id := s.listenerID
	if s.listeners == nil {
		s.listeners = make(map[uint64]func(string))
	}
	s.listeners[id] = listener
	s.mu.Unlock()
	return sync.OnceFunc(func() { s.mu.Lock(); delete(s.listeners, id); s.mu.Unlock() })
}

func (s *MemoryStore) OnChangeWithRemoval(listener func(string, bool)) func() {
	s.mu.Lock()
	s.listenerID++
	id := s.listenerID
	if s.removalListeners == nil {
		s.removalListeners = make(map[uint64]func(string, bool))
	}
	s.removalListeners[id] = listener
	s.mu.Unlock()
	return sync.OnceFunc(func() { s.mu.Lock(); delete(s.removalListeners, id); s.mu.Unlock() })
}

func (s *MemoryStore) changed(key string, removed bool) {
	s.mu.RLock()
	listeners := make([]func(string), 0, len(s.listeners))
	for _, listener := range s.listeners {
		listeners = append(listeners, listener)
	}
	removalListeners := make([]func(string, bool), 0, len(s.removalListeners))
	for _, listener := range s.removalListeners {
		removalListeners = append(removalListeners, listener)
	}
	s.mu.RUnlock()
	for _, listener := range listeners {
		listener(key)
	}
	for _, listener := range removalListeners {
		listener(key, removed)
	}
}
