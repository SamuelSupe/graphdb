package storage

import (
	"container/list"
	"context"
	"sync"
)

type decodedLookupCache[T any] struct {
	mu         sync.Mutex
	max        int
	maxBytes   int64
	bytes      int64
	generation uint64
	data       map[string]*decodedLookupEntry[T]
	order      *list.List
	loading    map[string]*decodedLookupLoad[T]
	estimate   func(T) int64
}

type decodedLookupEntry[T any] struct {
	value T
	size  int64
	node  *list.Element
}

type decodedLookupLoad[T any] struct {
	done     chan struct{}
	value    T
	ok       bool
	err      error
	canceled bool
}

func (c *decodedLookupCache[T]) has(key string) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.data[key] != nil
}

func (c *decodedLookupCache[T]) load(
	ctx context.Context,
	key string,
	loader func() (T, bool, error),
) (T, bool, error) {
	if c == nil || c.max <= 0 || c.maxBytes <= 0 || key == "" {
		return loader()
	}
	for {
		c.mu.Lock()
		if entry := c.data[key]; entry != nil {
			c.order.MoveToBack(entry.node)
			value := entry.value
			c.mu.Unlock()
			return value, true, nil
		}
		if active := c.loading[key]; active != nil {
			c.mu.Unlock()
			select {
			case <-active.done:
				if active.canceled && ctx.Err() == nil {
					continue
				}
				return active.value, active.ok, active.err
			case <-ctx.Done():
				var zero T
				return zero, false, ctx.Err()
			}
		}
		active := &decodedLookupLoad[T]{done: make(chan struct{})}
		gen := c.generation
		c.loading[key] = active
		c.mu.Unlock()

		return func() (value T, ok bool, err error) {
			completed := false
			defer func() {
				c.mu.Lock()
				active.value, active.ok, active.err = value, ok, err
				// A panicking owner still releases waiters, which may retry.
				active.canceled = !completed || loadCanceledByContext(ctx, err)
				if c.loading[key] == active {
					delete(c.loading, key)
				}
				close(active.done)
				c.mu.Unlock()
			}()
			value, ok, err = loader()
			if err == nil && ok {
				value = c.putForGeneration(key, value, gen)
			}
			completed = true
			return
		}()
	}
}

func (c *decodedLookupCache[T]) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	clear(c.data)
	clear(c.loading)
	c.order.Init()
	c.bytes = 0
}

func (c *decodedLookupCache[T]) put(
	key string,
	value T,
) T {
	if c == nil || c.max <= 0 || c.maxBytes <= 0 || key == "" {
		return value
	}
	c.mu.Lock()
	gen := c.generation
	c.mu.Unlock()
	return c.putForGeneration(key, value, gen)
}

func (c *decodedLookupCache[T]) putForGeneration(
	key string,
	value T,
	gen uint64,
) T {
	if c == nil || c.max <= 0 || c.maxBytes <= 0 || key == "" {
		return value
	}
	size := c.estimate(value)
	if size > c.maxBytes {
		return value
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != gen {
		return value
	}
	if existing := c.data[key]; existing != nil {
		c.order.MoveToBack(existing.node)
		return existing.value
	}
	entry := &decodedLookupEntry[T]{value: value, size: size}
	entry.node = c.order.PushBack(key)
	c.data[key] = entry
	c.bytes += size
	for len(c.data) > c.max || c.bytes > c.maxBytes {
		front := c.order.Front()
		if front == nil {
			break
		}
		evictedKey := front.Value.(string)
		c.order.Remove(front)
		evicted := c.data[evictedKey]
		delete(c.data, evictedKey)
		c.bytes -= evicted.size
	}
	return value
}

func newDecodedLookupCache[T any](max int, maxBytes int64, estimate func(T) int64) *decodedLookupCache[T] {
	if max < 0 {
		max = 0
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	return &decodedLookupCache[T]{max: max, maxBytes: maxBytes, data: map[string]*decodedLookupEntry[T]{}, order: list.New(), loading: map[string]*decodedLookupLoad[T]{}, estimate: estimate}
}
