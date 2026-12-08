package storage

import (
	"context"
	"strings"
	"sync"
)

// A directory change freezes just its subtree while preparing retained files.
// Waiters release the global IO permit so the final rename cannot deadlock.
func (s *FileStore) lockDirectoryIOForKey(ctx context.Context, key string) (func(), error) {
	for {
		unlock, err := s.lockDirectoryIO(ctx)
		if err != nil || s.runtime == nil {
			return unlock, err
		}
		r := s.runtime
		r.mu.Lock()
		wait := s.directoryChangeLocked(key)
		r.mu.Unlock()
		if wait == nil {
			return unlock, nil
		}
		unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (s *FileStore) directoryChangeLocked(key string) <-chan struct{} {
	for prefix, done := range s.runtime.directoryChanges {
		if strings.HasPrefix(key, prefix) || strings.HasPrefix(prefix, key) {
			return done
		}
	}
	return nil
}

func (s *FileStore) beginDirectoryChange(ctx context.Context, key string) (func(), error) {
	release, err := s.beginLifecycleOperation(ctx)
	if err != nil || s.runtime == nil {
		return release, err
	}
	prefix := strings.TrimSuffix(key, "/") + "/"
	r := s.runtime
	for {
		unlock, err := s.lockDirectoryIOWeight(ctx, directoryIOCapacity)
		if err != nil {
			release()
			return nil, err
		}
		r.mu.Lock()
		wait := s.directoryChangeLocked(prefix)
		if wait == nil {
			if r.directoryChanges == nil {
				r.directoryChanges = make(map[string]chan struct{})
			}
			done := make(chan struct{})
			r.directoryChanges[prefix] = done
			var scans []<-chan struct{}
			for scan := range r.directoryScans {
				if strings.HasPrefix(scan.prefix, prefix) || strings.HasPrefix(prefix, scan.prefix) {
					scans = append(scans, scan.done)
				}
			}
			r.mu.Unlock()
			closeErr := s.closeReceiptDBs(prefix)
			unlock()
			s.gcEnumeration.invalidate(prefix)
			s.ingestReceiptHints.invalidatePrefix(prefix)
			finish := sync.OnceFunc(func() {
				s.queueReceiptDirectory(prefix)
				// Also discard sessions created while this replacement drained
				// old scans. No idle session holds a directory/lifecycle pin.
				s.gcEnumeration.invalidate(prefix)
				s.ingestReceiptHints.invalidatePrefix(prefix)
				r.mu.Lock()
				delete(r.directoryChanges, prefix)
				close(done)
				r.mu.Unlock()
				release()
			})
			if closeErr != nil {
				finish()
				return nil, closeErr
			}
			// Existing scans finish against the old directory; new overlapping
			// scans wait on done. Never hold the global gate while draining them.
			for _, scan := range scans {
				select {
				case <-scan:
				case <-ctx.Done():
					finish()
					return nil, ctx.Err()
				}
			}
			return finish, nil
		}
		r.mu.Unlock()
		unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			release()
			return nil, ctx.Err()
		}
	}
}

type fileDirectoryScan struct {
	prefix string
	done   chan struct{}
}

// A listing pins only overlapping directory replacements, not the global IO
// gate. Individual filesystem calls take short IO permits separately.
func (s *FileStore) beginDirectoryScan(ctx context.Context, prefix string) (func(), error) {
	unlock, err := s.lockDirectoryIOForKey(ctx, prefix)
	if err != nil || s.runtime == nil {
		return unlock, err
	}
	defer unlock()
	r := s.runtime
	scan := &fileDirectoryScan{prefix: prefix, done: make(chan struct{})}
	r.mu.Lock()
	if r.directoryScans == nil {
		r.directoryScans = make(map[*fileDirectoryScan]struct{})
	}
	r.directoryScans[scan] = struct{}{}
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		delete(r.directoryScans, scan)
		close(scan.done)
		r.mu.Unlock()
	}, nil
}
