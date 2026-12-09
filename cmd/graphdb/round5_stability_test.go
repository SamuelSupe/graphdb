package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	coordengine "github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
	coordraft "github.com/SamuelSupe/graphdb/v3/internal/coord/raft"
	"github.com/SamuelSupe/graphdb/v3/internal/storage"
)

type stubBackupStore struct {
	puts    atomic.Int32
	deletes atomic.Int32
}

func (s *stubBackupStore) Put(context.Context, string, []byte) error {
	s.puts.Add(1)
	return nil
}
func (s *stubBackupStore) Get(context.Context, string) ([]byte, error) { return nil, nil }
func (s *stubBackupStore) List(context.Context, string) ([]coordengine.BlobBackupInfo, error) {
	return nil, nil
}
func (s *stubBackupStore) Delete(context.Context, string) error {
	s.deletes.Add(1)
	return nil
}

// TestProp_Round5_DefaultRaftClusterIDAndGuardedBackup verifies P0-A5:
//  1. defaultRaftClusterID is identical for all nodes of the same cluster (regardless of peer order)
//     and distinct for two different Raft clusters aimed at the same S3 prefix.
//  2. guardedCoordBackupStore immediately halts S3 backup writes/deletes when owner guard conflicts.
func TestProp_Round5_DefaultRaftClusterIDAndGuardedBackup(t *testing.T) {
	clusterA1 := []coordraft.Peer{
		{ID: "n1", Endpoint: "http://10.0.0.1:9090"},
		{ID: "n2", Endpoint: "http://10.0.0.2:9090"},
		{ID: "n3", Endpoint: "http://10.0.0.3:9090"},
	}
	clusterA2 := []coordraft.Peer{
		{ID: "n3", Endpoint: "http://10.0.0.3:9090/"},
		{ID: "n1", Endpoint: "http://10.0.0.1:9090"},
		{ID: "n2", Endpoint: "http://10.0.0.2:9090"},
	}
	clusterB := []coordraft.Peer{
		{ID: "n1", Endpoint: "http://10.0.1.1:9090"},
		{ID: "n2", Endpoint: "http://10.0.1.2:9090"},
		{ID: "n3", Endpoint: "http://10.0.1.3:9090"},
	}

	idA1 := defaultRaftClusterID("prod", clusterA1)
	idA2 := defaultRaftClusterID("prod", clusterA2)
	idB := defaultRaftClusterID("prod", clusterB)
	if idA1 != idA2 {
		t.Fatalf("same cluster different peer ordering gave different IDs: %q vs %q", idA1, idA2)
	}
	if idA1 == idB {
		t.Fatalf("distinct Raft clusters on same prefix collided on ClusterID %q", idA1)
	}

	base := &stubBackupStore{}
	allowed := true
	guarded := guardedCoordBackupStore{base: base, allow: func() bool { return allowed }}
	if err := guarded.Put(context.Background(), "k1", []byte("v1")); err != nil || base.puts.Load() != 1 {
		t.Fatalf("expected allowed Put to succeed, err=%v puts=%d", err, base.puts.Load())
	}
	allowed = false
	if err := guarded.Put(context.Background(), "k2", []byte("v2")); !errors.Is(err, storage.ErrCoordOwnerConflict) {
		t.Fatalf("expected ErrCoordOwnerConflict on conflicted Put, got %v", err)
	}
	if err := guarded.Delete(context.Background(), "k1"); !errors.Is(err, storage.ErrCoordOwnerConflict) {
		t.Fatalf("expected ErrCoordOwnerConflict on conflicted Delete, got %v", err)
	}
	if base.puts.Load() != 1 || base.deletes.Load() != 0 {
		t.Fatalf("conflicted backup leaked mutations: puts=%d deletes=%d", base.puts.Load(), base.deletes.Load())
	}
}
