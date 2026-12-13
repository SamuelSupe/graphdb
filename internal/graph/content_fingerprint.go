package graph

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"hash"
)

type trackedFingerprint struct {
	exists bool
	value  [sha256.Size]byte
}

type logicalHashUpdate struct {
	key    string
	exists bool
	entry  logicalHashEntry
}

type mutationFingerprintTracker struct {
	graph         *Graph
	enc           *logicalJSONEncoder
	ciTypes       map[string]trackedFingerprint
	entities      map[string]trackedFingerprint
	relationTypes map[string]trackedFingerprint
	edges         map[string]trackedFingerprint
	err           error
}

func (g *Graph) ContentFingerprint() (string, error) {
	if err := g.ensureContentFingerprint(); err != nil {
		return "", err
	}
	fingerprint, _ := g.contentFingerprintState()
	return hex.EncodeToString(fingerprint[:]), nil
}

func (g *Graph) ensureContentFingerprint() error {
	g.contentFingerprintMu.Lock()
	defer g.contentFingerprintMu.Unlock()
	if g.contentFingerprintReady {
		return nil
	}
	enc := newLogicalJSONEncoder()
	var fingerprint [sha256.Size]byte
	for key, value := range g.CITypes {
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		xorFingerprint(&fingerprint, enc.fingerprintBytes("ci_type", key, data))
	}
	for key, value := range g.Entities.All() {
		data, err := enc.encodeEntity(value)
		if err != nil {
			return err
		}
		xorFingerprint(&fingerprint, enc.fingerprintBytes("entity", key, data))
	}
	for key, value := range g.RelationTypes {
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		xorFingerprint(&fingerprint, enc.fingerprintBytes("relation_type", key, data))
	}
	for key, value := range g.Edges.All() {
		data, err := enc.encodeEdge(value)
		if err != nil {
			return err
		}
		xorFingerprint(&fingerprint, enc.fingerprintBytes("edge", key, data))
	}
	g.contentFingerprint = fingerprint
	g.contentFingerprintReady = true
	return nil
}

func (g *Graph) contentFingerprintState() ([sha256.Size]byte, bool) {
	g.contentFingerprintMu.Lock()
	defer g.contentFingerprintMu.Unlock()
	return g.contentFingerprint, g.contentFingerprintReady
}

func newMutationFingerprintTracker(g *Graph) *mutationFingerprintTracker {
	return &mutationFingerprintTracker{
		graph:         g,
		enc:           newLogicalJSONEncoder(),
		ciTypes:       map[string]trackedFingerprint{},
		entities:      map[string]trackedFingerprint{},
		relationTypes: map[string]trackedFingerprint{},
		edges:         map[string]trackedFingerprint{},
	}
}

func (t *mutationFingerprintTracker) touchCIType(name string) {
	if _, ok := t.ciTypes[name]; ok || t.err != nil {
		return
	}
	value, exists := t.graph.CITypes[name]
	t.ciTypes[name] = t.captureJSON("ci_type", name, value, exists)
}

func (t *mutationFingerprintTracker) touchEntity(id string) {
	if _, ok := t.entities[id]; ok || t.err != nil {
		return
	}
	value, exists := t.graph.Entities.Get(id)
	if exists {
		t.entities[id] = t.captureEntity(id, value)
		return
	}
	t.entities[id] = trackedFingerprint{}
}

func (t *mutationFingerprintTracker) touchEntityWithEdges(id string) {
	t.touchEntity(id)
	for edgeID := range t.graph.out.At(id).Keys() {
		t.touchEdge(edgeID)
	}
	for edgeID := range t.graph.in.At(id).Keys() {
		t.touchEdge(edgeID)
	}
}

func (t *mutationFingerprintTracker) touchMerge(request MergeRequest) {
	t.touchEntityWithEdges(request.TargetID)
	for _, id := range request.SourceIDs {
		if id != request.TargetID {
			t.touchEntityWithEdges(id)
		}
	}
}

func (t *mutationFingerprintTracker) touchRelationType(name string) {
	if _, ok := t.relationTypes[name]; ok || t.err != nil {
		return
	}
	value, exists := t.graph.RelationTypes[name]
	t.relationTypes[name] = t.captureJSON("relation_type", name, value, exists)
}

func (t *mutationFingerprintTracker) touchEdge(id string) {
	if _, ok := t.edges[id]; ok || t.err != nil {
		return
	}
	value, exists := t.graph.Edges.Get(id)
	if exists {
		t.edges[id] = t.captureEdge(id, value)
		return
	}
	t.edges[id] = trackedFingerprint{}
}

func (t *mutationFingerprintTracker) captureJSON(kind string, key string, value any, exists bool) trackedFingerprint {
	if !exists {
		return trackedFingerprint{}
	}
	data, err := json.Marshal(value)
	if err != nil {
		t.err = err
		return trackedFingerprint{}
	}
	return trackedFingerprint{exists: true, value: t.enc.fingerprintBytes(kind, key, data)}
}

func (t *mutationFingerprintTracker) captureEntity(key string, value Entity) trackedFingerprint {
	data, err := t.enc.encodeEntity(value)
	if err != nil {
		t.err = err
		return trackedFingerprint{}
	}
	return trackedFingerprint{exists: true, value: t.enc.fingerprintBytes("entity", key, data)}
}

func (t *mutationFingerprintTracker) captureEdge(key string, value Edge) trackedFingerprint {
	data, err := t.enc.encodeEdge(value)
	if err != nil {
		t.err = err
		return trackedFingerprint{}
	}
	return trackedFingerprint{exists: true, value: t.enc.fingerprintBytes("edge", key, data)}
}

func (t *mutationFingerprintTracker) finish(report *ApplyReport) error {
	if t.err != nil {
		return t.err
	}
	needHashUpdates := t.graph.hasLogicalHashCache()
	var updates [4][]logicalHashUpdate
	var logicalHasher hash.Hash
	if needHashUpdates {
		logicalHasher = t.enc.ensureHasher()
	}

	t.graph.contentFingerprintMu.Lock()
	beforeCommit := t.graph.contentFingerprint
	changed := false
	apply := func(category int, key string, before trackedFingerprint, after trackedFingerprint, data []byte) {
		if before == after {
			return
		}
		changed = true
		if before.exists {
			xorFingerprint(&t.graph.contentFingerprint, before.value)
		}
		if after.exists {
			xorFingerprint(&t.graph.contentFingerprint, after.value)
		}
		if needHashUpdates {
			if after.exists {
				updates[category] = append(updates[category], logicalHashUpdate{
					key:    key,
					exists: true,
					entry:  hashLogicalEntryBytes(logicalHasher, category, key, data),
				})
			} else {
				updates[category] = append(updates[category], logicalHashUpdate{key: key})
			}
		}
	}
	for key, before := range t.ciTypes {
		value, exists := t.graph.CITypes[key]
		if !exists {
			apply(0, key, before, trackedFingerprint{}, nil)
			continue
		}
		data, err := json.Marshal(value)
		if err != nil {
			t.err = err
			break
		}
		apply(0, key, before, trackedFingerprint{exists: true, value: t.enc.fingerprintBytes("ci_type", key, data)}, data)
	}
	for key, before := range t.entities {
		if t.err != nil {
			break
		}
		value, exists := t.graph.Entities.Get(key)
		if !exists {
			apply(1, key, before, trackedFingerprint{}, nil)
			continue
		}
		data, err := t.enc.encodeEntity(value)
		if err != nil {
			t.err = err
			break
		}
		apply(1, key, before, trackedFingerprint{exists: true, value: t.enc.fingerprintBytes("entity", key, data)}, data)
	}
	for key, before := range t.relationTypes {
		if t.err != nil {
			break
		}
		value, exists := t.graph.RelationTypes[key]
		if !exists {
			apply(2, key, before, trackedFingerprint{}, nil)
			continue
		}
		data, err := json.Marshal(value)
		if err != nil {
			t.err = err
			break
		}
		apply(2, key, before, trackedFingerprint{exists: true, value: t.enc.fingerprintBytes("relation_type", key, data)}, data)
	}
	for key, before := range t.edges {
		if t.err != nil {
			break
		}
		value, exists := t.graph.Edges.Get(key)
		if !exists {
			apply(3, key, before, trackedFingerprint{}, nil)
			continue
		}
		data, err := t.enc.encodeEdge(value)
		if err != nil {
			t.err = err
			break
		}
		apply(3, key, before, trackedFingerprint{exists: true, value: t.enc.fingerprintBytes("edge", key, data)}, data)
	}
	if t.err != nil {
		t.graph.contentFingerprintMu.Unlock()
		return t.err
	}
	// Unchanged records cancel. The same mutation replayed over a subset
	// must produce the same change to the logical graph fingerprint.
	xorFingerprint(&beforeCommit, t.graph.contentFingerprint)
	report.DeltaFingerprint = hex.EncodeToString(beforeCommit[:])
	report.Changed = changed
	report.ContentFingerprint = hex.EncodeToString(t.graph.contentFingerprint[:])
	t.graph.contentFingerprintMu.Unlock()
	if changed && needHashUpdates {
		t.graph.applyLogicalHashUpdates(updates)
	}
	return nil
}

func xorFingerprint(target *[sha256.Size]byte, value [sha256.Size]byte) {
	for i := range target {
		target[i] ^= value[i]
	}
}
