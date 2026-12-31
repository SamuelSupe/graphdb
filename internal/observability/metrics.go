package observability

import (
	"bytes"
	"cmp"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var (
	httpBuckets           = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	queryBuckets          = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
	writeBuckets          = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
	ingestGroupBuckets    = []float64{1, 2, 4, 8, 16, 32, 64, 128, 256}
	ingestSegmentBuckets  = []float64{0, 1, 2, 4, 8}
	ingestTerminalBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 30, 60, 120, 300}
)

type httpMetricKey struct {
	method string
	route  string
	status int
}

type label2Key struct {
	a string
	b string
}

type label3Key struct {
	a string
	b string
	c string
}

type Metrics struct {
	mu           sync.Mutex
	httpMu       sync.Mutex
	objectMu     sync.Mutex
	queryMu      sync.Mutex
	ingestMu     sync.Mutex
	labelMu         sync.RWMutex
	forgetEpoch     atomic.Uint64
	MaxTenantLabels int
	MaxSourceLabels int
	tenantLabels    map[string]struct{}
	sourceLabels    map[string]struct{}

	httpRequests           map[httpMetricKey]float64
	httpInterruptedStreams uint64
	httpDuration           map[httpMetricKey]*histogram
	objectDuration         map[label2Key]*histogram
	objectWrites           map[label3Key]float64
	maintenanceDuration    map[string]*histogram
	maintenanceMemory      map[string]float64

	queries              map[label3Key]float64
	queryDuration        map[label3Key]*histogram
	slowQueries          map[label2Key]float64
	readAdmission        map[label2Key]*histogram
	readerNotFresh       map[label2Key]float64
	readerVisibleVersion map[string]float64
	readerCatchup        map[label2Key]float64
	readerCatchupLatency map[label2Key]*histogram
	readerCache          map[label2Key]float64

	writeBackpressure      map[label2Key]float64
	taskFailures           map[label2Key]float64
	writeAdmission         map[label2Key]*histogram
	writeRequests          map[label3Key]float64
	writeDuration          map[label3Key]*histogram
	writeMutations         map[label2Key]float64
	writeBatchSize         map[label2Key]*histogram
	manifestConflicts      map[string]float64
	commitTailLength       map[string]float64
	coordinatorCAS         map[label2Key]float64
	coordinatorCleanup     map[string]float64
	coordinatorCleanupRuns map[string]float64
	coordinatorHeads       map[string]float64
	coordinatorStatus      map[label2Key]float64

	suppressed               map[label2Key]float64
	ingestSuppressed         map[label2Key]float64
	ingestSkipped            map[label3Key]float64
	ingestWALAppend          map[label2Key]float64
	ingestWALBytes           float64
	ingestWALSync            map[string]float64
	ingestWALSyncTime        map[string]*histogram
	ingestWALGroups          map[string]*histogram
	ingestWALBuffer          float64
	ingestWALDisk            float64
	ingestWALSegments        float64
	ingestWALSegmentBytes    float64
	ingestWALCheckpointBytes float64
	ingestWALPrune           map[string]float64
	ingestWALPrunedBytes     float64
	ingestWALPrunedSegments  float64
	ingestWALWritten         float64
	ingestWALDurable         float64
	ingestQueue              float64
	ingestQueueBytes         float64
	ingestQueueMemory        float64
	ingestQueueOldest        float64
	ingestQueueCache         map[string]float64
	ingestFlush              map[string]float64
	ingestFlushTime          map[string]*histogram
	ingestTerminalTime       map[string]*histogram
	ingestFlushReqs          map[string]*histogram
	ingestFlushCommit        map[string]*histogram
	ingestFlushSegs          map[string]*histogram
	ingestFlushPub           map[string]*histogram
	ingestFlushDedup         float64
	ingestFlushFall          float64
	ingestRecovery           map[string]float64
	ingestRecoveryTime       map[string]*histogram
	indexHealthChecks        map[label2Key]float64
	indexHealthStatus        map[string]string
	indexHealthIssues        map[string]float64
}

type histogram struct {
	Buckets []float64
	Counts  []uint64
	Sum     float64
	Count   uint64
}

func NewMetrics() *Metrics {
	return &Metrics{
		httpRequests:           map[httpMetricKey]float64{},
		httpDuration:           map[httpMetricKey]*histogram{},
		objectDuration:         map[label2Key]*histogram{},
		objectWrites:           map[label3Key]float64{},
		maintenanceDuration:    map[string]*histogram{},
		maintenanceMemory:      map[string]float64{},
		queries:                map[label3Key]float64{},
		queryDuration:          map[label3Key]*histogram{},
		slowQueries:            map[label2Key]float64{},
		readAdmission:          map[label2Key]*histogram{},
		readerNotFresh:         map[label2Key]float64{},
		readerVisibleVersion:   map[string]float64{},
		readerCatchup:          map[label2Key]float64{},
		readerCatchupLatency:   map[label2Key]*histogram{},
		readerCache:            map[label2Key]float64{},
		writeBackpressure:      map[label2Key]float64{},
		taskFailures:           map[label2Key]float64{},
		writeAdmission:         map[label2Key]*histogram{},
		writeRequests:          map[label3Key]float64{},
		writeDuration:          map[label3Key]*histogram{},
		writeMutations:         map[label2Key]float64{},
		writeBatchSize:         map[label2Key]*histogram{},
		manifestConflicts:      map[string]float64{},
		commitTailLength:       map[string]float64{},
		coordinatorCAS:         map[label2Key]float64{},
		coordinatorCleanup:     map[string]float64{},
		coordinatorCleanupRuns: map[string]float64{},
		coordinatorHeads:       map[string]float64{},
		coordinatorStatus:      map[label2Key]float64{},
		suppressed:             map[label2Key]float64{},
		ingestSuppressed:       map[label2Key]float64{},
		ingestSkipped:          map[label3Key]float64{},
		ingestWALAppend:        map[label2Key]float64{},
		ingestWALSync:          map[string]float64{},
		ingestWALPrune:         map[string]float64{},
		ingestWALSyncTime:      map[string]*histogram{},
		ingestWALGroups:        map[string]*histogram{},
		ingestQueueCache:       map[string]float64{},
		ingestFlush:            map[string]float64{},
		ingestFlushTime:        map[string]*histogram{},
		ingestTerminalTime:     map[string]*histogram{},
		ingestFlushReqs:        map[string]*histogram{},
		ingestFlushCommit:      map[string]*histogram{},
		ingestFlushSegs:        map[string]*histogram{},
		ingestFlushPub:         map[string]*histogram{},
		ingestRecovery:         map[string]float64{},
		ingestRecoveryTime:     map[string]*histogram{},
		indexHealthChecks:      map[label2Key]float64{},
		indexHealthStatus:      map[string]string{},
		indexHealthIssues:      map[string]float64{},
	}
}

func (m *Metrics) RecordMaintenanceMemory(pool string, bytes int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.maintenanceMemory[pool] = float64(bytes)
}

func (m *Metrics) RecordMaintenancePhase(phase string, duration time.Duration) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	observeHistogram(m.maintenanceDuration, phase, writeBuckets, duration.Seconds())
}

func (m *Metrics) RecordInterruptedHTTPStream() {
	if m != nil {
		m.httpMu.Lock()
		m.httpInterruptedStreams++
		m.httpMu.Unlock()
	}
}

func (m *Metrics) RecordHTTPRequest(method string, route string, status int, duration time.Duration) {
	if m == nil {
		return
	}
	switch method {
	case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "CONNECT", "TRACE":
	default:
		method = "OTHER"
	}
	key := httpMetricKey{method: method, route: route, status: status}
	m.httpMu.Lock()
	defer m.httpMu.Unlock()
	m.httpRequests[key]++
	observeHistogram(m.httpDuration, key, httpBuckets, duration.Seconds())
}

func (m *Metrics) RecordObjectStoreOperation(operation string, status string, duration time.Duration) {
	if m == nil {
		return
	}
	key := label2Key{operation, status}
	m.objectMu.Lock()
	defer m.objectMu.Unlock()
	observeHistogram(m.objectDuration, key, writeBuckets, duration.Seconds())
}

func (m *Metrics) RecordTaskFailure(tenantID, taskType string) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.taskFailures[label2Key{tenantID, taskType}]++
}

func (m *Metrics) RecordWriteBackpressure(tenantID string, reason string) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.writeBackpressure[label2Key{tenantID, reason}]++
}

func (m *Metrics) RecordWriteAdmissionQueue(tenantID string, status string, duration time.Duration) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	observeHistogram(m.writeAdmission, label2Key{tenantID, status}, writeBuckets, duration.Seconds())
}

func (m *Metrics) RecordManifestCASConflict(tenantID string) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.manifestConflicts[tenantID]++
}

func (m *Metrics) RecordCommitTail(tenantID string, length int) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.commitTailLength[tenantID] = float64(length)
}

func (m *Metrics) RecordCoordinatorCAS(tenantID string, status string) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.coordinatorCAS[label2Key{tenantID, status}]++
}

func (m *Metrics) RecordCoordinatorHeadRevision(tenantID string, revision int64) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	if value := float64(revision); value > m.coordinatorHeads[tenantID] {
		m.coordinatorHeads[tenantID] = value
	}
}

func (m *Metrics) RecordCoordinatorCleanup(status string, idempotencyDeleted, outboxDeleted int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.coordinatorCleanupRuns[status]++
	m.coordinatorCleanup["commit_idempotency"] += float64(idempotencyDeleted)
	m.coordinatorCleanup["legacy_manifest_outbox"] += float64(outboxDeleted)
}

func (m *Metrics) RecordCoordinatorStatus(backend string, available bool, mirrorLag, outbox, derived int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	availableValue := float64(0)
	if available {
		availableValue = 1
	}
	m.coordinatorStatus[label2Key{backend, "available"}] = availableValue
	m.coordinatorStatus[label2Key{backend, "mirror_lag"}] = float64(mirrorLag)
	m.coordinatorStatus[label2Key{backend, "outbox_backlog"}] = float64(outbox)
	m.coordinatorStatus[label2Key{backend, "derived_backlog"}] = float64(derived)
}

func (m *Metrics) RecordQuery(tenantID string, op string, status string, duration time.Duration, slow bool) {
	if m == nil {
		return
	}
	op = normalizeQueryMetricOp(op)
	tenantID, epoch := m.metricTenant(tenantID)
	key := label3Key{tenantID, op, status}
	m.queryMu.Lock()
	defer m.queryMu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.queries[key]++
	observeHistogram(m.queryDuration, key, queryBuckets, duration.Seconds())
	if slow {
		m.slowQueries[label2Key{tenantID, op}]++
	}
}

func normalizeQueryMetricOp(op string) string {
	switch op {
	case "match", "pattern", "neighbors", "neighbors_page", "neighbors_count", "traverse", "impact", "shortest_path", "explain", "profile", "graphql", "gql", "unknown":
		return op
	case "":
		return "unknown"
	default:
		return "invalid"
	}
}

func (m *Metrics) RecordReadAdmissionQueue(tenantID string, status string, duration time.Duration) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.queryMu.Lock()
	defer m.queryMu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	observeHistogram(m.readAdmission, label2Key{tenantID, status}, writeBuckets, duration.Seconds())
}

func (m *Metrics) RecordReaderNotFresh(tenantID string, reason string) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.queryMu.Lock()
	defer m.queryMu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.readerNotFresh[label2Key{tenantID, reason}]++
}

func (m *Metrics) RecordReaderVisibleVersion(tenantID string, version int64) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.queryMu.Lock()
	defer m.queryMu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.readerVisibleVersion[tenantID] = float64(version)
}

func (m *Metrics) RecordReaderCatchup(tenantID string, status string, duration time.Duration) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	key := label2Key{tenantID, status}
	m.queryMu.Lock()
	defer m.queryMu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.readerCatchup[key]++
	observeHistogram(m.readerCatchupLatency, key, queryBuckets, duration.Seconds())
}

func (m *Metrics) RecordReaderCache(tenantID string, status string) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.queryMu.Lock()
	defer m.queryMu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.readerCache[label2Key{tenantID, status}]++
}

func (m *Metrics) RecordSuppressed(tenantID string, resourceType string, count int) {
	if m == nil || count <= 0 {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.suppressed[label2Key{tenantID, resourceType}] += float64(count)
}

func (m *Metrics) RecordIngestSuppressed(tenantID string, source string, count int) {
	if m == nil || count <= 0 {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	source = m.metricSource(source)
	m.ingestMu.Lock()
	defer m.ingestMu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.ingestSuppressed[label2Key{tenantID, source}] += float64(count)
}

func (m *Metrics) RecordIngestSkipped(tenantID string, source string, reason string) {
	if m == nil || reason == "" {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	source = m.metricSource(source)
	m.ingestMu.Lock()
	defer m.ingestMu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.ingestSkipped[label3Key{tenantID, source, reason}]++
}

func (m *Metrics) RecordIngestWALAppend(recordType string, status string, bytes int, duration time.Duration) {
	if m == nil {
		return
	}
	m.ingestMu.Lock()
	defer m.ingestMu.Unlock()
	m.ingestWALAppend[label2Key{recordType, status}]++
	if status == "ok" {
		m.ingestWALBytes += float64(bytes)
	}
}

func (m *Metrics) RecordIngestWALSync(status string, records int, bytes int, duration time.Duration) {
	if m == nil {
		return
	}
	m.ingestMu.Lock()
	defer m.ingestMu.Unlock()
	m.ingestWALSync[status]++
	observeHistogram(m.ingestWALSyncTime, status, writeBuckets, duration.Seconds())
	observeHistogram(m.ingestWALGroups, status, ingestGroupBuckets, float64(records))
}

func (m *Metrics) RecordIngestWALState(bufferBytes int, diskBytes int64, writtenLSN uint64, durableLSN uint64) {
	if m == nil {
		return
	}
	m.ingestMu.Lock()
	defer m.ingestMu.Unlock()
	m.ingestWALBuffer = float64(bufferBytes)
	m.ingestWALDisk = float64(diskBytes)
	m.ingestWALWritten = float64(writtenLSN)
	m.ingestWALDurable = float64(durableLSN)
}

func (m *Metrics) RecordIngestQueue(pending int, bytes int64, oldest time.Duration) {
	if m == nil {
		return
	}
	m.ingestMu.Lock()
	defer m.ingestMu.Unlock()
	m.ingestQueue = float64(pending)
	m.ingestQueueBytes = float64(bytes)
	m.ingestQueueMemory = float64(bytes)
	m.ingestQueueOldest = max(0, oldest.Seconds())
}

func (m *Metrics) RecordIngestQueueCache(event string) {
	if m == nil || (event != "hit" && event != "eviction") {
		return
	}
	m.ingestMu.Lock()
	defer m.ingestMu.Unlock()
	m.ingestQueueCache[event]++
}

func (m *Metrics) RecordIngestFlush(
	status string,
	duration time.Duration,
	requests int,
	logicalCommits int,
	segments int,
	manifestPublishes int,
	exactDedup int,
	fallback bool,
) {
	if m == nil {
		return
	}
	m.ingestMu.Lock()
	defer m.ingestMu.Unlock()
	m.ingestFlush[status]++
	observeHistogram(m.ingestFlushTime, status, queryBuckets, duration.Seconds())
	observeHistogram(m.ingestFlushReqs, status, ingestGroupBuckets, float64(requests))
	observeHistogram(m.ingestFlushCommit, status, ingestGroupBuckets, float64(logicalCommits))
	observeHistogram(m.ingestFlushSegs, status, ingestSegmentBuckets, float64(segments))
	observeHistogram(m.ingestFlushPub, status, ingestSegmentBuckets, float64(manifestPublishes))
	m.ingestFlushDedup += float64(exactDedup)
	if fallback {
		m.ingestFlushFall++
	}
}

func (m *Metrics) RecordIngestTerminal(state string, duration time.Duration) {
	if m == nil {
		return
	}
	m.ingestMu.Lock()
	defer m.ingestMu.Unlock()
	observeHistogram(m.ingestTerminalTime, state, ingestTerminalBuckets, duration.Seconds())
}

func (m *Metrics) RecordIngestRecovery(status string, records int, pending int, prepared int, duration time.Duration) {
	if m == nil {
		return
	}
	m.ingestMu.Lock()
	defer m.ingestMu.Unlock()
	m.ingestRecovery[status]++
	observeHistogram(m.ingestRecoveryTime, status, queryBuckets, duration.Seconds())
}

func (m *Metrics) RecordIndexHealth(tenantID string, status string, issues int) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.indexHealthChecks[label2Key{tenantID, status}]++
	m.indexHealthStatus[tenantID] = status
	m.indexHealthIssues[tenantID] = float64(issues)
}

func deleteTenant2[V any](series map[label2Key]V, tenant string) {
	for key := range series {
		if key.a == tenant {
			delete(series, key)
		}
	}
}

func deleteTenant3[V any](series map[label3Key]V, tenant string) {
	for key := range series {
		if key.a == tenant {
			delete(series, key)
		}
	}
}

func (m *Metrics) forgetTenant(tenant string) {
	if m == nil || tenant == "" || tenant == "__other__" {
		return
	}
	m.labelMu.Lock()
	delete(m.tenantLabels, tenant)
	m.forgetEpoch.Add(1)
	m.labelMu.Unlock()

	m.queryMu.Lock()
	deleteTenant3(m.queries, tenant)
	deleteTenant3(m.queryDuration, tenant)
	deleteTenant2(m.slowQueries, tenant)
	deleteTenant2(m.readAdmission, tenant)
	deleteTenant2(m.readerNotFresh, tenant)
	deleteTenant2(m.readerCatchup, tenant)
	deleteTenant2(m.readerCatchupLatency, tenant)
	deleteTenant2(m.readerCache, tenant)
	delete(m.readerVisibleVersion, tenant)
	m.queryMu.Unlock()

	m.ingestMu.Lock()
	deleteTenant2(m.ingestSuppressed, tenant)
	deleteTenant3(m.ingestSkipped, tenant)
	m.ingestMu.Unlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	deleteTenant2(m.writeBackpressure, tenant)
	deleteTenant3(m.objectWrites, tenant)
	deleteTenant3(m.writeRequests, tenant)
	deleteTenant3(m.writeDuration, tenant)
	deleteTenant2(m.writeMutations, tenant)
	deleteTenant2(m.writeBatchSize, tenant)
	deleteTenant2(m.taskFailures, tenant)
	deleteTenant2(m.writeAdmission, tenant)
	deleteTenant2(m.coordinatorCAS, tenant)
	deleteTenant2(m.suppressed, tenant)
	deleteTenant2(m.indexHealthChecks, tenant)
	delete(m.manifestConflicts, tenant)
	delete(m.commitTailLength, tenant)
	delete(m.coordinatorHeads, tenant)
	delete(m.indexHealthStatus, tenant)
	delete(m.indexHealthIssues, tenant)
}

func cloneHistograms[K comparable](src map[K]*histogram) map[K]*histogram {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[K]*histogram, len(src))
	for key, h := range src {
		dst[key] = &histogram{
			Buckets: h.Buckets,
			Counts:  append([]uint64(nil), h.Counts...),
			Sum:     h.Sum,
			Count:   h.Count,
		}
	}
	return dst
}

func (m *Metrics) snapshot() *Metrics {
	m.httpMu.Lock()
	httpRequests := maps.Clone(m.httpRequests)
	httpInterruptedStreams := m.httpInterruptedStreams
	httpDuration := cloneHistograms(m.httpDuration)
	m.httpMu.Unlock()

	m.objectMu.Lock()
	objectDuration := cloneHistograms(m.objectDuration)
	m.objectMu.Unlock()

	m.queryMu.Lock()
	queries := maps.Clone(m.queries)
	queryDuration := cloneHistograms(m.queryDuration)
	slowQueries := maps.Clone(m.slowQueries)
	readAdmission := cloneHistograms(m.readAdmission)
	readerNotFresh := maps.Clone(m.readerNotFresh)
	readerVisibleVersion := maps.Clone(m.readerVisibleVersion)
	readerCatchup := maps.Clone(m.readerCatchup)
	readerCatchupLatency := cloneHistograms(m.readerCatchupLatency)
	readerCache := maps.Clone(m.readerCache)
	m.queryMu.Unlock()

	m.ingestMu.Lock()
	ingestSuppressed := maps.Clone(m.ingestSuppressed)
	ingestSkipped := maps.Clone(m.ingestSkipped)
	ingestWALAppend := maps.Clone(m.ingestWALAppend)
	ingestWALBytes := m.ingestWALBytes
	ingestWALSync := maps.Clone(m.ingestWALSync)
	ingestWALSyncTime := cloneHistograms(m.ingestWALSyncTime)
	ingestWALGroups := cloneHistograms(m.ingestWALGroups)
	ingestWALBuffer := m.ingestWALBuffer
	ingestWALDisk := m.ingestWALDisk
	ingestWALWritten := m.ingestWALWritten
	ingestWALDurable := m.ingestWALDurable
	ingestQueue := m.ingestQueue
	ingestQueueBytes := m.ingestQueueBytes
	ingestQueueMemory := m.ingestQueueMemory
	ingestQueueOldest := m.ingestQueueOldest
	ingestQueueCache := maps.Clone(m.ingestQueueCache)
	ingestFlush := maps.Clone(m.ingestFlush)
	ingestFlushTime := cloneHistograms(m.ingestFlushTime)
	ingestTerminalTime := cloneHistograms(m.ingestTerminalTime)
	ingestFlushReqs := cloneHistograms(m.ingestFlushReqs)
	ingestFlushCommit := cloneHistograms(m.ingestFlushCommit)
	ingestFlushSegs := cloneHistograms(m.ingestFlushSegs)
	ingestFlushPub := cloneHistograms(m.ingestFlushPub)
	ingestFlushDedup := m.ingestFlushDedup
	ingestFlushFall := m.ingestFlushFall
	ingestRecovery := maps.Clone(m.ingestRecovery)
	ingestRecoveryTime := cloneHistograms(m.ingestRecoveryTime)
	m.ingestMu.Unlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	return &Metrics{
		objectWrites:             maps.Clone(m.objectWrites),
		writeRequests:            maps.Clone(m.writeRequests),
		writeDuration:            cloneHistograms(m.writeDuration),
		writeBatchSize:           cloneHistograms(m.writeBatchSize),
		writeMutations:           maps.Clone(m.writeMutations),
		ingestWALPrune:           maps.Clone(m.ingestWALPrune),
		ingestWALSegments:        m.ingestWALSegments,
		ingestWALSegmentBytes:    m.ingestWALSegmentBytes,
		ingestWALCheckpointBytes: m.ingestWALCheckpointBytes,
		ingestWALPrunedBytes:     m.ingestWALPrunedBytes,
		ingestWALPrunedSegments:  m.ingestWALPrunedSegments,

		httpRequests:           httpRequests,
		httpInterruptedStreams: httpInterruptedStreams,
		httpDuration:           httpDuration,
		objectDuration:         objectDuration,
		maintenanceDuration:    cloneHistograms(m.maintenanceDuration),
		maintenanceMemory:      maps.Clone(m.maintenanceMemory),
		queries:                queries,
		queryDuration:          queryDuration,
		slowQueries:            slowQueries,
		readAdmission:          readAdmission,
		readerNotFresh:         readerNotFresh,
		readerVisibleVersion:   readerVisibleVersion,
		readerCatchup:          readerCatchup,
		readerCatchupLatency:   readerCatchupLatency,
		readerCache:            readerCache,
		writeBackpressure:      maps.Clone(m.writeBackpressure),
		taskFailures:           maps.Clone(m.taskFailures),
		writeAdmission:         cloneHistograms(m.writeAdmission),
		manifestConflicts:      maps.Clone(m.manifestConflicts),
		commitTailLength:       maps.Clone(m.commitTailLength),
		coordinatorCAS:         maps.Clone(m.coordinatorCAS),
		coordinatorCleanup:     maps.Clone(m.coordinatorCleanup),
		coordinatorCleanupRuns: maps.Clone(m.coordinatorCleanupRuns),
		coordinatorHeads:       maps.Clone(m.coordinatorHeads),
		coordinatorStatus:      maps.Clone(m.coordinatorStatus),
		suppressed:             maps.Clone(m.suppressed),
		ingestSuppressed:       ingestSuppressed,
		ingestSkipped:          ingestSkipped,
		ingestWALAppend:        ingestWALAppend,
		ingestWALBytes:         ingestWALBytes,
		ingestWALSync:          ingestWALSync,
		ingestWALSyncTime:      ingestWALSyncTime,
		ingestWALGroups:        ingestWALGroups,
		ingestWALBuffer:        ingestWALBuffer,
		ingestWALDisk:          ingestWALDisk,
		ingestWALWritten:       ingestWALWritten,
		ingestWALDurable:       ingestWALDurable,
		ingestQueue:            ingestQueue,
		ingestQueueBytes:       ingestQueueBytes,
		ingestQueueMemory:      ingestQueueMemory,
		ingestQueueOldest:      ingestQueueOldest,
		ingestQueueCache:       ingestQueueCache,
		ingestFlush:            ingestFlush,
		ingestFlushTime:        ingestFlushTime,
		ingestTerminalTime:     ingestTerminalTime,
		ingestFlushReqs:        ingestFlushReqs,
		ingestFlushCommit:      ingestFlushCommit,
		ingestFlushSegs:        ingestFlushSegs,
		ingestFlushPub:         ingestFlushPub,
		ingestFlushDedup:       ingestFlushDedup,
		ingestFlushFall:        ingestFlushFall,
		ingestRecovery:         ingestRecovery,
		ingestRecoveryTime:     ingestRecoveryTime,
		indexHealthChecks:      maps.Clone(m.indexHealthChecks),
		indexHealthStatus:      maps.Clone(m.indexHealthStatus),
		indexHealthIssues:      maps.Clone(m.indexHealthIssues),
	}
}

func (m *Metrics) SnapshotPrometheus() []byte {
	if m == nil {
		return nil
	}
	m = m.snapshot()
	var b bytes.Buffer
	b.Grow(8192)
	writeMetricHeader(&b, "graphdb_http_interrupted_streams_total", "HTTP response streams interrupted by the server.", "counter")
	b.WriteString("graphdb_http_interrupted_streams_total ")
	b.Write(strconv.AppendUint(b.AvailableBuffer(), m.httpInterruptedStreams, 10))
	b.WriteByte('\n')
	writeCounterHTTP(&b, "graphdb_http_requests_total", "HTTP requests by method, route and status.", m.httpRequests)
	writeGaugeValues1(&b, "graphdb_maintenance_estimated_bytes", "Estimated bytes charged to maintenance admission pools, not RSS.", "pool", m.maintenanceMemory)
	writeHistogram1(&b, "graphdb_maintenance_phase_seconds", "Local maintenance wait and processing time.", "phase", m.maintenanceDuration)
	writeHistogramHTTP(&b, "graphdb_http_request_duration_seconds", "HTTP request latency.", m.httpDuration)
	writeHistogram2(&b, "graphdb_object_store_operation_seconds", "Object store operation latency.", "operation", "status", m.objectDuration)
	writeCounter3(&b, "graphdb_queries_total", "Queries by tenant, operation and status.", "tenant", "op", "status", m.queries)
	writeHistogram3(&b, "graphdb_query_duration_seconds", "Query latency.", "tenant", "op", "status", m.queryDuration)
	writeCounter2(&b, "graphdb_slow_queries_total", "Slow queries by tenant and operation.", "tenant", "op", m.slowQueries)
	writeHistogram2(&b, "graphdb_read_admission_queue_seconds", "Non-query read admission queue wait time.", "tenant", "status", m.readAdmission)
	writeCounter2(&b, "graphdb_reader_not_fresh_total", "Reader freshness rejections by tenant and reason.", "tenant", "reason", m.readerNotFresh)
	writeGaugeValues1(&b, "graphdb_reader_visible_version", "Latest reader-visible version by tenant observed by this process.", "tenant", m.readerVisibleVersion)
	writeCounter2(&b, "graphdb_reader_catchup_total", "Reader request-time catch-up attempts by tenant and status.", "tenant", "status", m.readerCatchup)
	writeHistogram2(&b, "graphdb_reader_catchup_seconds", "Reader request-time catch-up latency.", "tenant", "status", m.readerCatchupLatency)
	writeCounter2(&b, "graphdb_reader_cache_total", "Reader cache events by tenant and status.", "tenant", "status", m.readerCache)
	writeCounter2(&b, "graphdb_task_failures_total", "Tasks transitioning to failed in this process.", "tenant", "type", m.taskFailures)
	writeCounter2(&b, "graphdb_write_backpressure_total", "Rejected writes by tenant and backpressure reason.", "tenant", "reason", m.writeBackpressure)
	writeHistogram2(&b, "graphdb_write_admission_queue_seconds", "Write admission queue wait time.", "tenant", "status", m.writeAdmission)
	writeCounter1(&b, "graphdb_manifest_cas_conflicts_total", "Manifest compare-and-swap conflicts by tenant.", "tenant", m.manifestConflicts)
	writeCounter2(&b, "graphdb_coordinator_cas_total", "PostgreSQL head CAS results by tenant and status.", "tenant", "status", m.coordinatorCAS)
	writeCounter1(&b, "graphdb_coordinator_cleanup_runs_total", "PostgreSQL coordination cleanup runs by status.", "status", m.coordinatorCleanupRuns)
	writeCounter1(&b, "graphdb_coordinator_cleanup_deleted_total", "Expired PostgreSQL coordination rows deleted by table.", "table", m.coordinatorCleanup)
	writeGaugeValues1(&b, "graphdb_coordinator_head_revision", "Latest PostgreSQL head revision observed by this process.", "tenant", m.coordinatorHeads)
	writeGaugeValues2(&b, "graphdb_coordinator_status", "Coordinator availability and queue gauges by backend and metric.", "backend", "metric", m.coordinatorStatus)
	writeGaugeValues1(&b, "graphdb_commit_tail_length", "Latest commit tail length by tenant.", "tenant", m.commitTailLength)
	writeCounter2(&b, "graphdb_write_suppressed_conflicts_total", "Suppressed write conflicts by tenant and resource type.", "tenant", "resource_type", m.suppressed)
	writeCounter2(&b, "graphdb_ingest_suppressed_conflicts_total", "Suppressed ingest conflicts by tenant and source.", "tenant", "source", m.ingestSuppressed)
	writeCounter3(&b, "graphdb_ingest_skipped_total", "Ingestion batches skipped by tenant, source and reason.", "tenant", "source", "reason", m.ingestSkipped)
	writeCounter2(&b, "graphdb_ingest_wal_append_total", "Ingest WAL append attempts by record type and status.", "record_type", "status", m.ingestWALAppend)
	writeCounter3(&b, "graphdb_object_writes_total", "Object store write attempts by tenant, object kind and status.", "tenant", "object_kind", "status", m.objectWrites)
	writeCounter3(&b, "graphdb_write_requests_total", "Write requests by tenant, operation and status.", "tenant", "operation", "status", m.writeRequests)
	writeHistogram3(&b, "graphdb_write_duration_seconds", "End-to-end write request latency.", "tenant", "operation", "status", m.writeDuration)
	writeCounter2(&b, "graphdb_write_mutations_total", "Requested mutations by tenant and write operation.", "tenant", "operation", m.writeMutations)
	writeHistogram2(&b, "graphdb_write_batch_size", "Requested write batch size.", "tenant", "operation", m.writeBatchSize)
	writeScalar(&b, "graphdb_ingest_wal_append_bytes_total", "Bytes successfully appended to the ingest WAL.", "counter", m.ingestWALBytes)
	writeCounter1(&b, "graphdb_ingest_wal_fsync_total", "Ingest WAL write and sync groups by status.", "status", m.ingestWALSync)
	writeHistogram1(&b, "graphdb_ingest_wal_fsync_duration_seconds", "Ingest WAL write and sync group latency.", "status", m.ingestWALSyncTime)
	writeHistogram1(&b, "graphdb_ingest_wal_group_records", "Records written in each ingest WAL group.", "status", m.ingestWALGroups)
	writeScalar(&b, "graphdb_ingest_wal_buffer_bytes", "Bytes currently buffered for an ingest WAL write group.", "gauge", m.ingestWALBuffer)
	writeScalar(&b, "graphdb_ingest_wal_disk_bytes", "Bytes occupied by retained ingest WAL segments and checkpoint, excluding temporary files and filesystem overhead.", "gauge", m.ingestWALDisk)
	writeScalar(&b, "graphdb_ingest_wal_segments", "Number of retained ingest WAL segments, including the current segment.", "gauge", m.ingestWALSegments)
	writeScalar(&b, "graphdb_ingest_wal_segment_bytes", "Bytes in retained ingest WAL segments, excluding the checkpoint.", "gauge", m.ingestWALSegmentBytes)
	writeScalar(&b, "graphdb_ingest_wal_checkpoint_bytes", "Bytes in the currently published ingest WAL checkpoint.", "gauge", m.ingestWALCheckpointBytes)
	writeCounter1(&b, "graphdb_ingest_wal_prune_total", "Ingest WAL segment pruning attempts by status, including no-op attempts.", "status", m.ingestWALPrune)
	writeScalar(&b, "graphdb_ingest_wal_pruned_bytes_total", "Bytes in ingest WAL segments successfully unlinked by pruning; already absent files are excluded.", "counter", m.ingestWALPrunedBytes)
	writeScalar(&b, "graphdb_ingest_wal_pruned_segments_total", "Ingest WAL segments successfully unlinked by pruning; partial progress before an error is counted once.", "counter", m.ingestWALPrunedSegments)
	writeScalar(&b, "graphdb_ingest_wal_written_lsn", "Highest ingest WAL LSN written to the operating system.", "gauge", m.ingestWALWritten)
	writeScalar(&b, "graphdb_ingest_wal_durable_lsn", "Highest ingest WAL LSN confirmed durable.", "gauge", m.ingestWALDurable)
	writeScalar(&b, "graphdb_ingest_queue_pending_requests", "Durable ingest requests awaiting finalization.", "gauge", m.ingestQueue)
	writeScalar(&b, "graphdb_ingest_queue_pending_bytes", "Encoded bytes represented by pending ingest requests.", "gauge", m.ingestQueueBytes)
	writeScalar(&b, "graphdb_ingest_queue_memory_bytes", "Memory budget charged to pending ingest requests.", "gauge", m.ingestQueueMemory)
	writeScalar(&b, "graphdb_ingest_queue_oldest_seconds", "Age of the oldest pending ingest request.", "gauge", m.ingestQueueOldest)
	writeScalar(&b, "graphdb_ingest_queue_cache_hits_total", "Pending ingest status lookups served from memory.", "counter", m.ingestQueueCache["hit"])
	writeScalar(&b, "graphdb_ingest_queue_cache_evictions_total", "Completed ingest requests evicted from the in-memory status index.", "counter", m.ingestQueueCache["eviction"])
	writeCounter1(&b, "graphdb_ingest_flush_total", "Tenant ingest flushes by status.", "status", m.ingestFlush)
	writeHistogram1(&b, "graphdb_ingest_flush_duration_seconds", "Tenant ingest flush latency.", "status", m.ingestFlushTime)
	writeHistogram1(&b, "graphdb_ingest_wal_terminal_duration_seconds", "Local WAL batch latency from acceptance to terminal outcome.", "state", m.ingestTerminalTime)
	writeHistogram1(&b, "graphdb_ingest_flush_requests", "Requests processed by each tenant ingest flush.", "status", m.ingestFlushReqs)
	writeHistogram1(&b, "graphdb_ingest_flush_logical_commits", "Logical graph commits emitted by each tenant ingest flush.", "status", m.ingestFlushCommit)
	writeHistogram1(&b, "graphdb_ingest_flush_segments", "Commit segments emitted by each tenant ingest flush.", "status", m.ingestFlushSegs)
	writeHistogram1(&b, "graphdb_ingest_flush_manifest_publishes", "Manifest publications completed by each tenant ingest flush.", "status", m.ingestFlushPub)
	writeScalar(&b, "graphdb_ingest_flush_exact_dedup_total", "Logical no-op requests eliminated by ingest flushes.", "counter", m.ingestFlushDedup)
	writeScalar(&b, "graphdb_ingest_flush_fallback_total", "Ingest flushes that required isolated per-request apply.", "counter", m.ingestFlushFall)
	writeCounter1(&b, "graphdb_ingest_wal_recovery_total", "Ingest WAL recovery attempts by status.", "status", m.ingestRecovery)
	writeHistogram1(&b, "graphdb_ingest_wal_recovery_duration_seconds", "Ingest WAL scan and active-state recovery latency.", "status", m.ingestRecoveryTime)
	writeCounter2(&b, "graphdb_index_health_checks_total", "Index health checks by tenant and status.", "tenant", "status", m.indexHealthChecks)
	writeGaugeStrings(&b, "graphdb_index_health_status", "Latest index health status by tenant.", m.indexHealthStatus)
	writeGaugeValues1(&b, "graphdb_index_health_issues", "Latest index health issue count by tenant.", "tenant", m.indexHealthIssues)
	return b.Bytes()
}

func observeHistogram[K comparable](values map[K]*histogram, key K, buckets []float64, value float64) {
	h := values[key]
	if h == nil {
		h = &histogram{Buckets: buckets, Counts: make([]uint64, len(buckets)+1)}
		values[key] = h
	}
	for i, bucket := range h.Buckets {
		if value <= bucket {
			h.Counts[i]++
		}
	}
	h.Counts[len(h.Counts)-1]++
	h.Sum += value
	h.Count++
}

func writeScalar(b *bytes.Buffer, name, help, metricType string, value float64) {
	writeMetricHeader(b, name, help, metricType)
	b.WriteString(name)
	b.WriteByte(' ')
	b.Write(strconv.AppendFloat(b.AvailableBuffer(), value, 'g', -1, 64))
	b.WriteByte('\n')
}

func writeMetricHeader(b *bytes.Buffer, name, help, metricType string) {
	b.WriteString("# HELP ")
	b.WriteString(name)
	b.WriteByte(' ')
	b.WriteString(help)
	b.WriteString("\n# TYPE ")
	b.WriteString(name)
	b.WriteByte(' ')
	b.WriteString(metricType)
	b.WriteByte('\n')
}

func writePromLabels(b *bytes.Buffer, names, values []string) {
	if len(names) == 0 {
		return
	}
	b.WriteByte('{')
	for i, name := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(name)
		b.WriteString(`="`)
		if i < len(values) {
			writeEscapedLabel(b, values[i])
		}
		b.WriteByte('"')
	}
	b.WriteByte('}')
}

func writeEscapedLabel(b *bytes.Buffer, value string) {
	start := 0
	for i := 0; i < len(value); i++ {
		var esc string
		switch value[i] {
		case '\\':
			esc = `\\`
		case '\n':
			esc = `\n`
		case '"':
			esc = `\"`
		default:
			continue
		}
		b.WriteString(value[start:i])
		b.WriteString(esc)
		start = i + 1
	}
	b.WriteString(value[start:])
}

func writeFloatLine(b *bytes.Buffer, name string, labels, values []string, val float64) {
	b.WriteString(name)
	writePromLabels(b, labels, values)
	b.WriteByte(' ')
	b.Write(strconv.AppendFloat(b.AvailableBuffer(), val, 'g', -1, 64))
	b.WriteByte('\n')
}

func writeHistogramEntry(b *bytes.Buffer, name string, labels, values []string, h *histogram) {
	var prefixBuf [256]byte
	prefix := bytes.NewBuffer(prefixBuf[:0])
	for j, label := range labels {
		if j > 0 {
			prefix.WriteByte(',')
		}
		prefix.WriteString(label)
		prefix.WriteString(`="`)
		writeEscapedLabel(prefix, values[j])
		prefix.WriteByte('"')
	}
	labelBytes := prefix.Bytes()

	var leBuf [32]byte
	for i, bucket := range h.Buckets {
		b.WriteString(name)
		b.WriteString("_bucket{")
		if len(labelBytes) > 0 {
			b.Write(labelBytes)
			b.WriteByte(',')
		}
		b.WriteString(`le="`)
		b.Write(strconv.AppendFloat(leBuf[:0], bucket, 'f', -1, 64))
		b.WriteString(`"} `)
		b.Write(strconv.AppendUint(b.AvailableBuffer(), h.Counts[i], 10))
		b.WriteByte('\n')
	}
	b.WriteString(name)
	b.WriteString("_bucket{")
	if len(labelBytes) > 0 {
		b.Write(labelBytes)
		b.WriteByte(',')
	}
	b.WriteString(`le="+Inf"} `)
	b.Write(strconv.AppendUint(b.AvailableBuffer(), h.Counts[len(h.Counts)-1], 10))
	b.WriteByte('\n')

	b.WriteString(name)
	b.WriteString("_sum")
	if len(labelBytes) > 0 {
		b.WriteByte('{')
		b.Write(labelBytes)
		b.WriteByte('}')
	}
	b.WriteByte(' ')
	b.Write(strconv.AppendFloat(b.AvailableBuffer(), h.Sum, 'g', -1, 64))
	b.WriteByte('\n')

	b.WriteString(name)
	b.WriteString("_count")
	if len(labelBytes) > 0 {
		b.WriteByte('{')
		b.Write(labelBytes)
		b.WriteByte('}')
	}
	b.WriteByte(' ')
	b.Write(strconv.AppendUint(b.AvailableBuffer(), h.Count, 10))
	b.WriteByte('\n')
}

func sortedMapKeys[K cmp.Ordered, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func sortedLabel2Keys[V any](m map[label2Key]V) []label2Key {
	keys := make([]label2Key, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(x, y label2Key) int {
		return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.b, y.b))
	})
	return keys
}

func sortedLabel3Keys[V any](m map[label3Key]V) []label3Key {
	keys := make([]label3Key, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(x, y label3Key) int {
		return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.b, y.b), cmp.Compare(x.c, y.c))
	})
	return keys
}

func sortedHTTPKeys[V any](m map[httpMetricKey]V) []httpMetricKey {
	keys := make([]httpMetricKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(x, y httpMetricKey) int {
		return cmp.Or(cmp.Compare(x.method, y.method), cmp.Compare(x.route, y.route), cmp.Compare(x.status, y.status))
	})
	return keys
}

func writeCounter1(b *bytes.Buffer, name, help, l1 string, values map[string]float64) {
	writeMetricHeader(b, name, help, "counter")
	labels := [1]string{l1}
	var vals [1]string
	for _, k := range sortedMapKeys(values) {
		vals[0] = k
		writeFloatLine(b, name, labels[:], vals[:], values[k])
	}
}

func writeGaugeValues1(b *bytes.Buffer, name, help, l1 string, values map[string]float64) {
	writeMetricHeader(b, name, help, "gauge")
	labels := [1]string{l1}
	var vals [1]string
	for _, k := range sortedMapKeys(values) {
		vals[0] = k
		writeFloatLine(b, name, labels[:], vals[:], values[k])
	}
}

func writeCounter2(b *bytes.Buffer, name, help, l1, l2 string, values map[label2Key]float64) {
	writeMetricHeader(b, name, help, "counter")
	labels := [2]string{l1, l2}
	var vals [2]string
	for _, k := range sortedLabel2Keys(values) {
		vals[0], vals[1] = k.a, k.b
		writeFloatLine(b, name, labels[:], vals[:], values[k])
	}
}

func writeGaugeValues2(b *bytes.Buffer, name, help, l1, l2 string, values map[label2Key]float64) {
	writeMetricHeader(b, name, help, "gauge")
	labels := [2]string{l1, l2}
	var vals [2]string
	for _, k := range sortedLabel2Keys(values) {
		vals[0], vals[1] = k.a, k.b
		writeFloatLine(b, name, labels[:], vals[:], values[k])
	}
}

func writeCounter3(b *bytes.Buffer, name, help, l1, l2, l3 string, values map[label3Key]float64) {
	writeMetricHeader(b, name, help, "counter")
	labels := [3]string{l1, l2, l3}
	var vals [3]string
	for _, k := range sortedLabel3Keys(values) {
		vals[0], vals[1], vals[2] = k.a, k.b, k.c
		writeFloatLine(b, name, labels[:], vals[:], values[k])
	}
}

func writeCounterHTTP(b *bytes.Buffer, name, help string, values map[httpMetricKey]float64) {
	writeMetricHeader(b, name, help, "counter")
	labels := [3]string{"method", "route", "status"}
	var vals [3]string
	for _, k := range sortedHTTPKeys(values) {
		vals[0], vals[1], vals[2] = k.method, k.route, strconv.Itoa(k.status)
		writeFloatLine(b, name, labels[:], vals[:], values[k])
	}
}

func writeHistogram1(b *bytes.Buffer, name, help, l1 string, values map[string]*histogram) {
	writeMetricHeader(b, name, help, "histogram")
	labels := [1]string{l1}
	var vals [1]string
	for _, k := range sortedMapKeys(values) {
		vals[0] = k
		writeHistogramEntry(b, name, labels[:], vals[:], values[k])
	}
}

func writeHistogram2(b *bytes.Buffer, name, help, l1, l2 string, values map[label2Key]*histogram) {
	writeMetricHeader(b, name, help, "histogram")
	labels := [2]string{l1, l2}
	var vals [2]string
	for _, k := range sortedLabel2Keys(values) {
		vals[0], vals[1] = k.a, k.b
		writeHistogramEntry(b, name, labels[:], vals[:], values[k])
	}
}

func writeHistogram3(b *bytes.Buffer, name, help, l1, l2, l3 string, values map[label3Key]*histogram) {
	writeMetricHeader(b, name, help, "histogram")
	labels := [3]string{l1, l2, l3}
	var vals [3]string
	for _, k := range sortedLabel3Keys(values) {
		vals[0], vals[1], vals[2] = k.a, k.b, k.c
		writeHistogramEntry(b, name, labels[:], vals[:], values[k])
	}
}

func writeHistogramHTTP(b *bytes.Buffer, name, help string, values map[httpMetricKey]*histogram) {
	writeMetricHeader(b, name, help, "histogram")
	labels := [3]string{"method", "route", "status"}
	var vals [3]string
	for _, k := range sortedHTTPKeys(values) {
		vals[0], vals[1], vals[2] = k.method, k.route, strconv.Itoa(k.status)
		writeHistogramEntry(b, name, labels[:], vals[:], values[k])
	}
}

var indexHealthStatuses = [5]string{"ready", "missing", "stale", "error", "unknown"}

func writeGaugeStrings(b *bytes.Buffer, name, help string, values map[string]string) {
	writeMetricHeader(b, name, help, "gauge")
	labels := [2]string{"tenant", "status"}
	var vals [2]string
	for _, tenant := range sortedMapKeys(values) {
		current := values[tenant]
		if current == "" {
			current = "unknown"
		}
		vals[0] = tenant
		matchedKnown := false
		for _, status := range indexHealthStatuses {
			vals[1] = status
			b.WriteString(name)
			writePromLabels(b, labels[:], vals[:])
			if status == current {
				matchedKnown = true
				b.WriteString(" 1\n")
			} else {
				b.WriteString(" 0\n")
			}
		}
		if !matchedKnown {
			vals[1] = current
			b.WriteString(name)
			writePromLabels(b, labels[:], vals[:])
			b.WriteString(" 1\n")
		}
	}
}

func isValidTenantMetricLabel(tenant string) bool {
	if len(tenant) > 128 {
		return false
	}
	for i := 0; i < len(tenant); i++ {
		c := tenant[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// Invalid or excess tenant labels are aggregated, never discarded. The same
// process-wide bound covers all tenant metric families, including failed reads.
func (m *Metrics) metricTenant(tenant string) (string, uint64) {
	if tenant == "" {
		return "", 0
	}
	epoch := m.forgetEpoch.Load()
	m.labelMu.RLock()
	_, ok := m.tenantLabels[tenant]
	m.labelMu.RUnlock()
	if ok {
		return tenant, epoch
	}
	if !isValidTenantMetricLabel(tenant) {
		return "__other__", 0
	}
	m.labelMu.Lock()
	defer m.labelMu.Unlock()
	epoch = m.forgetEpoch.Load()
	if _, ok := m.tenantLabels[tenant]; ok {
		return tenant, epoch
	}
	maxTenants := m.MaxTenantLabels
	if maxTenants <= 0 {
		maxTenants = 1024
	}
	if len(m.tenantLabels) >= maxTenants {
		return "__other__", 0
	}
	if m.tenantLabels == nil {
		m.tenantLabels = make(map[string]struct{})
	}
	m.tenantLabels[tenant] = struct{}{}
	return tenant, epoch
}

func (m *Metrics) tenantAllowed(tenant string, epoch uint64) bool {
	if tenant == "" || tenant == "__other__" || m.forgetEpoch.Load() == epoch {
		return true
	}
	m.labelMu.RLock()
	_, ok := m.tenantLabels[tenant]
	m.labelMu.RUnlock()
	return ok
}

func (m *Metrics) metricSource(source string) string {
	if source == "" {
		return ""
	}
	if len(source) > 128 {
		return "__other__"
	}
	m.labelMu.RLock()
	_, ok := m.sourceLabels[source]
	m.labelMu.RUnlock()
	if ok {
		return source
	}
	m.labelMu.Lock()
	defer m.labelMu.Unlock()
	if _, ok := m.sourceLabels[source]; ok {
		return source
	}
	maxSources := m.MaxSourceLabels
	if maxSources <= 0 {
		maxSources = 256
	}
	if len(m.sourceLabels) >= maxSources {
		return "__other__"
	}
	if m.sourceLabels == nil {
		m.sourceLabels = make(map[string]struct{})
	}
	m.sourceLabels[source] = struct{}{}
	return source
}

var writeBatchBuckets = []float64{0, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000}

func (m *Metrics) RecordObjectStoreWrite(tenantID, objectKind, status string) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.objectWrites[label3Key{tenantID, objectKind, status}]++
}

func (m *Metrics) RecordWriteRequest(tenantID string, operation string, status string, duration time.Duration) {
	if m == nil {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	key := label3Key{tenantID, operation, status}
	m.writeRequests[key]++
	observeHistogram(m.writeDuration, key, writeBuckets, duration.Seconds())
}

func (m *Metrics) RecordWriteMutations(tenantID string, operation string, count int) {
	if m == nil || count <= 0 {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	m.writeMutations[label2Key{tenantID, operation}] += float64(count)
}

func (m *Metrics) RecordWriteBatchSize(tenantID string, operation string, size int) {
	if m == nil || size < 0 {
		return
	}
	tenantID, epoch := m.metricTenant(tenantID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.tenantAllowed(tenantID, epoch) {
		return
	}
	observeHistogram(m.writeBatchSize, label2Key{tenantID, operation}, writeBatchBuckets, float64(size))
}

func (m *Metrics) RecordIngestWALStorageState(segments int, segmentBytes, checkpointBytes int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ingestWALSegments = float64(segments)
	m.ingestWALSegmentBytes = float64(segmentBytes)
	m.ingestWALCheckpointBytes = float64(checkpointBytes)
}

func (m *Metrics) RecordIngestWALPrune(status string, segments int, bytes int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ingestWALPrune[status]++
	m.ingestWALPrunedBytes += float64(bytes)
	m.ingestWALPrunedSegments += float64(segments)
}
