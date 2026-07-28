package httpapi

import (
	"time"

	"gitlab.jiagouyun.com/guance/graphdb/internal/graph"
	"gitlab.jiagouyun.com/guance/graphdb/internal/observability"
	"gitlab.jiagouyun.com/guance/graphdb/internal/storage"
)

const (
	writeMetricStatusOK    = "ok"
	writeMetricStatusError = "error"
)

type writeRequestMetrics struct {
	metrics   *observability.Metrics
	tenantID  string
	operation string
	started   time.Time
	status    string
	mutations int
	batchSize int
}

func (s *Server) startWriteRequestMetrics(tenantID string, operation string) *writeRequestMetrics {
	return &writeRequestMetrics{
		metrics:   s.obs().Metrics,
		tenantID:  tenantID,
		operation: operation,
		started:   time.Now(),
		status:    writeMetricStatusError,
		mutations: -1,
		batchSize: -1,
	}
}

func (m *writeRequestMetrics) setPayload(mutations int, batchSize int) {
	if m == nil {
		return
	}
	m.mutations = mutations
	m.batchSize = batchSize
}

func (m *writeRequestMetrics) succeed() {
	if m != nil {
		m.status = writeMetricStatusOK
	}
}

func (m *writeRequestMetrics) finish() {
	if m == nil || m.metrics == nil {
		return
	}
	m.metrics.RecordWriteRequest(m.tenantID, m.operation, m.status, time.Since(m.started))
	m.metrics.RecordWriteMutations(m.tenantID, m.operation, m.mutations)
	m.metrics.RecordWriteBatchSize(m.tenantID, m.operation, m.batchSize)
}

func mutationCount(mutations graph.Mutations) int {
	return len(mutations.UpsertCITypes) +
		len(mutations.DeleteCITypes) +
		len(mutations.UpsertRelationTypes) +
		len(mutations.DeleteRelationTypes) +
		len(mutations.UpsertEntities) +
		len(mutations.ConditionalEntities) +
		len(mutations.DeleteEntities) +
		len(mutations.DeleteEntityRequests) +
		len(mutations.MarkSourceStale) +
		len(mutations.UpsertEdges) +
		len(mutations.DeleteEdges) +
		len(mutations.DeleteEdgeRequests) +
		len(mutations.MergeEntities) +
		len(mutations.SplitEntities)
}

func ingestMutationCount(request storage.IngestRequest) int {
	total := 0
	for _, item := range request.Items {
		if item.CIType != nil {
			total++
		}
		if item.Relation != nil {
			total++
		}
		if item.Entity != nil {
			total++
		}
		if item.Edge != nil {
			total++
		}
		if item.DeleteEntity != nil {
			total++
		}
		if item.DeleteEdge != nil {
			total++
		}
	}
	if request.FullSync {
		total++
	}
	return total
}

func deadLetterReplayMutationCount(report storage.ReplayReport) int {
	total := 0
	for _, result := range report.Results {
		total += result.Applied + result.Failed
	}
	return total
}
