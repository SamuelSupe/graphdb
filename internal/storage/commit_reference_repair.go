package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/graph"
)

type CommitReferenceRepairOptions struct {
	Apply         bool `json:"apply,omitempty"`
	AllowDataLoss bool `json:"allow_data_loss,omitempty"`
}

type ManifestCommitReference struct {
	Kind string `json:"kind"`
	Key  string `json:"key"`
}

type TenantCommitReferenceRepairResult struct {
	TenantID             string                    `json:"tenant_id"`
	Status               string                    `json:"status"`
	ManifestVersion      int64                     `json:"manifest_version"`
	PlannedVersion       int64                     `json:"planned_version"`
	RepairedVersion      int64                     `json:"repaired_version"`
	VersionRollback      bool                      `json:"version_rollback,omitempty"`
	Missing              []ManifestCommitReference `json:"missing,omitempty"`
	RemainingMissing     []ManifestCommitReference `json:"remaining_missing,omitempty"`
	GraphIssues          []RepairIssue             `json:"graph_issues,omitempty"`
	RemainingGraphIssues []RepairIssue             `json:"remaining_graph_issues,omitempty"`
	CheckErrors          []string                  `json:"check_errors,omitempty"`
	Repair               *RepairReport             `json:"repair,omitempty"`
	Error                string                    `json:"error,omitempty"`
}

type CommitReferenceRepairReport struct {
	Apply                 bool                                `json:"apply"`
	AllowDataLoss         bool                                `json:"allow_data_loss"`
	CheckedAt             time.Time                           `json:"checked_at"`
	CompletedAt           time.Time                           `json:"completed_at"`
	TotalTenants          int                                 `json:"total_tenants"`
	HealthyTenants        int                                 `json:"healthy_tenants"`
	InconsistentTenants   int                                 `json:"inconsistent_tenants"`
	RepairedTenants       int                                 `json:"repaired_tenants"`
	BlockedTenants        int                                 `json:"blocked_tenants"`
	FailedTenants         int                                 `json:"failed_tenants"`
	RemainingInconsistent int                                 `json:"remaining_inconsistent"`
	Tenants               []TenantCommitReferenceRepairResult `json:"tenants"`
}

func (s *TenantStore) RepairAllCommitReferences(ctx context.Context, options CommitReferenceRepairOptions) (CommitReferenceRepairReport, error) {
	report := CommitReferenceRepairReport{
		Apply:         options.Apply,
		AllowDataLoss: options.AllowDataLoss,
		CheckedAt:     time.Now().UTC(),
	}
	tenants, err := s.ListTenantsIncludingLegacy(ctx)
	if err != nil {
		return report, err
	}
	report.TotalTenants = len(tenants)
	report.Tenants = make([]TenantCommitReferenceRepairResult, 0, len(tenants))
	for _, tenantID := range tenants {
		if err := ctx.Err(); err != nil {
			report.CompletedAt = time.Now().UTC()
			return report, err
		}
		result := s.inspectTenantCommitReferences(ctx, tenantID)
		if result.Status == "healthy" {
			report.HealthyTenants++
			report.Tenants = append(report.Tenants, result)
			continue
		}
		if result.Status == "error" {
			report.FailedTenants++
			report.RemainingInconsistent++
			report.Tenants = append(report.Tenants, result)
			continue
		}
		report.InconsistentTenants++
		if !options.Apply {
			report.RemainingInconsistent++
			report.Tenants = append(report.Tenants, result)
			continue
		}
		if !options.AllowDataLoss {
			result.Status = "blocked"
			result.Error = "repair requires --allow-data-loss because unrecoverable commit data or invalid graph edges may be discarded"
			report.BlockedTenants++
			report.RemainingInconsistent++
			report.Tenants = append(report.Tenants, result)
			continue
		}
		repair, repairErr := s.RepairTenant(ctx, tenantID, RepairOptions{Apply: true, AllowDataLoss: true})
		result.Repair = &repair
		if repairErr != nil {
			result.Status = "error"
			result.Error = repairErr.Error()
			report.FailedTenants++
			report.RemainingInconsistent++
			report.Tenants = append(report.Tenants, result)
			continue
		}
		verified := s.inspectTenantCommitReferences(ctx, tenantID)
		result.RepairedVersion = verified.ManifestVersion
		if verified.Status != "healthy" {
			result.Status = "error"
			result.Error = "commit references remain inconsistent after repair"
			result.RemainingMissing = verified.Missing
			result.RemainingGraphIssues = verified.GraphIssues
			result.CheckErrors = verified.CheckErrors
			report.FailedTenants++
			report.RemainingInconsistent++
			report.Tenants = append(report.Tenants, result)
			continue
		}
		result.Status = "repaired"
		result.CheckErrors = nil
		report.RepairedTenants++
		report.Tenants = append(report.Tenants, result)
	}
	report.CompletedAt = time.Now().UTC()
	return report, nil
}

func (s *TenantStore) inspectTenantCommitReferences(ctx context.Context, tenantID string) TenantCommitReferenceRepairResult {
	result := TenantCommitReferenceRepairResult{TenantID: tenantID, Status: "healthy"}
	s.clearWriterObjectCacheKey(s.manifestKey(tenantID))
	manifest, meta, err := s.getManifest(ctx, tenantID)
	if err != nil {
		result.Status = "error"
		result.Error = err.Error()
		return result
	}
	result.ManifestVersion = manifest.Version
	for _, issue := range s.manifestCommitReferenceRepairIssues(ctx, tenantID, manifest) {
		switch issue.Code {
		case "manifest_commit_missing":
			result.Missing = append(result.Missing, ManifestCommitReference{Kind: "commit", Key: issue.ResourceID})
		case "manifest_commit_segment_missing":
			result.Missing = append(result.Missing, ManifestCommitReference{Kind: "commit_segment", Key: issue.ResourceID})
		default:
			result.CheckErrors = append(result.CheckErrors, issue.Message)
		}
	}
	if len(result.CheckErrors) > 0 {
		result.Status = "error"
		return result
	}
	if len(result.Missing) == 0 {
		_, loadErr := s.loadManifestGraph(ctx, tenantID, manifest, meta)
		if loadErr == nil {
			return result
		}
		var missingRelationType *graph.MissingRelationTypeError
		if !errors.As(loadErr, &missingRelationType) {
			result.Status = "error"
			result.Error = loadErr.Error()
			return result
		}
		_, dropped, repairErr := s.loadManifestGraphDroppingMissingRelationTypeEdges(ctx, tenantID, manifest, meta)
		if repairErr != nil {
			result.Status = "error"
			result.Error = fmt.Sprintf("plan missing relation type repair: %v", repairErr)
			return result
		}
		if len(dropped) == 0 {
			result.Status = "error"
			result.Error = loadErr.Error()
			return result
		}
		result.Status = "inconsistent"
		result.GraphIssues = missingRelationTypeRepairIssues(dropped)
		result.PlannedVersion, err = nextGraphVersion(manifest.Version)
		if err != nil {
			result.Status = "error"
			result.Error = err.Error()
		}
		return result
	}
	result.Status = "inconsistent"
	planned, err := s.reconstructManifestFromObjects(ctx, tenantID)
	if err != nil {
		result.Status = "error"
		result.Error = fmt.Sprintf("plan manifest reconstruction: %v", err)
		return result
	}
	result.PlannedVersion = planned.Manifest.Version
	result.VersionRollback = planned.Manifest.Version < manifest.Version
	return result
}

func (s *TenantStore) manifestCommitReferenceRepairIssues(ctx context.Context, tenantID string, manifest Manifest) []RepairIssue {
	issues := make([]RepairIssue, 0)
	check := func(kind string, key string, missingCode string, failedCode string, details map[string]any) {
		if err := s.validateTenantObjectKey(tenantID, key); err != nil {
			issues = append(issues, RepairIssue{
				Code:         failedCode,
				Severity:     "error",
				ResourceType: kind,
				ResourceID:   key,
				Message:      err.Error(),
				Repairable:   false,
				Details:      details,
			})
			return
		}
		s.clearWriterObjectCacheKey(key)
		_, err := objectMeta(ctx, s.Objects, key)
		if err == nil {
			return
		}
		if errors.Is(err, ErrNotFound) {
			issues = append(issues, RepairIssue{
				Code:         missingCode,
				Severity:     "error",
				ResourceType: kind,
				ResourceID:   key,
				Message:      fmt.Sprintf("manifest references missing %s object %q", kind, key),
				Repairable:   true,
				Details:      details,
			})
			return
		}
		issues = append(issues, RepairIssue{
			Code:         failedCode,
			Severity:     "error",
			ResourceType: kind,
			ResourceID:   key,
			Message:      fmt.Sprintf("check manifest %s object %q: %v", kind, key, err),
			Repairable:   false,
			Details:      details,
		})
	}
	for _, ref := range manifest.CommitSegments {
		check("commit_segment", ref.Key, "manifest_commit_segment_missing", "manifest_commit_segment_check_failed", map[string]any{
			"first_version": ref.FirstVersion,
			"last_version":  ref.LastVersion,
			"count":         ref.Count,
		})
	}
	for _, key := range manifest.CommitKeys {
		version, _, _ := commitIdentityFromKey(key)
		check("commit", key, "manifest_commit_missing", "manifest_commit_check_failed", map[string]any{"version": version})
	}
	return issues
}
