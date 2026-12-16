package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path"
	"slices"
	"sort"
	"strings"
	"time"
)

// ShadowDRProbeOptions configures a read-only Shadow DR verification probe.
type ShadowDRProbeOptions struct {
	// IgnoreCoordSnapshots forces archive-only replay (skipping S3 coordinator
	// snapshots) to verify cold-path archive completeness.
	IgnoreCoordSnapshots bool
	// MaxVersionLag is the maximum tolerated version gap between live manifest
	// and DR-recoverable state before marking the probe degraded (default 0).
	MaxVersionLag int64
	// MaxTimeLagSeconds is the maximum tolerated timestamp lag (default 0 = no
	// extra time tolerance when versions lag).
	MaxTimeLagSeconds float64
}

// ShadowDRTenantProbe describes DR recoverability and RPO lag for one tenant.
type ShadowDRTenantProbe struct {
	TenantID         string  `json:"tenant_id"`
	LiveVersion      int64   `json:"live_version"`
	RecoveredVersion int64   `json:"recovered_version"`
	VersionLag       int64   `json:"version_lag"`
	TimeLagSeconds   float64 `json:"time_lag_seconds,omitempty"`
	Status           string  `json:"status"` // "ok", "lagging", "missing", "diverged", "resurrected"
	Detail           string  `json:"detail,omitempty"`
}

// ShadowDRProbeReport summarizes a read-only Shadow DR probe across all active
// tenants so operators can continuously monitor real RPO and archive health
// without mutating live coordinator or S3 state.
type ShadowDRProbeReport struct {
	WALCheckpointsChecked     int                   `json:"wal_checkpoints_checked,omitempty"`
	WALCheckpointsUnconfirmed int                   `json:"wal_checkpoints_unconfirmed,omitempty"`
	Mode                      string                `json:"mode"` // "coordinated" or "s3cas"
	CheckedAt                 time.Time             `json:"checked_at"`
	DurationMS                int64                 `json:"duration_ms"`
	BaseCoordSnapshot         string                `json:"base_coord_snapshot,omitempty"`
	RebuiltRevision           uint64                `json:"rebuilt_revision,omitempty"`
	TotalTenants              int                   `json:"total_tenants"`
	RecoverableTenants        int                   `json:"recoverable_tenants"`
	MissingOrStaleTenants     int                   `json:"missing_or_stale_tenants"`
	RPOVersionLagMax          int64                 `json:"rpo_version_lag_max"`
	RPOTimeLagSecondsMax      float64               `json:"rpo_time_lag_seconds_max"`
	IntactRatio               float64               `json:"intact_ratio"`
	Healthy                   bool                  `json:"healthy"`
	Tenants                   []ShadowDRTenantProbe `json:"tenants,omitempty"`
	Error                     string                `json:"error,omitempty"`
}

// LastShadowDRProbe returns the most recently completed ShadowDRProbeReport on
// this store (nil if no probe has executed yet).
func (s *TenantStore) LastShadowDRProbe() *ShadowDRProbeReport {
	if s == nil {
		return nil
	}
	report := s.lastDRProbe.Load()
	if report == nil {
		return nil
	}
	out := *report
	out.Tenants = slices.Clone(report.Tenants)
	return &out
}

// RunShadowDRProbe executes a zero-mutation Shadow DR dry-run verification:
//   - In coordinated mode: runs RebuildCoordFromS3(DryRun: true) against the
//     underlying S3 blob store and compares every recovered tenant version
//     against live coordinator manifests (including divergence, skipped corrupt
//     archives, and zombie-purged tenant resurrection checks).
//   - In pure S3-CAS mode: audits every tenant's live manifest and deeply
//     verifies its referenced sharded snapshot catalog/schema/pages/edge shards,
//     monolithic snapshot, and tail commit objects exist on S3.
func (s *TenantStore) RunShadowDRProbe(ctx context.Context, opts ShadowDRProbeOptions) (ShadowDRProbeReport, error) {
	started := time.Now()
	report := ShadowDRProbeReport{
		Mode:      "s3cas",
		CheckedAt: started.UTC(),
	}
	cs := FindCoordinatedObjectStore(s.Objects)
	if cs != nil {
		report.Mode = "coordinated"
	}

	tenants, err := s.ListTenants(ctx)
	if err != nil {
		report.DurationMS = time.Since(started).Milliseconds()
		report.Error = err.Error()
		s.storeDRProbeReport(report)
		return report, err
	}
	sort.Strings(tenants)

	type liveInfo struct {
		tenantID string
		manifest Manifest
	}
	live := make([]liveInfo, 0, len(tenants))
	liveSet := make(map[string]struct{}, len(tenants))
	for _, tid := range tenants {
		man, _, mErr := s.getManifest(withExpectedObjectNotFound(ctx), tid)
		if errors.Is(mErr, ErrNotFound) {
			continue
		}
		if mErr != nil {
			report.DurationMS = time.Since(started).Milliseconds()
			report.Error = mErr.Error()
			s.storeDRProbeReport(report)
			return report, mErr
		}
		if man.Version <= 0 {
			continue
		}
		live = append(live, liveInfo{tenantID: tid, manifest: man})
		liveSet[tid] = struct{}{}
	}
	report.TotalTenants = len(live)

	if cs != nil {
		rebuildRep, rErr := RebuildCoordFromS3(ctx, CoordRebuildOptions{
			Blobs:                cs.Blobs(),
			Prefix:               s.Prefix,
			DryRun:               true,
			IgnoreCoordSnapshots: opts.IgnoreCoordSnapshots,
		})
		if rErr == nil {
			// Compare with live state after the dry run. Concurrent publication
			// can cause a conservative warning until the next probe.
			var items []ObjectInfo
			items, _, rErr = cs.listControlObjects(ctx, path.Join(cs.prefix, "wal/writers")+"/", "", 0)
			for _, item := range items {
				if rErr != nil {
					break
				}
				if _, sub, ok := cs.walStreamFromKey(item.Key); !ok || sub != ingestWALCheckpointObject {
					continue
				}
				var data []byte
				data, rErr = cs.Get(ctx, item.Key)
				if rErr != nil {
					break
				}
				report.WALCheckpointsChecked++
				if digest, ok := rebuildRep.walDigests[item.Key]; !ok || sha256.Sum256(data) != digest {
					report.WALCheckpointsUnconfirmed++
				}
				delete(rebuildRep.walDigests, item.Key)
			}
			// Remaining keys exist only in the recovered image.
			if rErr == nil {
				report.WALCheckpointsChecked += len(rebuildRep.walDigests)
				report.WALCheckpointsUnconfirmed += len(rebuildRep.walDigests)
			}
		}
		if rErr != nil {
			report.DurationMS = time.Since(started).Milliseconds()
			report.Error = rErr.Error()
			s.storeDRProbeReport(report)
			return report, rErr
		}
		report.BaseCoordSnapshot = rebuildRep.BaseCoordSnapshot
		report.RebuiltRevision = rebuildRep.RebuiltRevision
		recByTenant := make(map[string]CoordRebuildTenantSummary, len(rebuildRep.Tenants))
		for _, t := range rebuildRep.Tenants {
			recByTenant[t.TenantID] = t
		}
		for _, item := range live {
			rec, ok := recByTenant[item.tenantID]
			tp := ShadowDRTenantProbe{
				TenantID:    item.tenantID,
				LiveVersion: item.manifest.Version,
			}
			if !ok {
				tp.Status = "missing"
				tp.VersionLag = item.manifest.Version
				tp.Detail = "tenant manifest not yet recoverable from S3 coord snapshots or archives"
				report.MissingOrStaleTenants++
			} else {
				tp.RecoveredVersion = rec.Version
				skipped := rec.skippedArchiveDetail()
				switch {
				case rec.Version > item.manifest.Version:
					tp.Status = "diverged"
					tp.VersionLag = rec.Version - item.manifest.Version
					tp.Detail = fmt.Sprintf("recovered v%d exceeds live v%d (control-plane divergence or stale live view)", rec.Version, item.manifest.Version)
					report.MissingOrStaleTenants++
				case rec.Version == item.manifest.Version:
					if rec.differentHead(item.manifest) {
						tp.Status = "diverged"
						tp.Detail = fmt.Sprintf("recovered v%d has a different head commit or graph digest", rec.Version)
						report.MissingOrStaleTenants++
					} else if skipped != "" {
						tp.Status = "diverged"
						tp.Detail = fmt.Sprintf("recovered v%d after skipping %s", rec.Version, skipped)
						report.MissingOrStaleTenants++
					} else {
						tp.Status = "ok"
						report.RecoverableTenants++
					}
				default:
					tp.VersionLag = item.manifest.Version - rec.Version
					tp.Status = "lagging"
					if !item.manifest.UpdatedAt.IsZero() && !rec.UpdatedAt.IsZero() {
						lagSec := item.manifest.UpdatedAt.Sub(rec.UpdatedAt).Seconds()
						if lagSec < 0 {
							lagSec = 0
						}
						tp.TimeLagSeconds = lagSec
					} else if !item.manifest.UpdatedAt.IsZero() {
						lagSec := time.Since(item.manifest.UpdatedAt).Seconds()
						if lagSec < 0 {
							lagSec = 0
						}
						tp.TimeLagSeconds = lagSec
					}
					tp.Detail = fmt.Sprintf("recovered v%d lags live v%d by %d versions", rec.Version, item.manifest.Version, tp.VersionLag)
					if skipped == "" && tp.VersionLag <= opts.MaxVersionLag && (opts.MaxTimeLagSeconds <= 0 || tp.TimeLagSeconds <= opts.MaxTimeLagSeconds) {
						report.RecoverableTenants++
					} else {
						if skipped != "" {
							tp.Detail = fmt.Sprintf("%s (skipped %s)", tp.Detail, skipped)
						}
						report.MissingOrStaleTenants++
					}
				}
			}
			if tp.VersionLag > report.RPOVersionLagMax {
				report.RPOVersionLagMax = tp.VersionLag
			}
			if tp.TimeLagSeconds > report.RPOTimeLagSecondsMax {
				report.RPOTimeLagSecondsMax = tp.TimeLagSeconds
			}
			report.Tenants = append(report.Tenants, tp)
		}
		// Flag any tenant recovered by DR rebuild that is absent from live
		// coordinator state (e.g., purged tenant resurrected by stale archives).
		extraTenants := make([]CoordRebuildTenantSummary, 0)
		for _, rec := range rebuildRep.Tenants {
			if rec.Version <= 0 {
				continue
			}
			if _, isLive := liveSet[rec.TenantID]; isLive {
				continue
			}
			// Re-check live manifest to avoid false positives for a tenant
			// created concurrently after ListTenants.
			if liveMan, _, mErr := s.getManifest(withExpectedObjectNotFound(ctx), rec.TenantID); mErr == nil && liveMan.Version > 0 {
				continue
			}
			extraTenants = append(extraTenants, rec)
		}
		sort.Slice(extraTenants, func(i, j int) bool { return extraTenants[i].TenantID < extraTenants[j].TenantID })
		for _, rec := range extraTenants {
			tp := ShadowDRTenantProbe{
				TenantID:         rec.TenantID,
				LiveVersion:      0,
				RecoveredVersion: rec.Version,
				VersionLag:       rec.Version,
				Status:           "resurrected",
				Detail:           fmt.Sprintf("absent/purged live tenant resurrected at v%d by DR rebuild", rec.Version),
			}
			report.MissingOrStaleTenants++
			if tp.VersionLag > report.RPOVersionLagMax {
				report.RPOVersionLagMax = tp.VersionLag
			}
			report.Tenants = append(report.Tenants, tp)
		}
	} else {
		rawObjects := unwrapWriterObjectCache(s.Objects)
		for _, item := range live {
			tp := ShadowDRTenantProbe{
				TenantID:         item.tenantID,
				LiveVersion:      item.manifest.Version,
				RecoveredVersion: item.manifest.Version,
				Status:           "ok",
			}
			missingKey, err := firstMissingManifestRef(ctx, rawObjects, item.manifest, nil)
			if err != nil {
				report.DurationMS = time.Since(started).Milliseconds()
				report.Error = err.Error()
				s.storeDRProbeReport(report)
				return report, err
			}
			if missingKey != "" {
				tp.Status = "missing"
				tp.RecoveredVersion = 0
				tp.VersionLag = item.manifest.Version
				tp.Detail = fmt.Sprintf("referenced object %q is missing or inconsistent", missingKey)
				report.MissingOrStaleTenants++
				if tp.VersionLag > report.RPOVersionLagMax {
					report.RPOVersionLagMax = tp.VersionLag
				}
			} else {
				report.RecoverableTenants++
			}
			report.Tenants = append(report.Tenants, tp)
		}
	}

	if report.TotalTenants == 0 {
		if report.MissingOrStaleTenants == 0 {
			report.IntactRatio = 1.0
			report.Healthy = true
		} else {
			report.IntactRatio = 0.0
			report.Healthy = false
		}
	} else {
		report.IntactRatio = float64(report.RecoverableTenants) / float64(report.TotalTenants)
		report.Healthy = report.MissingOrStaleTenants == 0
	}
	report.Healthy = report.Healthy && report.WALCheckpointsUnconfirmed == 0
	report.DurationMS = time.Since(started).Milliseconds()
	s.storeDRProbeReport(report)
	return report, nil
}

func (r CoordRebuildTenantSummary) skippedArchiveDetail() string {
	var parts []string
	if r.SkippedInvalid > 0 {
		parts = append(parts, fmt.Sprintf("%d invalid/dangling archive manifests", r.SkippedInvalid))
	}
	if r.SkippedInvalidMetadata > 0 {
		parts = append(parts, fmt.Sprintf("%d invalid or missing metadata snapshots", r.SkippedInvalidMetadata))
	}
	return strings.Join(parts, " and ")
}

func (r CoordRebuildTenantSummary) differentHead(live Manifest) bool {
	if live.HeadCommitID != "" && r.headCommitID != "" && r.headCommitID != live.HeadCommitID {
		return true
	}
	// Older manifests may predate content hashes or use another algorithm.
	a, _, ok := strings.Cut(live.DataHash, ":")
	b, _, otherOK := strings.Cut(r.dataHash, ":")
	return ok && otherOK && a == b && r.dataHash != live.DataHash
}

func (s *TenantStore) storeDRProbeReport(report ShadowDRProbeReport) {
	report.Tenants = slices.Clone(report.Tenants)
	s.lastDRProbe.Store(&report)
}
