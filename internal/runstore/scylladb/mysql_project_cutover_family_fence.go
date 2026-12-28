// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const (
	cutoverFamilyReturnFenceScope = "isolated-v46-family-return-source-fence"
	cutoverFamilyReturnFenceKind  = "scylladb-mysql-cutover-family-source-fence"
)

var (
	errCutoverFamilyReturnFence   = errors.New("ScyllaDB family return source fence differs from the approved offline return")
	errCutoverFamilyRuntimeSealed = errors.New("ScyllaDB cutover runtime is closed by its family return source fence or an unavailable fence read")
)

// MySQLScyllaCutoverFamilyFenceReceipt is the immutable source-side decision.
// No runtime credentials or raw archive payloads are stored in the journal.
type MySQLScyllaCutoverFamilyFenceReceipt struct {
	Kind                       string                             `json:"kind"`
	Version                    int                                `json:"version"`
	Keyspace                   string                             `json:"keyspace"`
	SourceIdentitySHA256       string                             `json:"sourceIdentitySha256"`
	VerifiedNativeReportSHA256 string                             `json:"verifiedNativeReportSha256"`
	Plan                       MySQLScyllaCutoverFamilyReturnPlan `json:"plan"`
	PlanSHA256                 string                             `json:"planSha256"`
	ArchiveSHA256              string                             `json:"archiveSha256"`
	ProjectionSHA256           string                             `json:"projectionSha256"`
	ProjectionScope            string                             `json:"projectionScope,omitempty"`
	SealedAt                   time.Time                          `json:"sealedAt"`
}

// CheckMySQLScyllaCutoverFamilyFence seals with DBA credentials or independently
// verifies an existing seal with only the offline auditor. Both paths hold the
// original and returned MySQL evidence during source snapshot verification.
func CheckMySQLScyllaCutoverFamilyFence(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, apiRole,
	cutoverSHA256, nativeReportSHA256, familySHA256, planSHA256, archiveSHA256, projectionSHA256, fenceSHA256 string,
	archive MySQLScyllaCutoverFamilyArchive, original, returned *sql.DB,
) (MySQLScyllaCutoverFamilyFenceReceipt, error) {
	return withMySQLScyllaCutoverFamilyFence(ctx, candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
		nativeReportSHA256, familySHA256, planSHA256, archiveSHA256, projectionSHA256, fenceSHA256, archive, original, returned, nil)
}

func withMySQLScyllaCutoverFamilyFence(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, apiRole,
	cutoverSHA256, nativeReportSHA256, familySHA256, planSHA256, archiveSHA256, projectionSHA256, fenceSHA256 string,
	archive MySQLScyllaCutoverFamilyArchive, original, returned *sql.DB,
	use func(executionstorage.ScyllaMySQLFamilyReturnSourceEvidence, func(context.Context) error) error,
) (MySQLScyllaCutoverFamilyFenceReceipt, error) {
	var result MySQLScyllaCutoverFamilyFenceReceipt
	write := candidate.Administrator.Password != ""
	if (write && (fenceSHA256 != "" || use != nil)) || (!write && !validMySQLHistorySHA256(fenceSHA256)) ||
		!validMySQLHistorySHA256(nativeReportSHA256) || !validMySQLHistorySHA256(familySHA256) ||
		!validMySQLHistorySHA256(projectionSHA256) || archive.Keyspace != candidate.Administrator.Keyspace ||
		archive.Plan.VerifiedCutoverSHA256 != cutoverSHA256 || archive.Plan.VerifiedFamilySHA256 != familySHA256 ||
		!validMySQLHistorySHA256(archive.Plan.DependencySHA256) {
		return result, errCutoverFamilyReturnFence
	}
	evidence, scope, err := archive.cutoverMySQLReturnSource(planSHA256, archiveSHA256, projectionSHA256)
	if err != nil {
		return result, err
	}
	_, err = withCutoverBusinessReportMaintenance(ctx, candidate, auditorRole, auditorPassword, apiRole, cutoverSHA256,
		nativeReportSHA256, scyllaCutoverRunFamilyVersion, original, returned, true,
		func(ctx context.Context, target *mySQLScyllaTarget, state scyllaCutoverCatalogExtension, sources cutoverFrozenSQLSources,
			recheck func(context.Context, scyllaCutoverCatalogExtension) error,
		) error {
			observed, err := hashMySQLScyllaReport(state.runFamilyReceipt(cutoverSHA256, nativeReportSHA256))
			if err != nil || observed != familySHA256 {
				return errCutoverFamilyReturnFence
			}
			check := func(ctx context.Context) error {
				plan, err := target.planCutoverFamilyReturn(ctx, cutoverSHA256, familySHA256,
					archive.OrdinaryDependencies != nil, archive.Plan.OrdinarySealClocksSHA256 != "", archive.Plan.OrdinaryDeletedDispatches > 0, nil)
				if err != nil {
					return err
				}
				if plan != archive.Plan {
					return errCutoverFamilyReturnFence
				}
				return recheck(ctx, state)
			}
			if err := check(ctx); err != nil {
				return err
			}
			want := MySQLScyllaCutoverFamilyFenceReceipt{Kind: cutoverFamilyReturnFenceKind, Version: 1,
				Keyspace: archive.Keyspace, SourceIdentitySHA256: target.identity, VerifiedNativeReportSHA256: nativeReportSHA256,
				Plan: archive.Plan, PlanSHA256: planSHA256, ArchiveSHA256: archiveSHA256, ProjectionSHA256: projectionSHA256, ProjectionScope: scope}
			observedFence, committed, err := target.confirmCutoverFamilyReturnFence(ctx, want, write, fenceSHA256)
			if err != nil {
				return err
			}
			// A failure after writing leaves the fence in force. A retry must
			// revalidate the exact snapshot and can only return the same decision.
			if committed {
				if err := check(ctx); err != nil {
					return err
				}
			}
			if use != nil {
				evidence.OriginalServerUUID, evidence.ReturnedServerUUID = sources.originalUUID, sources.returnedUUID
				if scope == cutoverExecutionMySQLProjectionKind {
					evidence.ReadRetainedHistory = sources.readRetainedHistory
				}
				if err := use(evidence, func(ctx context.Context) error {
					if err := check(ctx); err != nil {
						return err
					}
					verified, _, err := target.confirmCutoverFamilyReturnFence(ctx, want, false, fenceSHA256)
					if err != nil || verified != observedFence {
						return errCutoverFamilyReturnFence
					}
					return nil
				}); err != nil {
					return err
				}
			}
			result = observedFence
			return nil
		})
	if err != nil {
		return MySQLScyllaCutoverFamilyFenceReceipt{}, err
	}
	return result, nil
}

func (archive MySQLScyllaCutoverFamilyArchive) cutoverMySQLReturnSource(planSHA, archiveSHA, projectionSHA string,
) (executionstorage.ScyllaMySQLFamilyReturnSourceEvidence, string, error) {
	var evidence executionstorage.ScyllaMySQLFamilyReturnSourceEvidence
	family, err := archive.ProjectMySQLFamilyRows(planSHA, archiveSHA)
	if err != nil {
		return evidence, "", err
	}
	familySHA, err := hashMySQLScyllaReport(family.Receipt)
	if err != nil || archive.Dependencies == nil {
		return evidence, "", errCutoverFamilyReturnFence
	}
	if familySHA == projectionSHA {
		evidence.Dependencies = *archive.Dependencies
		evidence.Workflows, err = archive.MySQLFamilyWorkflowRevisions(planSHA)
		if err != nil {
			return evidence, "", err
		}
		evidence.Rows, err = cutoverMySQLFamilyRows(family)
		return evidence, "", err
	}
	if archive.OrdinaryDependencies == nil {
		return evidence, "", errCutoverFamilyReturnFence
	}
	combined, err := archive.projectMySQLExecutionRows(planSHA, archiveSHA, family)
	if err != nil {
		return evidence, "", err
	}
	combinedSHA, err := hashMySQLScyllaReport(combined.Receipt)
	if err != nil || combinedSHA != projectionSHA {
		return evidence, "", errCutoverFamilyReturnFence
	}
	if err := checkCutoverExecutionReturnReady(combined.Receipt.Ordinary); err != nil {
		return evidence, "", err
	}
	evidence.Dependencies, evidence.Workflows, evidence.Rows = combined.Dependencies, combined.Workflows, combined.Rows
	evidence.DeletedRunIDs = combined.DeletedRunIDs
	return evidence, cutoverExecutionMySQLProjectionKind, nil
}

func (target *mySQLScyllaTarget) readCutoverFamilyReturnFence(ctx context.Context) ([]byte, error) {
	var raw []byte
	table := qualifiedTable(target.candidate.Administrator.Keyspace, scyllaProjectCutoverTable)
	err := target.runs.query(ctx, "SELECT receipt FROM "+table+" WHERE scope=?", cutoverFamilyReturnFenceScope).
		Consistency(gocql.LocalSerial).Scan(&raw)
	return raw, err
}

func (target *mySQLScyllaTarget) requireCutoverFamilyReturnUnsealed(ctx context.Context) error {
	_, err := target.readCutoverFamilyReturnFence(ctx)
	if !errors.Is(err, gocql.ErrNotFound) {
		return errCutoverFamilyRuntimeSealed
	}
	return nil
}

func (target *mySQLScyllaTarget) confirmCutoverFamilyReturnFence(ctx context.Context, want MySQLScyllaCutoverFamilyFenceReceipt,
	write bool, pin string,
) (MySQLScyllaCutoverFamilyFenceReceipt, bool, error) {
	var zero MySQLScyllaCutoverFamilyFenceReceipt
	raw, err := target.readCutoverFamilyReturnFence(ctx)
	committed := write && errors.Is(err, gocql.ErrNotFound)
	if committed {
		want.SealedAt = time.Now().UTC().Truncate(time.Microsecond)
		body, marshalErr := json.Marshal(want)
		if marshalErr != nil {
			return zero, false, marshalErr
		}
		if _, err := decodeCutoverFamilyReturnFence(body); err != nil {
			return zero, false, err
		}
		db := catalogDB{session: target.admin, keyspace: want.Keyspace}
		query := "INSERT INTO " + qualifiedTable(want.Keyspace, scyllaProjectCutoverTable) + " (scope,receipt) VALUES (?,?) IF NOT EXISTS"
		_, writeErr := db.catalogLWT(ctx, query, cutoverFamilyReturnFenceScope, body)
		check, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
		defer cancel()
		raw, err = target.readCutoverFamilyReturnFence(check)
		if err != nil {
			return zero, false, errors.Join(ErrRunCommitUnknown, writeErr)
		}
	}
	if err != nil {
		return zero, false, errCutoverFamilyReturnFence
	}
	found, err := decodeCutoverFamilyReturnFence(raw)
	if err != nil {
		return zero, false, err
	}
	want.SealedAt = found.SealedAt
	if found != want || pin != "" && artifactDigest(append(bytes.Clone(raw), '\n')) != pin {
		return zero, false, errCutoverFamilyReturnFence
	}
	return found, committed, nil
}

func decodeCutoverFamilyReturnFence(raw []byte) (MySQLScyllaCutoverFamilyFenceReceipt, error) {
	var found, zero MySQLScyllaCutoverFamilyFenceReceipt
	if len(raw) == 0 || len(raw) > 4096 || json.Unmarshal(raw, &found) != nil || found.Kind != cutoverFamilyReturnFenceKind || found.Version != 1 ||
		validateKeyspace(found.Keyspace) != nil || found.SealedAt.IsZero() || found.SealedAt.Location() != time.UTC || found.SealedAt.Nanosecond()%1000 != 0 {
		return zero, errCutoverFamilyReturnFence
	}
	plan := found.Plan
	if found.ProjectionScope != "" && (found.ProjectionScope != cutoverExecutionMySQLProjectionKind || plan.OrdinaryDependencySHA256 == "") {
		return zero, errCutoverFamilyReturnFence
	}
	if plan.Kind != "scylladb-mysql-cutover-family-return-plan" || plan.Format != cutoverFamilyReturnSnapshotFormat ||
		plan.CatalogVersion != scyllaCutoverRunFamilyVersion || plan.NativeRows < 0 || plan.NativeRows > reverseSourceMaxRows ||
		plan.RootRuns < 0 || plan.ChildRuns < 0 || plan.SealedUnpublishedAttempts < 0 || plan.RootRuns > plan.NativeRows ||
		plan.ChildRuns > plan.NativeRows || plan.SealedUnpublishedAttempts > plan.NativeRows ||
		plan.OrdinaryDependencySHA256 != "" && !validMySQLHistorySHA256(plan.OrdinaryDependencySHA256) ||
		plan.OrdinarySealClocksSHA256 != "" && (plan.OrdinaryDependencySHA256 == "" || !validMySQLHistorySHA256(plan.OrdinarySealClocksSHA256)) ||
		plan.OrdinaryDeletedDispatches < 0 || plan.OrdinaryDeletedDispatches > plan.NativeRows ||
		plan.OrdinaryDeletedDispatches > 0 && plan.OrdinaryDependencySHA256 == "" {
		return zero, errCutoverFamilyReturnFence
	}
	for _, digest := range []string{found.SourceIdentitySHA256, found.VerifiedNativeReportSHA256, found.PlanSHA256, found.ArchiveSHA256,
		found.ProjectionSHA256, plan.VerifiedCutoverSHA256, plan.VerifiedFamilySHA256, plan.NativeSnapshotSHA256, plan.DependencySHA256} {
		if !validMySQLHistorySHA256(digest) {
			return zero, errCutoverFamilyReturnFence
		}
	}
	planSHA, err := hashMySQLScyllaReport(plan)
	if err != nil || planSHA != found.PlanSHA256 {
		return zero, errCutoverFamilyReturnFence
	}
	canonical, err := json.Marshal(found)
	if err != nil || !bytes.Equal(raw, canonical) {
		return zero, errCutoverFamilyReturnFence
	}
	return found, nil
}
