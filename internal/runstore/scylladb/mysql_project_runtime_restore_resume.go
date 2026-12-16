// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"agentflow/internal/executionstorage"
)

type MySQLScyllaRuntimeRestoreCommitIntent struct {
	Return             executionstorage.ScyllaMySQLReturnIntent
	Plan               MySQLScyllaRuntimeRestorePlan
	VerifiedPlanSHA256 string
	Restorer           string
}

// ApplyMySQLScyllaRuntimeRestore conditionally restores the exact approved
// historical rows. It requires the dedicated restorer role to have already
// been provisioned for the plan. It cannot publish or enable a runtime writer.
func ApplyMySQLScyllaRuntimeRestore(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword, restorerPassword string,
	original, returned *sql.DB, handoff MySQLScyllaHandoffIntent, registration RecoveryRegistration,
	intent MySQLScyllaRuntimeRestoreCommitIntent,
) error {
	if restorerPassword == "" || restorerPassword == auditorPassword {
		return errScyllaRuntimeRestoreRole
	}
	return withMySQLScyllaRuntimeHistoricalRestore(ctx, candidate, auditorPassword, original, returned, handoff, registration, intent, true,
		func(ctx context.Context, target *mySQLScyllaTarget, prepared scyllaRuntimeRestorePrepared, checkFences func(context.Context) error) error {
			return prepared.native.applyWithRuntimeRestorer(ctx, target, prepared.plan, intent.VerifiedPlanSHA256, restorerPassword, checkFences)
		})
}

// VerifyMySQLScyllaRuntimeRestore independently reads the full historical
// union after the dedicated restorer has logged out and its login is fenced.
func VerifyMySQLScyllaRuntimeRestore(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword string,
	original, returned *sql.DB, handoff MySQLScyllaHandoffIntent, registration RecoveryRegistration,
	intent MySQLScyllaRuntimeRestoreCommitIntent,
) (MySQLScyllaRuntimeRestoreReadbackReceipt, error) {
	var receipt MySQLScyllaRuntimeRestoreReadbackReceipt
	err := withMySQLScyllaRuntimeHistoricalRestore(ctx, candidate, auditorPassword, original, returned, handoff, registration, intent, false,
		func(ctx context.Context, target *mySQLScyllaTarget, prepared scyllaRuntimeRestorePrepared, checkFences func(context.Context) error) error {
			var err error
			receipt, err = prepared.native.verifyWithRuntimeRestoreAuditor(ctx, target, prepared.plan, intent.VerifiedPlanSHA256, checkFences)
			return err
		})
	if err != nil {
		return MySQLScyllaRuntimeRestoreReadbackReceipt{}, err
	}
	return receipt, nil
}

func withMySQLScyllaRuntimeHistoricalRestore(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword string,
	original, returned *sql.DB, handoff MySQLScyllaHandoffIntent, registration RecoveryRegistration,
	intent MySQLScyllaRuntimeRestoreCommitIntent, writable bool,
	consume func(context.Context, *mySQLScyllaTarget, scyllaRuntimeRestorePrepared, func(context.Context) error) error,
) error {
	if err := validateMySQLScyllaReturnIntent(candidate, handoff, intent.Return); err != nil {
		return err
	}
	plan, verified := intent.Plan, intent.VerifiedPlanSHA256
	if !validMySQLHistorySHA256(verified) || plan.PlanSHA256 != verified || plan.Binding != intent.Return.Binding() ||
		plan.Kind != scyllaRuntimeRestorePlanKind || plan.Version != scyllaRuntimeRestorePlanVersion || plan.RuntimeWriterAuthorized ||
		original == nil || returned == nil || auditorPassword == "" || candidate.Administrator.Password != "" || candidate.Administrator.Development ||
		!mySQLStageRolePattern.MatchString(intent.Restorer) {
		return errScyllaRuntimeRestorePlan
	}
	unsigned := plan
	unsigned.PlanSHA256 = ""
	digest, err := hashMySQLScyllaReport(unsigned)
	if err != nil || digest != verified {
		return errScyllaRuntimeRestorePlan
	}
	registrationSHA, err := registration.digest()
	if err != nil {
		return err
	}
	config := candidate.Administrator
	config.Username, config.Password = intent.Return.ScyllaAuditor, auditorPassword
	session, err := OpenConnection(ctx, config)
	if err != nil {
		return err
	}
	defer session.Close()
	_, version := scyllaReturnSnapshotVersions(plan.Binding.Source.Format)
	target := &mySQLScyllaTarget{candidate: candidate, admin: session, identity: handoff.Stage.TargetIdentitySHA256,
		runs:    versionedRunsRepo(session, config.Keyspace, version),
		handoff: &mySQLScyllaHandoffRoles{runtime: handoff.RuntimeRole, retiredRuntime: true, returnAuditor: intent.Return.ScyllaAuditor}}
	if err := target.expectMySQLScyllaReturnBinding(ctx, handoff, intent.Return, true); err != nil {
		return err
	}
	target.returnBinding.binding.RecoveryRegistration = registrationSHA
	target.handoff.returnRestorer, target.handoff.restorerWritable = intent.Restorer, writable
	archivedSource := func(ctx context.Context, archive []executionstorage.ScyllaMySQLNativeRow,
		use func(executionstorage.ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error,
	) error {
		return target.withArchivedRuntimeRestoreSource(ctx, original, handoff, plan, archive, use)
	}
	_, err = executionstorage.InspectScyllaMySQLRuntimePostWriteFromArchive(ctx, returned, intent.Return, plan.AuthoritySHA256, archivedSource,
		func(report executionstorage.ScyllaMySQLRuntimePostWriteAudit, baseline executionstorage.ScyllaMySQLReverseCandidateInput,
			readTable func(context.Context, string, func(executionstorage.MySQLReverseStageRow) error) error,
			readRoot func(context.Context, string, func(*executionstorage.MySQLSettledMigrationRoot) error) error,
			checkFences func(context.Context) error,
		) error {
			prepared, err := prepareMySQLScyllaRuntimeRestore(ctx, MySQLScyllaRuntimeRestoreIntent{
				Return: intent.Return, AuthoritySHA256: plan.AuthoritySHA256, AuditSHA256: plan.AuditSHA256,
			}, report, baseline, readTable, readRoot)
			if err != nil {
				return err
			}
			if prepared.plan.PlanSHA256 != verified {
				return errScyllaRuntimeRestorePlan
			}
			return consume(ctx, target, prepared, checkFences)
		})
	return err
}

// Reconstruct the SQL 053 input from the original pinned MySQL export and
// the authenticated candidate's sealed native archive. The old project
// publication remains independently verified. A resumed operation separately
// scans the live ScyllaDB union against the rebuilt immutable restore plan.
func (target *mySQLScyllaTarget) withArchivedRuntimeRestoreSource(ctx context.Context, original *sql.DB,
	handoff MySQLScyllaHandoffIntent, plan MySQLScyllaRuntimeRestorePlan, archived []executionstorage.ScyllaMySQLNativeRow,
	consume func(executionstorage.ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error,
) error {
	_, version := scyllaReturnSnapshotVersions(plan.Binding.Source.Format)
	if original == nil || consume == nil || version == 0 || plan.Binding.Source.ScyllaCandidateSHA256 != target.identity {
		return fmt.Errorf("SQL 065 resume requires the exact original supported source format and candidate identity: %w", errScyllaRuntimeRestorePlan)
	}
	if err := target.checkRuntimeRestoreAuditor(ctx, plan); err != nil {
		return err
	}
	tables, err := reverseSourceTablesForCatalog(version)
	if err != nil {
		return err
	}
	names := make([]string, 0, len(tables))
	for _, table := range tables {
		names = append(names, table.name)
	}
	if err := target.checkHandoffOffline(ctx, "SQL 065 historical restore", names); err != nil {
		return err
	}
	return executionstorage.WithMySQLMongoReverseBaselineWithIssueDispatch(ctx, original, handoff.sourceBinding(),
		func(uuid string, export executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
			checkOriginal func(context.Context) error,
		) error {
			input, err := target.reconstructRuntimeRestoreSource(ctx, uuid, handoff, plan, export, baseline, archived)
			if err != nil {
				return err
			}
			check := func(ctx context.Context) error {
				if err := checkOriginal(ctx); err != nil {
					return err
				}
				if err := target.checkRuntimeRestoreAuditor(ctx, plan); err != nil {
					return err
				}
				return target.checkHandoffOffline(ctx, "SQL 065 historical restore", names)
			}
			if err := consume(input, plan.SourceBindingSHA256, check); err != nil {
				return err
			}
			return check(ctx)
		})
}

func (target *mySQLScyllaTarget) reconstructRuntimeRestoreSource(ctx context.Context, originalUUID string,
	handoff MySQLScyllaHandoffIntent, plan MySQLScyllaRuntimeRestorePlan, original executionstorage.MySQLMongoProjectSnapshot,
	baseline []executionstorage.MySQLReverseStageRow, native []executionstorage.ScyllaMySQLNativeRow,
) (executionstorage.ScyllaMySQLReverseCandidateInput, error) {
	var zero executionstorage.ScyllaMySQLReverseCandidateInput
	proof := plan.Binding.Source
	nativeDigest, err := executionstorage.HashScyllaMySQLNativeRows(native)
	if err != nil || nativeDigest != proof.NativeEvidenceSHA256 {
		return zero, errors.New("SQL 065 resume requires the complete original authenticated ScyllaDB archive")
	}
	raw, err := target.readReverseSourceRecord(ctx)
	if err != nil {
		return zero, err
	}
	fence, err := decodeReverseSourceFence(raw, time.Time{}, "")
	format, version := scyllaReturnSnapshotVersions(proof.Format)
	if err != nil || fence.Handoff != handoff || fence.Rows != len(native) || fence.NativeSnapshotSHA256 != plan.NativeBaselineSHA256 ||
		fence.Version != format || fence.CatalogVersion != version {
		return zero, fmt.Errorf("SQL 065 resume archive does not match the sealed row count, format or native snapshot: %w", errScyllaRuntimeRestorePlan)
	}
	fenceDigest, err := hashMySQLScyllaReport(fence)
	if err != nil || fenceDigest != proof.FenceSHA256 {
		return zero, fmt.Errorf("SQL 065 resume archive belongs to a different sealed source: %w", errScyllaRuntimeRestorePlan)
	}
	stage, manifest, err := target.proveScyllaReverseOriginalImport(ctx, fence, original, proof.Format)
	if err != nil {
		return zero, err
	}
	archive := scyllaReverseArchive{byTable: make(map[string][]ScyllaMySQLReverseNativeRow),
		issueDispatch: stage.Version == executionstorage.MySQLMongoIssueDispatchExportVersion}
	for _, row := range native {
		entry := ScyllaMySQLReverseNativeRow(row)
		if err := archive.capture(entry.Table, entry.Columns, recommissionCells(entry)); err != nil {
			return zero, err
		}
	}
	computed, err := target.projectScyllaReverseArchive(ctx, fence, fenceDigest, original, baseline, proof.Format, stage, manifest, archive)
	if err != nil {
		return zero, err
	}
	if computed.Plan.SourceSHA256 != proof.SourceSHA256 || computed.Plan.NativeEvidenceSHA256 != nativeDigest ||
		computed.Plan.NativeSnapshotSHA256 != plan.NativeBaselineSHA256 || computed.Plan.ProjectID != proof.ProjectID {
		return zero, fmt.Errorf("SQL 065 resume archive did not reproduce the sealed typed SQL baseline: %w", errScyllaRuntimeRestorePlan)
	}
	return executionstorage.ScyllaMySQLReverseCandidateInput{Proof: proof, OriginalServerUUID: originalUUID,
		Rows: computed.MySQLRows, Native: native, NativeSnapshotSHA256: computed.Plan.NativeSnapshotSHA256}, nil
}
