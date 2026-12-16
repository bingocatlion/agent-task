// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"

	"github.com/gocql/gocql"
)

var errScyllaRuntimeRestoreRole = errors.New("SQL 065 restore requires an exclusive project restorer with the exact verified per-table grants")

// Only the relations carrying planned immutable additions may be writable.
// Catalog, handoff, old publication, identity and live Runner authority rows
// cannot be added to this grant profile by an operator-supplied report.
func (i *scyllaRuntimeRestoreNativeInventory) runtimeRestorePermissions(plan MySQLScyllaRuntimeRestorePlan,
	verifiedPlanSHA string,
) (map[[2]string]bool, error) {
	if err := i.checkVerifiedPlan(plan, verifiedPlanSHA); err != nil {
		return nil, err
	}
	keyspace := plan.Binding.Source.Keyspace
	if validateKeyspace(keyspace) != nil {
		return nil, errScyllaRuntimeRestoreRole
	}
	permissions := make(map[[2]string]bool, 2*len(plan.NativeRowCounts))
	for table := range plan.NativeRowCounts {
		switch table {
		case runCommandTable, mySQLRunAliasTable, runIndexTable, runIndexBucketsTable, mySQLStageRowsTable,
			artifactBlobTable, artifactChunkTable, checkpointArchiveChunkTable:
			resource := "<table " + keyspace + "." + table + ">"
			permissions[[2]string{resource, "SELECT"}] = true
			permissions[[2]string{resource, "MODIFY"}] = true
		default:
			return nil, errScyllaRuntimeRestoreRole
		}
	}
	return permissions, nil
}

func checkScyllaRuntimeRestorerGrants(ctx context.Context, writer *gocql.Session, restorer string, want map[[2]string]bool) error {
	if writer == nil || len(want) == 0 || !mySQLStageRolePattern.MatchString(restorer) {
		return errScyllaRuntimeRestoreRole
	}
	quoted := `"` + restorer + `"`
	memberships := writer.QueryWithContext(ctx, "LIST ROLES OF "+quoted).Iter()
	for row := map[string]any{}; memberships.MapScan(row); row = map[string]any{} {
		if name, _ := row["role"].(string); name != restorer {
			return errors.Join(errScyllaRuntimeRestoreRole, memberships.Close())
		}
	}
	if err := memberships.Close(); err != nil {
		return errScyllaRuntimeRestoreRole
	}
	grants := writer.QueryWithContext(ctx, "LIST ALL PERMISSIONS OF "+quoted).Iter()
	seen := make(map[[2]string]bool, len(want))
	for row := map[string]any{}; grants.MapScan(row); row = map[string]any{} {
		grantee, _ := row["role"].(string)
		resource, _ := row["resource"].(string)
		permission, _ := row["permission"].(string)
		key := [2]string{resource, permission}
		if grantee != restorer || !want[key] || seen[key] {
			return errors.Join(errScyllaRuntimeRestoreRole, grants.Close())
		}
		seen[key] = true
	}
	if err := grants.Close(); err != nil || len(seen) != len(want) {
		return errScyllaRuntimeRestoreRole
	}
	return nil
}

func (target *mySQLScyllaTarget) checkRuntimeRestoreAuditor(ctx context.Context, plan MySQLScyllaRuntimeRestorePlan) error {
	if target.handoff == nil || !target.handoff.retiredRuntime || !mySQLStageRolePattern.MatchString(target.handoff.returnRestorer) ||
		target.candidate.Administrator.Development || target.handoff.restoreInstalling || target.restoreCatalog != nil ||
		target.returnBinding == nil || !target.returnBinding.required || target.returnBinding.binding.Target != plan.Binding ||
		target.returnBinding.binding.NativeSnapshotSHA256 != plan.NativeBaselineSHA256 || !validMySQLHistorySHA256(plan.SourceBindingSHA256) {
		return errScyllaRuntimeRestoreRole
	}
	if slices.Contains([]string{target.candidate.Administrator.Username, target.candidate.Stager, target.candidate.Reader,
		target.handoff.runtime, target.handoff.returnAuditor}, target.handoff.returnRestorer) {
		return errScyllaRuntimeRestoreRole
	}
	if err := target.checkReturnAuditor(ctx); err != nil {
		return err
	}
	current, err := target.readMySQLScyllaReturnBinding(ctx)
	if err != nil || current != target.returnBinding.binding {
		return errScyllaRuntimeRestoreRole
	}
	digest, err := hashMySQLScyllaReport(current)
	if err != nil || digest != plan.SourceBindingSHA256 {
		return errScyllaRuntimeRestoreRole
	}
	return nil
}

// applyWithRuntimeRestorer opens only the dedicated historical restorer. The
// caller pins and rechecks both MySQL sources for the entire operation.
func (i *scyllaRuntimeRestoreNativeInventory) applyWithRuntimeRestorer(ctx context.Context, auditor *mySQLScyllaTarget,
	plan MySQLScyllaRuntimeRestorePlan, verifiedPlanSHA, restorerPassword string, checkMySQLFences func(context.Context) error,
) error {
	if auditor == nil || auditor.handoff == nil || !auditor.handoff.restorerWritable || restorerPassword == "" || checkMySQLFences == nil {
		return errScyllaRuntimeRestoreRole
	}
	want, err := i.runtimeRestorePermissions(plan, verifiedPlanSHA)
	if err != nil {
		return err
	}
	journal, err := newScyllaRuntimeRestoreJournal(plan, auditor.handoff.returnRestorer)
	if err != nil {
		return err
	}
	// The future readback digest has the same fixed size as the plan digest.
	// Refuse a cohort that cannot fit its immutable publication before writing.
	if _, err := i.runtimeRestorePublication(plan, journal, verifiedPlanSHA).wire(); err != nil {
		return errors.New("SQL 065 restore cannot publish the exact approved dispatch cohort")
	}
	if err := checkMySQLFences(ctx); err != nil {
		return err
	}
	if err := auditor.checkRuntimeRestoreAuditor(ctx, plan); err != nil {
		return err
	}
	config := auditor.candidate.Administrator
	config.Username, config.Password = auditor.handoff.returnRestorer, restorerPassword
	session, err := OpenConnection(ctx, config)
	if err != nil {
		return err
	}
	defer session.Close()
	_, version := scyllaReturnSnapshotVersions(plan.Binding.Source.Format)
	writer := &mySQLScyllaTarget{candidate: auditor.candidate, runs: versionedRunsRepo(session, config.Keyspace, version)}
	check := func(ctx context.Context) error {
		if err := checkMySQLFences(ctx); err != nil {
			return err
		}
		if err := auditor.checkRuntimeRestoreAuditor(ctx, plan); err != nil {
			return err
		}
		return checkScyllaRuntimeRestorerGrants(ctx, session, config.Username, want)
	}
	prepared := false
	return i.restoreRuntimeNativeRows(ctx, plan, verifiedPlanSHA, check,
		func(ctx context.Context, capture scyllaReverseRowCapture) (map[string]gocql.UUID, error) {
			return journal.scan(ctx, i, auditor, plan, prepared, capture)
		}, func(ctx context.Context, row ScyllaMySQLReverseNativeRow) error {
			return i.insertRuntimeNativeRow(ctx, writer, row)
		}, func(ctx context.Context) error {
			if err := journal.prepare(ctx, writer); err != nil {
				return err
			}
			prepared = true
			return nil
		})
}

// verifyWithRuntimeRestoreAuditor issues the independent receipt only after
// the historical restorer has stopped and its login is disabled or dropped.
func (i *scyllaRuntimeRestoreNativeInventory) verifyWithRuntimeRestoreAuditor(ctx context.Context, auditor *mySQLScyllaTarget,
	plan MySQLScyllaRuntimeRestorePlan, verifiedPlanSHA string, checkMySQLFences func(context.Context) error,
) (MySQLScyllaRuntimeRestoreReadbackReceipt, error) {
	if auditor == nil || auditor.handoff == nil || auditor.handoff.restorerWritable || checkMySQLFences == nil {
		return MySQLScyllaRuntimeRestoreReadbackReceipt{}, errScyllaRuntimeRestoreRole
	}
	if _, err := i.runtimeRestorePermissions(plan, verifiedPlanSHA); err != nil {
		return MySQLScyllaRuntimeRestoreReadbackReceipt{}, err
	}
	journal, err := newScyllaRuntimeRestoreJournal(plan, auditor.handoff.returnRestorer)
	if err != nil {
		return MySQLScyllaRuntimeRestoreReadbackReceipt{}, err
	}
	check := func(ctx context.Context) error {
		if err := checkMySQLFences(ctx); err != nil {
			return err
		}
		return auditor.checkRuntimeRestoreAuditor(ctx, plan)
	}
	receipt, err := i.readbackRuntimeNativeRestore(ctx, plan, verifiedPlanSHA, check,
		func(ctx context.Context, capture scyllaReverseRowCapture) (map[string]gocql.UUID, error) {
			return journal.scan(ctx, i, auditor, plan, true, capture)
		})
	if err != nil {
		return MySQLScyllaRuntimeRestoreReadbackReceipt{}, err
	}
	receipt.PreparationSHA256 = journal.sha
	return receipt, nil
}
