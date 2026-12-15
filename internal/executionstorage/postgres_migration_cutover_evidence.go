// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
)

const postgresMigrationAnchorFormat = "sha256/postgresql-stage-anchors-v1"

// The target is an offline, dedicated database. Bind the complete preseeded
// authorization and definition anchors, including global/legacy workflow heads
// and account rows referred to by old approvals. Read payloads as row hashes.
func digestPostgresMigrationAnchors(ctx context.Context, target *sql.Tx) (string, error) {
	if err := normalizePostgresMigrationEvidence(ctx, target); err != nil {
		return "", err
	}
	digest := sha256.New()
	records := json.NewEncoder(digest)
	if err := records.Encode(postgresMigrationAnchorFormat); err != nil {
		return "", err
	}
	for _, table := range []struct{ name, order string }{
		{"projects", `id COLLATE "C"`},
		{"project_members", `project_id COLLATE "C", user_id`},
		{"users", "id"},
		{"issues", `id COLLATE "C"`},
		{"workflows", `id COLLATE "C"`},
		{"generic_templates", `id COLLATE "C"`},
		{"definition_revisions", `id COLLATE "C"`},
	} {
		if err := records.Encode(table.name); err != nil {
			return "", err
		}
		query := `SELECT encode(sha256(convert_to(to_jsonb(t)::text, 'UTF8')), 'hex') FROM mantis_execution.` +
			table.name + " AS t ORDER BY " + table.order
		if _, err := digestPostgresStageRows(ctx, target, query, records); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func verifyPostgresCutoverSnapshots(ctx context.Context, target *sql.Tx, source *sql.Conn, staged postgresMigrationBatchRecord) error {
	if err := checkDurableMySQLCutoverFence(ctx, source); err != nil {
		return err
	}
	identity, err := identifyMySQLMigrationSource(ctx, source)
	if err != nil {
		return err
	}
	if identity != staged.sourceIdentity.String {
		return errors.New("original MySQL cutover source identity differs from the staged batch")
	}
	// SQL execution is database-wide. A stage may contain multiple projects
	// for examination, but this handoff authorizes only a dedicated target.
	var matches bool
	err = target.QueryRowContext(ctx, `SELECT
		(SELECT count(*) = 1 AND bool_and(batch_id = $1) FROM mantis_execution.execution_migration_batches)
		AND (SELECT count(*) = 1 AND bool_and(id = $2) FROM mantis_execution.projects)
		AND (SELECT count(*) = $3 FROM mantis_execution.runs)
		AND (SELECT count(*) = $4 AND COALESCE(bool_and(project_id = $2), true) FROM mantis_execution.run_dispatch_keys)
		AND (SELECT count(*) = $5 AND COALESCE(bool_and(project_id = $2), true) FROM mantis_execution.issue_dispatch_attempts)`,
		staged.BatchID, staged.ProjectID, len(staged.runIDs), staged.Counts.PresentDispatches+staged.Counts.SealedDispatches+staged.Counts.DeletedDispatches,
		staged.Counts.IssueDispatchAttempts).
		Scan(&matches)
	if err != nil {
		return postgresMigrationStageError("verify exclusive PostgreSQL cutover target", err)
	}
	if !matches {
		return errors.New("PostgreSQL cutover requires a dedicated target with one exact staged batch and project")
	}
	if err := verifyPostgresMigrationCopy(ctx, target, staged); err != nil {
		return err
	}
	anchorSHA256, err := digestPostgresMigrationAnchors(ctx, target)
	if err != nil {
		return err
	}
	if anchorSHA256 != staged.anchorSHA256.String {
		return errors.New("original PostgreSQL target anchors differ from their staged evidence")
	}
	plan, err := fingerprintMySQLMigrationProject(ctx, source, staged.ProjectID, func(project *mysqlFrozenMigrationProject,
		run func(*MySQLSettledMigrationRoot) error, dispatch func(mysqlMigrationDispatchReceipt) error,
	) error {
		if err := verifyPostgresFrozenProjectAnchors(ctx, target, project); err != nil {
			return err
		}
		if err := verifyPostgresIssueDispatchMigrationAnchors(ctx, target, project); err != nil {
			return err
		}
		return walkMySQLFrozenProject(ctx, project, func(root *MySQLSettledMigrationRoot) error {
			if err := verifyPostgresMigrationRootScope(ctx, target, root, make(map[int64]bool)); err != nil {
				return err
			}
			return run(root)
		}, dispatch)
	}, nil, nil)
	if err != nil {
		return err
	}
	if plan.SourceSHA256 != staged.SourceSHA256 || plan.Counts != staged.Counts {
		return errors.New("original MySQL cutover source no longer matches the staged snapshot")
	}
	return nil
}

func checkPostgresCutoverRuntimeRole(ctx context.Context, target *sql.Tx, name string) (int64, error) {
	var oid int64
	err := target.QueryRowContext(ctx, `SELECT r.oid::bigint FROM pg_catalog.pg_roles r
		WHERE r.rolname = $1 AND r.rolname <> current_user AND r.rolcanlogin
		AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
		AND has_schema_privilege(r.oid, 'mantis_execution', 'USAGE')
		AND NOT has_schema_privilege(r.oid, 'mantis_execution', 'CREATE')
		AND has_function_privilege(r.oid, 'mantis_execution.execution_migration_runtime_allowed()', 'EXECUTE')
		AND NOT has_any_column_privilege(r.oid, 'mantis_execution.execution_migration_batches', 'SELECT,INSERT,UPDATE,REFERENCES')
		AND NOT has_table_privilege(r.oid, 'mantis_execution.execution_migration_batches', 'DELETE,TRUNCATE,TRIGGER')
		AND NOT has_any_column_privilege(r.oid, 'mantis_execution.execution_migration_cutover', 'SELECT,INSERT,UPDATE,REFERENCES')
		AND NOT has_table_privilege(r.oid, 'mantis_execution.execution_migration_cutover', 'DELETE,TRUNCATE,TRIGGER')`, name).Scan(&oid)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, errors.New("PostgreSQL cutover runtime requires the exact separate login with the restricted runtime gate")
	}
	if err != nil {
		return 0, postgresMigrationStageError("verify PostgreSQL cutover runtime role identity", err)
	}
	return oid, nil
}
