// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
)

// PostgresProjectMigrationStageReceipt covers the supported history of a frozen
// project staged in PostgreSQL. Unkeyed roots and children have no dispatch receipt.
type PostgresProjectMigrationStageReceipt struct {
	ProjectID             string
	Roots                 []PostgresMigrationStageReceipt
	UnkeyedRunIDs         []string
	ChildRunIDs           []string
	Sealed                int
	Deleted               int
	IssueDispatchAttempts int
	IssueDispatchTasks    int
}

// StageMySQLFrozenProjectInPostgres stages the supported project history in a
// single target transaction. The caller must freeze writers and preseed exact
// identities, project access, issue scopes, and workflow history. An
// unsupported execution dependency blocks the whole stage.
func StageMySQLFrozenProjectInPostgres(ctx context.Context, source, destination *sql.DB, projectID string) (PostgresProjectMigrationStageReceipt, error) {
	target, err := beginPostgresMigrationStage(ctx, source, destination)
	if err != nil {
		return PostgresProjectMigrationStageReceipt{}, err
	}
	defer target.Rollback()
	receipt := PostgresProjectMigrationStageReceipt{ProjectID: projectID, Roots: make([]PostgresMigrationStageReceipt, 0), UnkeyedRunIDs: make([]string, 0)}
	err = withMySQLFrozenMigrationProject(ctx, source, projectID, func(project *mysqlFrozenMigrationProject) error {
		receipt.IssueDispatchAttempts = len(project.issueDispatch.Attempts)
		receipt.IssueDispatchTasks = len(project.issueDispatch.Tasks)
		return walkPostgresProjectMigration(ctx, target, project, func(root *MySQLSettledMigrationRoot) error {
			if err := insertPostgresMigrationRoot(ctx, target, root); err != nil {
				return err
			}
			switch {
			case root.Dispatch.Run != nil:
				receipt.Roots = append(receipt.Roots, postgresMigrationRootReceipt(root))
			case root.family != nil && root.family.parent != "":
				receipt.ChildRunIDs = append(receipt.ChildRunIDs, root.Run.ID)
			default:
				receipt.UnkeyedRunIDs = append(receipt.UnkeyedRunIDs, root.Run.ID)
			}
			return nil
		}, func(original mysqlMigrationDispatchReceipt) error {
			if err := insertPostgresMigrationDispatchReceipt(ctx, target, projectID, original); err != nil {
				return err
			}
			switch original.entry.Disposition {
			case "sealed":
				receipt.Sealed++
			case "deleted":
				receipt.Deleted++
			}
			return nil
		}, true)
	})
	if err != nil {
		return PostgresProjectMigrationStageReceipt{}, err
	}
	if err := target.Commit(); err != nil {
		return PostgresProjectMigrationStageReceipt{}, postgresMigrationStageError("commit PostgreSQL frozen project stage", err)
	}
	return receipt, nil
}

func walkPostgresProjectMigration(ctx context.Context, target *sql.Tx, project *mysqlFrozenMigrationProject,
	visitRun func(*MySQLSettledMigrationRoot) error, visitDispatch func(mysqlMigrationDispatchReceipt) error,
	stageIssueDispatch bool,
) error {
	projectID := project.project.ID
	if err := checkPostgresFrozenProjectHistory(ctx, target, projectID); err != nil {
		return err
	}
	if err := checkPostgresFrozenFamilyInbound(ctx, target, project.family.ids); err != nil {
		return err
	}
	if err := verifyPostgresFrozenProjectAnchors(ctx, target, project); err != nil {
		return err
	}
	if err := checkPostgresIssueDispatchMigrationCollisions(ctx, target, project); err != nil {
		return err
	}
	if err := walkMySQLFrozenProject(ctx, project, func(root *MySQLSettledMigrationRoot) error {
		if err := verifyPostgresMigrationRootScope(ctx, target, root, make(map[int64]bool)); err != nil {
			return err
		}
		if err := checkPostgresMigrationCollisions(ctx, target, root); err != nil {
			return err
		}
		return visitRun(root)
	}, func(original mysqlMigrationDispatchReceipt) error {
		if original.entry.Disposition == "deleted" {
			key := sql.NullString{String: original.entry.Key, Valid: true}
			if err := checkPostgresMigrationRunCollisions(ctx, target, projectID, key, original.entry.RunID); err != nil {
				return err
			}
		}
		return visitDispatch(original)
	}); err != nil {
		return err
	}
	if stageIssueDispatch {
		if err := stagePostgresIssueDispatchMigrationLedger(ctx, target, project); err != nil {
			return err
		}
	}
	return verifyPostgresIssueDispatchMigrationAnchors(ctx, target, project)
}

func walkMySQLFrozenProject(ctx context.Context, project *mysqlFrozenMigrationProject,
	visitRun func(*MySQLSettledMigrationRoot) error, visitDispatch func(mysqlMigrationDispatchReceipt) error,
) error {
	for _, original := range project.dispatches {
		switch original.entry.Disposition {
		case "present":
			root, err := project.readRoot(ctx, original)
			if err != nil {
				return err
			}
			if err := visitMySQLFrozenRun(root, visitRun); err != nil {
				return err
			}
			if err := walkMySQLFrozenFamilyChildren(ctx, project, original.entry.RunID, visitRun); err != nil {
				return err
			}
		case "sealed", "deleted":
		default:
			return errors.New("unknown original MySQL project dispatch disposition")
		}
		if err := visitDispatch(original); err != nil {
			return err
		}
	}
	for _, original := range project.unkeyed {
		if project.family.members[original.id].parent != "" {
			continue
		}
		if err := walkMySQLFrozenUnkeyedFamily(ctx, project, original, visitRun); err != nil {
			return err
		}
	}
	return nil
}

func walkMySQLFrozenUnkeyedFamily(ctx context.Context, project *mysqlFrozenMigrationProject,
	original mysqlUnkeyedMigrationRoot, visitRun func(*MySQLSettledMigrationRoot) error,
) error {
	root, err := project.readUnkeyedRoot(ctx, original)
	if err != nil {
		return err
	}
	if err := visitMySQLFrozenRun(root, visitRun); err != nil {
		return err
	}
	return walkMySQLFrozenFamilyChildren(ctx, project, original.id, visitRun)
}

func walkMySQLFrozenFamilyChildren(ctx context.Context, project *mysqlFrozenMigrationProject, parent string,
	visitRun func(*MySQLSettledMigrationRoot) error,
) error {
	for _, child := range project.family.children[parent] {
		if err := walkMySQLFrozenUnkeyedFamily(ctx, project, child, visitRun); err != nil {
			return err
		}
	}
	return nil
}

func visitMySQLFrozenRun(root *MySQLSettledMigrationRoot, visitRun func(*MySQLSettledMigrationRoot) error) error {
	defer func() { root.tx = nil }()
	return visitRun(root)
}

func checkPostgresFrozenFamilyInbound(ctx context.Context, target *sql.Tx, ids []string) error {
	for batch := range slices.Chunk(ids, migrationFamilyReferenceBatch) {
		encoded, err := json.Marshal(batch)
		if err != nil {
			return err
		}
		var inbound bool
		err = target.QueryRowContext(ctx, `WITH selected(id) AS (SELECT jsonb_array_elements_text($1::jsonb))
			SELECT EXISTS (SELECT 1 FROM mantis_execution.runs
				WHERE quota_parent_run_id IN (SELECT id FROM selected) OR execution_context->>'parentRunId' IN (SELECT id FROM selected)
				OR execution_context->>'workspaceRunId' IN (SELECT id FROM selected))
			OR EXISTS (SELECT 1 FROM mantis_execution.run_nodes WHERE payload->>'childRunId' IN (SELECT id FROM selected))`, string(encoded)).Scan(&inbound)
		if err != nil {
			return postgresMigrationStageError("check PostgreSQL inbound run family references", err)
		}
		if inbound {
			return errors.New("PostgreSQL stage contains an existing inbound run family reference")
		}
	}
	return nil
}

func checkPostgresFrozenProjectHistory(ctx context.Context, target *sql.Tx, projectID string) error {
	var exists bool
	err := target.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mantis_execution.run_dispatch_keys WHERE project_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.runs AS r
			LEFT JOIN mantis_execution.issues AS i ON i.id = NULLIF(r.execution_context->>'issueId', '')
			WHERE r.quota_project_id = $1 OR r.execution_context->>'projectId' = $1 OR i.project_id = $1 OR i.payload->>'projectId' = $1)`, projectID).Scan(&exists)
	if err != nil {
		return postgresMigrationStageError("check PostgreSQL stage project history", err)
	}
	if exists {
		return errors.New("PostgreSQL stage already contains history for the frozen source project")
	}
	return nil
}

func verifyPostgresFrozenProjectAnchors(ctx context.Context, target *sql.Tx, stage *mysqlFrozenMigrationProject) error {
	if err := verifyPostgresMigrationProject(ctx, target, stage.tx, stage.project); err != nil {
		return err
	}
	if err := verifyPostgresMigrationAccounts(ctx, target, stage.tx, postgresMigrationProjectAccounts(stage.project)); err != nil {
		return err
	}
	var ownedHeads, ownedRevisions int
	for _, id := range stage.order {
		workflow := stage.workflows[id]
		if err := verifyPostgresMigrationWorkflow(ctx, target, stage.tx, workflow); err != nil {
			return err
		}
		if workflow.Origin == mysqlMigrationProjectWorkflow && workflow.Head != nil {
			ownedHeads++
		}
		for _, revision := range workflow.Revisions {
			if revision.Origin == mysqlMigrationProjectWorkflow {
				ownedRevisions++
			}
		}
	}
	return checkPostgresMigrationMatch(ctx, target, "project workflow and revision roster", `SELECT
		(SELECT COUNT(*) FROM mantis_execution.workflows WHERE payload->>'projectId' = $1) = $2
		AND (SELECT COUNT(*) FROM mantis_execution.definition_revisions
			WHERE kind = 'workflow' AND payload#>>'{payload,projectId}' = $1) = $3`, stage.project.ID, ownedHeads, ownedRevisions)
}
