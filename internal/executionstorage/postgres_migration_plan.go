// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// MySQLPostgresMigrationPlan is a read-only preflight receipt for the supported
// run history of one project. The source digest describes the checked source
// projection and can change independently of the row counts.
type MySQLPostgresMigrationPlan struct {
	Kind               string                           `json:"kind"`
	Version            int                              `json:"version"`
	ProjectID          string                           `json:"projectId"`
	Scope              string                           `json:"scope"`
	ReadOnly           bool                             `json:"readOnly"`
	SourceWriterFreeze string                           `json:"sourceWriterFreeze"`
	TargetActivation   string                           `json:"targetActivation"`
	SourceDigestFormat string                           `json:"sourceDigestFormat"`
	SourceSHA256       string                           `json:"sourceSha256"`
	Counts             MySQLPostgresMigrationPlanCounts `json:"counts"`
}

type MySQLPostgresMigrationPlanCounts struct {
	ProjectMembers        int `json:"projectMembers"`
	WorkflowIDs           int `json:"workflowIds"`
	WorkflowRevisions     int `json:"workflowRevisions"`
	PresentDispatches     int `json:"presentDispatches"`
	SealedDispatches      int `json:"sealedDispatches"`
	DeletedDispatches     int `json:"deletedDispatches"`
	IssueDispatchAttempts int `json:"issueDispatchAttempts,omitempty"`
	IssueDispatchTasks    int `json:"issueDispatchTasks,omitempty"`
	UnkeyedRoots          int `json:"unkeyedRoots"`
	ChildRuns             int `json:"childRuns"`
	Nodes                 int `json:"nodes"`
	Events                int `json:"events"`
	Logs                  int `json:"logs"`
	Telemetry             int `json:"telemetry"`
	Artifacts             int `json:"artifacts"`
}

const mysqlPostgresMigrationDigestFormat = "sha256/mysql-project-plan-v1"
const mysqlPostgresIssueDispatchMigrationDigestFormat = "sha256/mysql-project-plan-v2"

func (counts MySQLPostgresMigrationPlanCounts) hasIssueDispatch() bool {
	return counts.IssueDispatchAttempts != 0 || counts.IssueDispatchTasks != 0
}

// PlanMySQLFrozenProjectInPostgres checks the same source rows and target
// prerequisites as staging under separate read-only snapshots. It never proves
// an operator writer fence, applies a schema change, or enables target writes.
func PlanMySQLFrozenProjectInPostgres(ctx context.Context, source, destination *sql.DB, projectID string,
	checkTargetCatalog func(context.Context, *sql.Tx) error,
) (MySQLPostgresMigrationPlan, error) {
	if checkTargetCatalog == nil {
		return MySQLPostgresMigrationPlan{}, errors.New("migration plan requires a PostgreSQL release catalog check")
	}
	target, err := beginPostgresProjectMigration(ctx, source, destination, true)
	if err != nil {
		return MySQLPostgresMigrationPlan{}, err
	}
	defer target.Rollback()
	if err := checkTargetCatalog(ctx, target); err != nil {
		return MySQLPostgresMigrationPlan{}, fmt.Errorf("verify PostgreSQL plan catalog: %w", err)
	}
	plan, err := collectMySQLPostgresProjectPlan(ctx, source, target, projectID, nil, nil)
	if err != nil {
		return MySQLPostgresMigrationPlan{}, err
	}
	if err := target.Commit(); err != nil {
		return MySQLPostgresMigrationPlan{}, postgresMigrationStageError("close read-only PostgreSQL migration plan", err)
	}
	return plan, nil
}

func collectMySQLPostgresProjectPlan(ctx context.Context, source mysqlMigrationSnapshotConnection, target *sql.Tx, projectID string,
	stageRun func(*MySQLSettledMigrationRoot) error, stageDispatch func(mysqlMigrationDispatchReceipt) error,
) (MySQLPostgresMigrationPlan, error) {
	return fingerprintMySQLMigrationProject(ctx, source, projectID, func(project *mysqlFrozenMigrationProject,
		run func(*MySQLSettledMigrationRoot) error, dispatch func(mysqlMigrationDispatchReceipt) error,
	) error {
		return walkPostgresProjectMigration(ctx, target, project, run, dispatch, stageRun != nil)
	}, stageRun, stageDispatch)
}

func fingerprintMySQLMigrationProject(ctx context.Context, source mysqlMigrationSnapshotConnection, projectID string,
	walk func(*mysqlFrozenMigrationProject, func(*MySQLSettledMigrationRoot) error, func(mysqlMigrationDispatchReceipt) error) error,
	stageRun func(*MySQLSettledMigrationRoot) error, stageDispatch func(mysqlMigrationDispatchReceipt) error,
) (MySQLPostgresMigrationPlan, error) {
	plan := MySQLPostgresMigrationPlan{
		Kind: "mysql-postgres-migration-plan", Version: 1, ProjectID: projectID,
		Scope: "settled-project-run-history", ReadOnly: true,
		SourceWriterFreeze: "required-before-staging", TargetActivation: "outside-preflight",
		SourceDigestFormat: mysqlPostgresMigrationDigestFormat,
	}
	digest := sha256.New()
	records := json.NewEncoder(digest)
	err := withMySQLFrozenMigrationProject(ctx, source, projectID, func(project *mysqlFrozenMigrationProject) error {
		plan.Counts.IssueDispatchAttempts = len(project.issueDispatch.Attempts)
		plan.Counts.IssueDispatchTasks = len(project.issueDispatch.Tasks)
		if plan.Counts.hasIssueDispatch() {
			plan.SourceDigestFormat = mysqlPostgresIssueDispatchMigrationDigestFormat
		}
		if err := records.Encode([]any{plan.SourceDigestFormat, project.project}); err != nil {
			return err
		}
		if err := writeIssueDispatchMigrationDigest(records, project.issueDispatch); err != nil {
			return err
		}
		plan.Counts.ProjectMembers = len(project.project.Members)
		plan.Counts.WorkflowIDs = len(project.order)
		for _, id := range project.order {
			workflow := project.workflows[id]
			if err := records.Encode([]any{"workflow", workflow}); err != nil {
				return err
			}
			plan.Counts.WorkflowRevisions += len(workflow.Revisions)
		}
		return walk(project, func(root *MySQLSettledMigrationRoot) error {
			switch {
			case root.Dispatch.Run != nil:
				plan.Counts.PresentDispatches++
			case root.family != nil && root.family.parent != "":
				plan.Counts.ChildRuns++
			default:
				plan.Counts.UnkeyedRoots++
			}
			plan.Counts.Nodes += len(root.Nodes)
			plan.Counts.Events += len(root.Events)
			plan.Counts.Logs += root.LogCount
			plan.Counts.Telemetry += len(root.Telemetry)
			plan.Counts.Artifacts += len(root.Artifacts)
			if err := hashMySQLMigrationRun(ctx, records, root); err != nil {
				return err
			}
			if stageRun != nil {
				return stageRun(root)
			}
			return nil
		}, func(receipt mysqlMigrationDispatchReceipt) error {
			switch receipt.entry.Disposition {
			case "sealed":
				plan.Counts.SealedDispatches++
			case "deleted":
				plan.Counts.DeletedDispatches++
			}
			if err := records.Encode([]any{"dispatch", receipt.entry, receipt.createdAt.UTC()}); err != nil {
				return err
			}
			if stageDispatch != nil {
				return stageDispatch(receipt)
			}
			return nil
		})
	})
	if err != nil {
		return MySQLPostgresMigrationPlan{}, err
	}
	plan.SourceSHA256 = hex.EncodeToString(digest.Sum(nil))
	return plan, nil
}

// Encode one ordered record at a time into the digest. No raw database value
// is included in the returned receipt. Artifact bodies already have verified
// byte lengths and content hashes from the same source snapshot.
func hashMySQLMigrationRun(ctx context.Context, records *json.Encoder, root *MySQLSettledMigrationRoot) error {
	r := root.Run
	if err := records.Encode([]any{"run", r.ID, r.Kind, r.WorkflowID, r.Status, r.QuotaBucket, r.QuotaProjectID, r.QuotaParentRunID,
		r.QuotaExempt, r.AdmissionState, mysqlMigrationPlanTime(r.QueueEnteredAt), r.Revision, r.Input, r.HumanContext, r.CancelRequested,
		r.PauseRequested, r.SandboxID, r.Repositories, r.Repository, root.sourceGraphDigest, r.ExecutionContext, r.Usage,
		r.ToolCalls, r.TelemetrySequence, r.LogSequence, r.Generation, mysqlMigrationPlanTime(r.WorkspaceCleanedAt),
		mysqlMigrationPlanTime(r.CreatedAt), mysqlMigrationPlanTime(r.UpdatedAt)}); err != nil {
		return err
	}
	for _, node := range root.Nodes {
		if err := records.Encode([]any{"node", node.RunID, node.NodeID, node.Status, node.Attempt, node.Payload}); err != nil {
			return err
		}
	}
	for _, event := range root.Events {
		if err := records.Encode([]any{"event", event.RunID, event.Sequence, event.ID, event.NodeID, event.Type, event.Message,
			event.Payload, mysqlMigrationPlanTime(event.Timestamp)}); err != nil {
			return err
		}
	}
	if err := root.WalkLogs(ctx, func(log MySQLMigrationRootLog) error {
		return records.Encode([]any{"log", log.RunID, log.Sequence, log.Payload})
	}); err != nil {
		return err
	}
	for _, observation := range root.Telemetry {
		if err := records.Encode([]any{"telemetry", observation.RunID, observation.Sequence, observation.Payload}); err != nil {
			return err
		}
	}
	for _, artifact := range root.Artifacts {
		if err := records.Encode([]any{"artifact", r.ID, artifact.Verified, artifact.NodeID, artifact.Attempt, artifact.BlobID,
			artifact.Name, artifact.Path, artifact.MediaType, artifact.RepositoryDir, artifact.StoredSize, artifact.StoredSHA256,
			artifact.InlineSQLNull, mysqlMigrationPlanTime(artifact.CreatedAt)}); err != nil {
			return err
		}
	}
	return nil
}

func mysqlMigrationPlanTime(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}
	t := value.Time.UTC()
	return &t
}
