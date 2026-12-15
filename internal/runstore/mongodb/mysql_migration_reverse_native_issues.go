// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type mongoReverseIssueHistory struct {
	byIssue map[string][]*mongoReverseIssueReceipt
	byRun   map[string]*mongoReverseIssueReceipt
}

type mongoReverseIssueReceipt struct {
	receipt issueDispatchReceipt
	intent  IssueDispatchIntent
	task    domain.Task
	raw     bson.Raw
}

func readMongoReverseIssueHistory(ctx context.Context, db *mongo.Database, original executionstorage.MySQLMongoProjectSnapshot) (*mongoReverseIssueHistory, error) {
	history := &mongoReverseIssueHistory{byIssue: make(map[string][]*mongoReverseIssueReceipt), byRun: make(map[string]*mongoReverseIssueReceipt)}
	issues := make(map[string]bool, len(original.IssueDispatchAnchors))
	for _, issue := range original.IssueDispatchAnchors {
		issues[issue.ID] = issue.Exists
	}
	originalRuns := make(map[string]bool, len(original.Roots))
	for _, root := range original.Roots {
		originalRuns[root.Root.Run.ID] = true
	}
	seenTasks := make(map[string]bool)
	repo := RunsRepo{db: db}
	err := walkMongoReverseDocuments(ctx, db, issueDispatchReceipts, bson.D{}, func(raw bson.Raw) error {
		if err := requireMongoReverseFields(raw, "native Issue receipt", "_id", "project_id", "fingerprint", "actor_id", "workflow_id",
			"lane", "task_id", "run_id", "applied_at", "task", "progress", "imported_from", "issue_sequence"); err != nil {
			return err
		}
		for _, nested := range []struct {
			name   string
			fields []string
		}{
			{"_id", []string{"issue_id", "key"}},
			{"task", []string{"id", "issueid", "agentid", "workflowid", "runid", "status", "dispatchgeneration", "dispatchreservedat", "dispatchmode", "schedulejobid", "triggerorigin", "repository", "createdat", "updatedat"}},
			{"progress", []string{"status", "run_revision", "updated_at"}},
			{"imported_from", []string{"task_id", "generation"}},
		} {
			if _, err := raw.LookupErr(nested.name); err != nil && nested.name == "imported_from" {
				continue
			}
			doc, ok := raw.Lookup(nested.name).DocumentOK()
			if !ok {
				return errors.New("MongoDB reverse export requires complete native Issue receipts")
			}
			if err := requireMongoReverseFields(doc, nested.name, nested.fields...); err != nil {
				return err
			}
		}
		var receipt issueDispatchReceipt
		if err := bson.Unmarshal(raw, &receipt); err != nil {
			return err
		}
		projectedTask, err := bson.Marshal(receipt.Task)
		if err != nil || !bytes.Equal(projectedTask, raw.Lookup("task").Document()) {
			return errors.New("MongoDB reverse export has unsupported fields in the native Issue Task BSON")
		}
		intent := IssueDispatchIntent{IssueID: receipt.ID.IssueID, ProjectID: receipt.ProjectID, Key: receipt.ID.Key,
			Fingerprint: receipt.Fingerprint, Mode: receipt.Task.DispatchMode, ActorID: receipt.ActorID}
		if !validIssueDispatchIntent(intent) || !mongoMigrationSHA(intent.Fingerprint) || intent.ProjectID != original.Plan.ProjectID ||
			!issues[intent.IssueID] || originalRuns[receipt.RunID] || seenTasks[receipt.TaskID] || history.byRun[receipt.RunID] != nil ||
			receipt.IssueSequence <= 0 || receipt.AppliedAt.IsZero() || receipt.Progress == nil || !settledIssueTask(receipt.Progress.Status) ||
			receipt.Progress.RunRevision <= 0 || receipt.Progress.UpdatedAt.Before(receipt.AppliedAt) ||
			(!receipt.Task.UpdatedAt.Equal(receipt.AppliedAt)) || receipt.Task.TriggerOrigin != "manual" || receipt.Task.ScheduleJobID != "" ||
			(receipt.Task.Status != "running" && receipt.Task.Status != "queued") ||
			!(intent.Mode == "primary" && receipt.Lane == "first" || intent.Mode == "rerun" && receipt.Lane == "rerun") {
			return errors.New("MongoDB reverse export encountered unsupported or unsettled native Issue dispatch evidence")
		}
		task, err := repo.issueDispatchReceiptTask(ctx, receipt)
		if err != nil || task.CreatedAt.IsZero() || task.CreatedAt.After(receipt.AppliedAt) ||
			receipt.ImportedFrom == nil && (!task.CreatedAt.Equal(receipt.AppliedAt) || task.DispatchReservedAt != nil) {
			return errors.New("MongoDB reverse export cannot prove a native Issue Task identity or generation")
		}
		stored := &mongoReverseIssueReceipt{receipt: receipt, intent: intent, task: task, raw: bytes.Clone(raw)}
		history.byIssue[intent.IssueID] = append(history.byIssue[intent.IssueID], stored)
		history.byRun[receipt.RunID] = stored
		seenTasks[receipt.TaskID] = true
		return nil
	})
	if err != nil || len(history.byRun) == 0 {
		return nil, err
	}
	return history, nil
}

func (codec *mongoReverseCodec) nativeIssueReceipt(runID string) *mongoReverseIssueReceipt {
	if codec.issueHistory == nil {
		return nil
	}
	return codec.issueHistory.byRun[runID]
}

func (codec *mongoReverseCodec) archiveIssueEvidence(kind, id string, raw bson.Raw) error {
	return codec.add("execution_mongodb_return_issue_evidence", map[string]any{"kind": kind, "record_id": id, "payload": []byte(raw)})
}

func (codec *mongoReverseCodec) nativeIssueRunTime(runID string, at time.Time) any {
	if codec.nativeIssueReceipt(runID) != nil {
		// The original BSON or event payload retains nanoseconds. SQL sorts
		// and queries the corresponding DATETIME(6) projection.
		at = at.Truncate(time.Microsecond)
	}
	return mongoReverseDate(at)
}

func validateMongoReverseNativeIssueRun(run domain.Run, entry *mongoReverseIssueReceipt) error {
	if entry == nil {
		return nil
	}
	target := run.ExecutionContext
	progress := entry.receipt.Progress
	if target.TaskID != entry.task.ID || target.IssueID != entry.intent.IssueID || target.ProjectID != entry.intent.ProjectID ||
		run.WorkflowID != entry.task.WorkflowID || !target.ExecutionPinned || target.ExecutionMode != domain.ExecutionModeRunner ||
		target.ScheduleJobID != "" || target.SharedScheduleID != "" || target.ExecutionRunnerID != strings.TrimSpace(target.ExecutionRunnerID) ||
		progress.Status != issuestore.TaskStatusFromRun(run.Status) || progress.RunRevision > run.Revision ||
		progress.UpdatedAt.After(run.UpdatedAt) || progress.RunRevision == run.Revision && !progress.UpdatedAt.Equal(run.UpdatedAt) ||
		!reflect.DeepEqual(entry.task.Repository, run.Repository) {
		return errors.New("MongoDB reverse export has a native Issue receipt inconsistent with its settled Run")
	}
	return nil
}
