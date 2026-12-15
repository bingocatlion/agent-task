// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func (codec *mongoReverseCodec) collectNativeIssueRunnerRevocations(ctx context.Context) error {
	runners := make(map[string]bool)
	for runID := range codec.issueHistory.byRun {
		run := codec.history[runID]
		if run == nil || run.key == "" {
			return errors.New("MongoDB reverse export has a native Issue receipt without its exact Run and command")
		}
		runners[run.run.ExecutionContext.ExecutionRunnerID] = true
	}
	if err := walkMongoReverseDocuments(ctx, codec.db, runnerRegistryEntries, bson.D{}, func(raw bson.Raw) error {
		if err := requireMongoReverseFields(raw, "Runner revocation", "_id", "revoked_at_ns", "cleanup_pending"); err != nil {
			return err
		}
		var row runnerRevocation
		pending, ok := raw.Lookup("cleanup_pending").BooleanOK()
		if err := bson.Unmarshal(raw, &row); err != nil || !runners[row.ID] || row.RevokedAtNS <= 0 || !ok || pending {
			return errors.New("MongoDB reverse export requires completed local Runner revocations for its native Issue Runs")
		}
		delete(runners, row.ID)
		return codec.archiveIssueEvidence("runner_revocation", row.ID, raw)
	}); err != nil {
		return err
	}
	if len(runners) != 0 {
		return errors.New("MongoDB reverse export is missing a native Issue Runner revocation")
	}
	return nil
}

func (codec *mongoReverseCodec) projectIssueDispatchHistory(ctx context.Context, rows []executionstorage.MySQLReverseStageRow,
	archive map[string][]byte,
) ([]executionstorage.MySQLReverseStageRow, error) {
	if err := codec.archiveOriginalIssueLedger(ctx); err != nil {
		return nil, err
	}
	issueRows, taskRows := make(map[string]int), make(map[string]int)
	for i, row := range rows {
		if row.Table == "issues" || row.Table == "tasks" {
			id, ok := row.Values[slices.Index(row.Columns, "id")].(string)
			if !ok || id == "" {
				return nil, errors.New("MongoDB reverse export requires exact frozen Issue and Task identities")
			}
			if row.Table == "issues" {
				issueRows[id] = i
			} else {
				taskRows[id] = i
			}
		}
	}
	for _, anchor := range codec.original.IssueDispatchAnchors {
		entries := codec.issueHistory.byIssue[anchor.ID]
		if len(entries) == 0 {
			continue
		}
		old := bson.Raw(archive[anchor.ID])
		var current bson.Raw
		index, found := issueRows[anchor.ID]
		if !found || len(old) == 0 || codec.db.Collection(issueEntries).FindOne(ctx, idFilter(anchor.ID)).Decode(&current) != nil {
			return nil, errors.New("MongoDB reverse export is missing an original or current native Issue")
		}
		if err := codec.verifyNativeIssueChange(anchor, old, current, entries); err != nil {
			return nil, err
		}
		var err error
		rows[index], err = codec.nativeIssueRow(rows[index], current)
		if err != nil {
			return nil, err
		}
		if err := codec.archiveIssueEvidence("issue_original", anchor.ID, old); err != nil {
			return nil, err
		}
		if err := codec.archiveIssueEvidence("issue_current", anchor.ID, current); err != nil {
			return nil, err
		}
		for _, entry := range entries {
			var baseline *executionstorage.MySQLReverseStageRow
			index, found := taskRows[entry.task.ID]
			if found {
				baseline = &rows[index]
			}
			row, err := codec.nativeIssueTaskRow(baseline, entry)
			if err != nil {
				return nil, err
			}
			if found {
				rows[index] = row
			} else {
				rows = append(rows, row)
			}
		}
	}
	return rows, nil
}

func (codec *mongoReverseCodec) archiveOriginalIssueLedger(ctx context.Context) error {
	for _, original := range []struct {
		collection string
		kind       string
	}{
		{issueDispatchAttempts, "imported_attempt"},
		{issueDispatchTasks, "imported_task"},
	} {
		if err := walkMongoReverseDocuments(ctx, codec.db, original.collection, bson.D{}, func(raw bson.Raw) error {
			id, err := raw.LookupErr("_id")
			if err != nil {
				return errors.New("MongoDB reverse export has historical ledger evidence without an exact identity")
			}
			identity := digestBytes(append([]byte{byte(id.Type)}, id.Value...))
			return codec.archiveIssueEvidence(original.kind, identity, raw)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (codec *mongoReverseCodec) verifyNativeIssueChange(anchor executionstorage.MySQLIssueDispatchAnchor, original, raw bson.Raw,
	entries []*mongoReverseIssueReceipt,
) error {
	if err := requireMongoReverseFields(raw, "current Issue", "_id", "project_id", "number", "assignee_user_id", "payload",
		"dispatch_sequence", "write_guard"); err != nil {
		return err
	}
	if guard, err := raw.LookupErr("write_guard"); err == nil {
		value, ok := guard.AsInt64OK()
		if !ok || value <= 0 || guard.Type != bson.TypeInt32 && guard.Type != bson.TypeInt64 {
			return errors.New("MongoDB reverse export has an invalid current Issue write guard")
		}
	}
	before, old, err := reverseNativeIssueDocument(original)
	if err != nil {
		return err
	}
	current, want, err := reverseNativeIssueDocument(raw)
	if err != nil {
		return err
	}
	if current.ID != anchor.ID || before.ID != anchor.ID || current.ProjectID != before.ProjectID ||
		current.Number != before.Number || len(old.Operations)+len(entries) > 200 || want.UpdatedAt.Before(old.UpdatedAt) {
		return errors.New("MongoDB reverse export cannot preserve the exact Issue identity and operations")
	}
	slices.SortFunc(entries, func(a, b *mongoReverseIssueReceipt) int {
		return cmp.Compare(a.receipt.IssueSequence, b.receipt.IssueSequence)
	})
	used, err := codec.originalIssueWorkflowLanes(anchor.ID)
	if err != nil {
		return err
	}
	sequence := anchor.IssueSequence
	owner := int64(0)
	if codec.original.Project.OwnerUserID != nil {
		owner = *codec.original.Project.OwnerUserID
	}
	for i, entry := range entries {
		if sequence == math.MaxInt64 || entry.receipt.IssueSequence != sequence+1 || want.UpdatedAt.Before(entry.receipt.AppliedAt) {
			return errors.New("MongoDB reverse export cannot prove the native Issue dispatch order")
		}
		sequence = entry.receipt.IssueSequence
		old, err = codec.replayNativeIssueDispatch(old, entry, owner, used, want.UpdatedAt)
		if err != nil {
			return err
		}
		progress := entry.receipt.Progress
		if i+1 < len(entries) && progress.UpdatedAt.Equal(entries[i+1].receipt.AppliedAt) {
			return errors.New("MongoDB reverse export cannot order simultaneous Issue Task settlement and dispatch")
		}
		if i+1 == len(entries) || progress.UpdatedAt.Before(entries[i+1].receipt.AppliedAt) {
			settled := old
			settled.Status = issuestore.IssueStatusFromLatestTask(old, progress.Status)
			old, err = issuestore.PrepareIssueForSave(settled, old, true, false, want.UpdatedAt)
			if err != nil {
				return err
			}
		}
	}
	encoded, err := json.Marshal(old)
	if err != nil || current.DispatchSequence != sequence || !bytes.Equal(encoded, current.Payload) {
		return errors.New("MongoDB reverse export has an Issue change unexplained by its settled native dispatch history")
	}
	return nil
}

func reverseNativeIssueDocument(raw bson.Raw) (issueDoc, domain.Issue, error) {
	var doc issueDoc
	var zero domain.Issue
	if err := bson.Unmarshal(raw, &doc); err != nil || doc.Deleting || len(doc.Images) != 0 {
		return doc, zero, errors.New("MongoDB reverse export has an unsupported native or archived Issue document")
	}
	decoder := json.NewDecoder(bytes.NewReader(doc.Payload))
	decoder.DisallowUnknownFields()
	var issue domain.Issue
	if err := decoder.Decode(&issue); err != nil || !json.Valid(doc.Payload) || issue.ID != doc.ID || issue.ProjectID != doc.ProjectID ||
		issue.Number != doc.Number || issue.AssigneeUserID != doc.AssigneeUserID || !issue.CreatedAt.IsZero() && issue.UpdatedAt.Before(issue.CreatedAt) {
		return doc, zero, errors.New("MongoDB reverse export found an inconsistent native or archived Issue projection")
	}
	return doc, issue, nil
}

func (codec *mongoReverseCodec) originalIssueWorkflowLanes(issueID string) (map[string]bool, error) {
	used := make(map[string]bool)
	for _, attempt := range codec.original.IssueDispatch.Attempts {
		if attempt.IssueID == issueID && (attempt.State == "started" || attempt.State == "failed") {
			used[attempt.WorkflowID] = true
		}
	}
	for _, root := range codec.original.Roots {
		run, err := decodeMySQLMongoRun(root.Root.Run)
		if err != nil {
			return nil, err
		}
		if run.ExecutionContext.IssueID == issueID {
			used[run.WorkflowID] = true
		}
	}
	for _, root := range codec.history {
		if root.run.ExecutionContext.IssueID == issueID && codec.nativeIssueReceipt(root.run.ID) == nil {
			return nil, errors.New("MongoDB reverse export cannot order an ordinary Run alongside native dispatches on the same Issue")
		}
	}
	return used, nil
}

func (codec *mongoReverseCodec) replayNativeIssueDispatch(issue domain.Issue, entry *mongoReverseIssueReceipt, owner int64,
	used map[string]bool, updated time.Time,
) (domain.Issue, error) {
	project := domain.Project{OwnerID: owner}
	for _, member := range codec.original.Project.Members {
		project.Members = append(project.Members, domain.ProjectMember{UserID: member.UserID, Role: member.Role})
	}
	run := codec.history[entry.receipt.RunID].run
	workflow := entry.task.WorkflowID
	if project.OwnerID <= 0 || !project.HasWritableMember(entry.intent.ActorID) || !codec.accounts[entry.intent.ActorID] ||
		run.ExecutionContext.ResponsibleUserID != issuestore.DispatchPrincipal(issue, workflow, owner) ||
		run.ExecutionContext.IssueNumber != issue.Number || entry.task.AgentID != issue.AssigneeID ||
		used[workflow] != (entry.intent.Mode == "rerun") || issue.ExecutionBlockedReason() != "" {
		return domain.Issue{}, errors.New("MongoDB reverse export has a native Issue dispatch outside its frozen authority or workflow lane")
	}
	next := issue
	next.LatestTaskID, next.Status = entry.task.ID, "in_progress"
	if next.WithoutSOP() {
		next.SOPMode, next.AutomationState = domain.IssueSOPUse, "eligible"
	}
	if next.WorkflowID == "" || next.WorkflowID != workflow && len(next.SOPBindings) <= 1 && !used[next.WorkflowID] {
		next.WorkflowID = workflow
		if len(next.SOPBindings) == 1 {
			next.SOPBindings = slices.Clone(next.SOPBindings)
			next.SOPBindings[0].WorkflowID = workflow
		}
	}
	detail := "触发 LOOP"
	if entry.intent.Mode == "rerun" {
		detail = "重新运行 LOOP"
	}
	next.Operations = slices.Clone(next.Operations)
	next.AppendOperation(domain.IssueOperation{At: entry.receipt.AppliedAt, ActorUserID: entry.intent.ActorID, Action: "dispatch", Detail: detail})
	next, err := issuestore.PrepareIssueForSave(next, issue, true, false, updated)
	if err != nil {
		return domain.Issue{}, err
	}
	if next.AssigneeUserID == 0 {
		next.AssigneeUserID = owner
	}
	issuestore.BindDefaultWorkflow(&next, "", "")
	used[workflow] = true
	return next, nil
}

func (codec *mongoReverseCodec) nativeIssueRow(baseline executionstorage.MySQLReverseStageRow, raw bson.Raw) (executionstorage.MySQLReverseStageRow, error) {
	var zero executionstorage.MySQLReverseStageRow
	doc, issue, err := reverseNativeIssueDocument(raw)
	if err != nil {
		return zero, err
	}
	cells := make(map[string]any, len(baseline.Columns))
	for i, column := range baseline.Columns {
		cells[column] = baseline.Values[i]
	}
	cells["status"], cells["kind"], cells["workflow_id"] = issue.Status, issue.Kind, issue.WorkflowID
	if issue.AssigneeUserID > 0 {
		cells["assignee_user_id"] = issue.AssigneeUserID
	}
	cells["updated_at"] = mongoReverseDate(issue.UpdatedAt.Truncate(time.Microsecond))
	cells["payload"] = json.RawMessage(doc.Payload)
	return executionstorage.NewMySQLReverseStageRowForFormat(codec.format, "issues", cells)
}

func (codec *mongoReverseCodec) nativeIssueTaskRow(baseline *executionstorage.MySQLReverseStageRow, entry *mongoReverseIssueReceipt) (executionstorage.MySQLReverseStageRow, error) {
	var zero executionstorage.MySQLReverseStageRow
	task, receipt := entry.task, entry.receipt
	if (baseline != nil) != (receipt.ImportedFrom != nil) {
		return zero, errors.New("MongoDB reverse export cannot replace a current Task without its exact imported generation")
	}
	createdAt := mongoReverseDate(task.CreatedAt)
	if baseline != nil {
		createdAt = baseline.Values[slices.Index(baseline.Columns, "created_at")]
	} else {
		// A genuinely new MongoDB Task starts the SQL attempt ledger at one.
		// Its original MongoDB generation is retained in the BSON receipt.
		task.DispatchGeneration = 1
		task.DispatchReservedAt = &receipt.AppliedAt
	}
	reservation := task
	reservation.RunID, reservation.Status, reservation.UpdatedAt = "", "queued", receipt.AppliedAt
	reservedJSON, err := json.Marshal(reservation)
	if err != nil {
		return zero, err
	}
	task.Status, task.UpdatedAt = receipt.Progress.Status, receipt.Progress.UpdatedAt
	currentJSON, err := json.Marshal(task)
	if err != nil {
		return zero, err
	}
	if err := codec.add("issue_dispatch_attempts", map[string]any{"task_id": task.ID, "generation": task.DispatchGeneration,
		"issue_id": task.IssueID, "issue_sequence": receipt.IssueSequence, "project_id": receipt.ProjectID, "workflow_id": task.WorkflowID,
		"state": "started", "run_id": task.RunID, "actor_id": int64(0), "reason": "", "finished_at": receipt.AppliedAt.UTC().Format(time.RFC3339Nano),
		"reservation": json.RawMessage(reservedJSON)}); err != nil {
		return zero, err
	}
	if err := codec.archiveIssueEvidence("receipt", task.RunID, entry.raw); err != nil {
		return zero, err
	}
	return executionstorage.NewMySQLReverseStageRowForFormat(codec.format, "tasks", map[string]any{"id": task.ID, "issue_id": task.IssueID,
		"run_id": task.RunID, "status": task.Status, "payload": json.RawMessage(currentJSON), "created_at": createdAt,
		"updated_at": mongoReverseDate(task.UpdatedAt)})
}
