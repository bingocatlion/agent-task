// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
)

func (codec *scyllaReverseCodec) collectNativeIssueSQLRows() error {
	issueRows := make(map[string]int)
	taskRows := make(map[string]int)
	for i, row := range codec.rows {
		if row.Table != "issues" && row.Table != "tasks" {
			continue
		}
		id, ok := reverseIssueSQLCells(row)["id"].(string)
		if !ok || id == "" {
			return errIssueContentInvalid
		}
		if row.Table == "issues" {
			issueRows[id] = i
		} else {
			taskRows[id] = i
		}
	}
	for _, anchor := range codec.original.IssueDispatchAnchors {
		receipts := codec.nativeIssues.byIssue[anchor.ID]
		if len(receipts) == 0 {
			continue
		}
		index, ok := issueRows[anchor.ID]
		if !anchor.Exists || !ok {
			return errors.New("ScyllaDB reverse history is missing the original SQL row for a changed Issue")
		}
		current, err := codec.verifyNativeIssueMutation(anchor, receipts)
		if err != nil {
			return err
		}
		cells := reverseIssueSQLCells(codec.rows[index])
		cells["status"], cells["workflow_id"] = current.Status, current.WorkflowID
		cells["payload"] = json.RawMessage(codec.nativeIssues.heads[anchor.ID].cell("payload"))
		cells["updated_at"] = codec.date("issues.updated_at", current.UpdatedAt)
		codec.rows[index], err = executionstorage.NewMySQLReverseStageRowForFormat(2, "issues", cells)
		if err != nil {
			return err
		}
		sequence := anchor.IssueSequence
		for _, receipt := range receipts {
			if sequence == math.MaxInt64 {
				return errors.New("ScyllaDB reverse history would overflow the original SQL Issue sequence")
			}
			sequence++
			var prior *executionstorage.MySQLReverseStageRow
			index, found := taskRows[receipt.Task.ID]
			if found {
				prior = &codec.rows[index]
			}
			updated, err := codec.nativeIssueTaskSQLRow(prior, receipt, sequence)
			if err != nil {
				return err
			}
			if found {
				codec.rows[index] = updated
			} else {
				codec.rows = append(codec.rows, updated)
			}
		}
	}
	return nil
}

func reverseIssueSQLCells(row executionstorage.MySQLReverseStageRow) map[string]any {
	if len(row.Columns) != len(row.Values) {
		return nil
	}
	cells := make(map[string]any, len(row.Columns))
	for i, column := range row.Columns {
		cells[column] = row.Values[i]
	}
	return cells
}

func (codec *scyllaReverseCodec) verifyNativeIssueMutation(anchor executionstorage.MySQLIssueDispatchAnchor,
	receipts []scyllaIssueDispatchReceipt,
) (domain.Issue, error) {
	var original, current domain.Issue
	head := codec.nativeIssues.heads[anchor.ID]
	if err := decodeReverseNativeIssuePayload(anchor.Payload, &original); err != nil {
		return current, err
	}
	if err := decodeReverseNativeIssuePayload(head.cell("payload"), &current); err != nil {
		return domain.Issue{}, err
	}
	if original.ID != anchor.ID || current.ID != original.ID || original.ProjectID != codec.original.Plan.ProjectID ||
		len(original.Operations)+len(receipts) > 200 || current.UpdatedAt.IsZero() || current.UpdatedAt.Before(original.UpdatedAt) ||
		!original.CreatedAt.IsZero() && original.CreatedAt.UnixNano() != head.number("created_ns") {
		return domain.Issue{}, errors.New("ScyllaDB reverse history cannot preserve the exact original Issue and operations")
	}
	imports, err := codec.importedNativeIssueHistory(anchor.ID)
	if err != nil {
		return domain.Issue{}, err
	}
	project := codec.frozenIssueProject()
	expected := original
	for i, receipt := range receipts {
		command, found := codec.runs[receipt.Task.RunID]
		if !found || !validateScyllaReverseNativeIssueRun(receipt, command) ||
			!project.HasWritableMember(receipt.Intent.ActorID) || !codec.accounts[receipt.Intent.ActorID] ||
			command.run.ExecutionContext.ResponsibleUserID != issuestore.DispatchPrincipal(expected, receipt.Task.WorkflowID, project.OwnerID) ||
			command.run.ExecutionContext.IssueNumber != expected.Number || receipt.Task.AgentID != expected.AssigneeID ||
			current.UpdatedAt.Before(receipt.Task.UpdatedAt) || expected.ExecutionBlockedReason() != "" || expected.Clarification.Status == "analyzing" {
			return domain.Issue{}, errors.New("ScyllaDB reverse history has a manual Issue dispatch outside its frozen authority")
		}
		prior, err := imports.predecessor(receipt.Intent, receipt.Task.WorkflowID)
		if err != nil || (prior.ID != "") != (receipt.ImportedGeneration != nil) {
			return domain.Issue{}, errors.New("ScyllaDB reverse history cannot prove the original Task predecessor")
		}
		if err := imports.verifyReceipt(receipt); err != nil {
			return domain.Issue{}, err
		}
		if i == 0 {
			canonical, err := json.Marshal(original)
			if err != nil || receipt.SourceDigest != issueDispatchDigest(anchor.Payload) && receipt.SourceDigest != issueDispatchDigest(canonical) {
				return domain.Issue{}, errors.New("ScyllaDB reverse history cannot prove the first native Issue dispatch source payload")
			}
		}
		expected, err = replayScyllaReverseIssueDispatch(expected, receipt, command.run, imports.started, current.UpdatedAt, i+1 == len(receipts))
		if err != nil {
			return domain.Issue{}, err
		}
	}
	encoded, err := json.Marshal(expected)
	if err != nil || !bytes.Equal(encoded, head.cell("payload")) {
		return domain.Issue{}, errors.New("ScyllaDB reverse history has an Issue change unexplained by the published native dispatches")
	}
	return current, nil
}

func decodeReverseNativeIssuePayload(raw []byte, issue *domain.Issue) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(issue); err != nil || !json.Valid(raw) {
		return errors.New("ScyllaDB reverse history contains unsupported fields in a native or original Issue")
	}
	return nil
}

func (codec *scyllaReverseCodec) frozenIssueProject() domain.Project {
	var project domain.Project
	if owner := codec.original.Project.OwnerUserID; owner != nil {
		project.OwnerID = *owner
	}
	for _, member := range codec.original.Project.Members {
		project.Members = append(project.Members, domain.ProjectMember{UserID: member.UserID, Role: member.Role})
	}
	return project
}

func replayScyllaReverseIssueDispatch(issue domain.Issue, receipt scyllaIssueDispatchReceipt, run domain.Run,
	used map[string]bool, updated time.Time, latest bool,
) (domain.Issue, error) {
	workflow := receipt.Task.WorkflowID
	fingerprint, err := issueBindingFingerprint(issue)
	rebind := issue.WorkflowID == "" || issue.WorkflowID != workflow && len(issue.SOPBindings) <= 1 && !used[issue.WorkflowID]
	if err != nil || receipt.Binding.WorkflowID != issue.WorkflowID || fingerprint != receipt.Binding.Fingerprint || receipt.Binding.Rebind != rebind ||
		used[workflow] != (receipt.Intent.Mode == "rerun") {
		return domain.Issue{}, errors.New("ScyllaDB reverse history cannot prove the Issue workflow binding or dispatch lane")
	}
	next := issue
	next.LatestTaskID, next.Status = receipt.Task.ID, "in_progress"
	if next.WithoutSOP() {
		next.SOPMode, next.AutomationState = domain.IssueSOPUse, "eligible"
	}
	if rebind {
		next.WorkflowID = workflow
		if len(next.SOPBindings) == 1 {
			next.SOPBindings = slices.Clone(next.SOPBindings)
			next.SOPBindings[0].WorkflowID = workflow
		}
	}
	next.Operations = slices.Clone(next.Operations)
	next.AppendOperation(scyllaReverseManualIssueOperation(receipt, run.CreatedAt))
	next, err = issuestore.PrepareIssueForSave(next, issue, true, false, updated)
	if err != nil {
		return domain.Issue{}, err
	}
	status := issuestore.TaskStatusFromRun(run.Status)
	if !latest && status == "cancelled" {
		// The retained Run does not prove whether a superseded cancellation
		// set the Issue automation state before the next reservation.
		return domain.Issue{}, errors.New("ScyllaDB reverse history cannot order an earlier cancellation against the next Issue dispatch")
	}
	if latest {
		settled := next
		settled.Status = issuestore.IssueStatusFromLatestTask(next, status)
		next, err = issuestore.PrepareIssueForSave(settled, next, true, false, updated)
	}
	used[workflow] = true
	return next, err
}

func (codec *scyllaReverseCodec) nativeIssueTaskSQLRow(prior *executionstorage.MySQLReverseStageRow,
	receipt scyllaIssueDispatchReceipt, sequence int64,
) (executionstorage.MySQLReverseStageRow, error) {
	var zero executionstorage.MySQLReverseStageRow
	if (prior != nil) != (receipt.ImportedGeneration != nil) {
		return zero, errors.New("ScyllaDB reverse history cannot replace an original SQL Task without its exact imported generation")
	}
	run := codec.runs[receipt.Task.RunID].run
	task, reservation := scyllaReverseSQLIssueTask(receipt, run)
	var createdAt any
	if prior != nil {
		createdAt = reverseIssueSQLCells(*prior)["created_at"]
	} else {
		createdAt = codec.date("tasks.created_at", task.CreatedAt)
	}
	reservedJSON, err := json.Marshal(reservation)
	if err != nil {
		return zero, err
	}
	currentJSON, err := json.Marshal(task)
	if err != nil {
		return zero, err
	}
	attempt, err := executionstorage.NewMySQLReverseStageRowForFormat(2, "issue_dispatch_attempts", map[string]any{
		"task_id": task.ID, "generation": task.DispatchGeneration, "issue_id": task.IssueID, "issue_sequence": sequence,
		"project_id": receipt.Intent.ProjectID, "workflow_id": task.WorkflowID, "state": "started", "run_id": task.RunID,
		"actor_id": int64(0), "reason": "", "finished_at": run.CreatedAt.UTC().Format(time.RFC3339Nano), "reservation": json.RawMessage(reservedJSON),
	})
	if err != nil {
		return zero, err
	}
	codec.rows = append(codec.rows, attempt)
	codec.requiresTextWidth("tasks.id", task.ID, 64)
	codec.requiresTextWidth("issue_dispatch_attempts.task_id", task.ID, 64)
	return executionstorage.NewMySQLReverseStageRowForFormat(2, "tasks", map[string]any{
		"id": task.ID, "issue_id": task.IssueID, "run_id": task.RunID, "status": task.Status, "payload": json.RawMessage(currentJSON),
		"created_at": createdAt, "updated_at": codec.date("tasks.updated_at", task.UpdatedAt),
	})
}

func scyllaReverseSQLIssueTask(receipt scyllaIssueDispatchReceipt, run domain.Run) (task, reservation domain.Task) {
	task = receipt.Task
	if receipt.ImportedGeneration == nil {
		// The native receipt retains generation zero. SQL starts at one.
		task.DispatchGeneration = 1
		reserved := task.UpdatedAt
		task.DispatchReservedAt = &reserved
	}
	reservation = task
	reservation.RunID, reservation.Status = "", "queued"
	task.Status, task.UpdatedAt = issuestore.TaskStatusFromRun(run.Status), run.UpdatedAt
	return task, reservation
}
