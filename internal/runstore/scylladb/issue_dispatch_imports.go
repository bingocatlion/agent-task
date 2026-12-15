// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

type scyllaImportedIssueTask struct {
	task    domain.Task
	attempt executionstorage.MySQLIssueDispatchAttempt
}

type scyllaImportedIssueHistory struct {
	tasks   map[string]scyllaImportedIssueTask
	started map[string]bool
}

func (r *IssuesRepo) readImportedIssueHistory(ctx context.Context, issueID, projectID string) (scyllaImportedIssueHistory, error) {
	var history scyllaImportedIssueHistory
	if r.dispatchImports == "" || !validProjectID(issueID) || !validProjectID(projectID) {
		return history, nil
	}
	query := "SELECT kind,entry_id,project_id,payload FROM " + r.dispatchImports + " WHERE issue_id=?"
	rows := r.query(ctx, query, issueID).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
	var kind int
	var id, project string
	var payload []byte
	var attempts []executionstorage.MySQLIssueDispatchAttempt
	tasks := make(map[string]domain.Task)
	for rows.Scan(&kind, &id, &project, &payload) {
		if project != projectID {
			continue
		}
		switch kind {
		case mysqlIssueDispatchAttemptKind:
			attempt, err := decodeMySQLScyllaIssueAttempt(payload)
			if err != nil || attempt.IssueID != issueID || attempt.ProjectID != projectID ||
				id != strconv.Itoa(len(attempt.TaskID))+":"+attempt.TaskID+":"+strconv.FormatInt(attempt.Generation, 10) {
				return history, errors.Join(errIssueContentInvalid, err, rows.Close())
			}
			attempts = append(attempts, attempt)
		case mysqlIssueDispatchTaskKind:
			stored, err := decodeMySQLScyllaIssueTask(payload)
			var task domain.Task
			if err != nil || stored.ID != id || stored.IssueID != issueID || json.Unmarshal(stored.Payload, &task) != nil ||
				task.ID != stored.ID || task.IssueID != issueID || task.RunID != stored.RunID || task.Status != stored.Status ||
				task.CreatedAt.IsZero() || !validProjectID(task.ID) || !validProjectID(task.WorkflowID) {
				return history, errors.Join(errIssueContentInvalid, err, rows.Close())
			}
			tasks[task.ID] = task
		default:
			return history, errors.Join(errIssueContentInvalid, rows.Close())
		}
	}
	if err := rows.Close(); err != nil {
		return history, err
	}
	if len(attempts) != 0 || len(tasks) != 0 {
		if err := requireMySQLIssueDispatchPublication(ctx, r.session, r.dispatchImportPublication, projectID); err != nil {
			return history, err
		}
	}
	return validateImportedIssueHistory(attempts, tasks)
}

func validateImportedIssueHistory(attempts []executionstorage.MySQLIssueDispatchAttempt, tasks map[string]domain.Task) (scyllaImportedIssueHistory, error) {
	var zero scyllaImportedIssueHistory
	slices.SortFunc(attempts, func(a, b executionstorage.MySQLIssueDispatchAttempt) int {
		if order := cmp.Compare(a.TaskID, b.TaskID); order != 0 {
			return order
		}
		return cmp.Compare(a.Generation, b.Generation)
	})
	history := scyllaImportedIssueHistory{tasks: make(map[string]scyllaImportedIssueTask, len(tasks)), started: make(map[string]bool)}
	sequences := make(map[int64]bool)
	var prior executionstorage.MySQLIssueDispatchAttempt
	var originallyCreated time.Time
	for _, attempt := range attempts {
		reservation, err := validateImportedIssueAttempt(attempt)
		if err != nil || attempt.IssueSequence != 0 && sequences[attempt.IssueSequence] {
			return zero, errIssueContentInvalid
		}
		if prior.TaskID == attempt.TaskID {
			if prior.Generation >= attempt.Generation || attempt.Generation-prior.Generation != 1 || prior.IssueSequence >= attempt.IssueSequence ||
				prior.WorkflowID != attempt.WorkflowID || (prior.State != "released" && prior.State != "abandoned") ||
				!reservation.CreatedAt.Equal(originallyCreated) {
				return zero, errIssueContentInvalid
			}
		} else {
			if attempt.Generation > 1 {
				return zero, errIssueContentInvalid
			}
			originallyCreated = reservation.CreatedAt
		}
		prior = attempt
		sequences[attempt.IssueSequence] = true
		if attempt.State == "started" || attempt.State == "failed" {
			history.started[attempt.WorkflowID] = true
		}
		task, found := tasks[attempt.TaskID]
		if !found || task.DispatchGeneration < attempt.Generation {
			return zero, errIssueContentInvalid
		}
		if task.DispatchGeneration == attempt.Generation {
			if task.IssueID != attempt.IssueID || task.WorkflowID != attempt.WorkflowID || task.RunID != attempt.RunID ||
				!task.CreatedAt.Equal(reservation.CreatedAt) || task.DispatchMode != reservation.DispatchMode ||
				!validImportedIssueTaskStatus(task.Status, attempt.State) {
				return zero, errIssueContentInvalid
			}
			history.tasks[task.ID] = scyllaImportedIssueTask{task: task, attempt: attempt}
		}
	}
	if len(history.tasks) != len(tasks) {
		return zero, errIssueContentInvalid
	}
	return history, nil
}

func validateImportedIssueAttempt(attempt executionstorage.MySQLIssueDispatchAttempt) (domain.Task, error) {
	var reservation domain.Task
	finished, err := time.Parse(time.RFC3339Nano, attempt.FinishedAt)
	if err != nil || finished.IsZero() || !validProjectID(attempt.TaskID) || !validProjectID(attempt.WorkflowID) ||
		attempt.Generation < 0 || attempt.IssueSequence < 0 || (attempt.Generation == 0) != (attempt.IssueSequence == 0) ||
		attempt.Generation == 0 && attempt.State != "abandoned" || json.Unmarshal(attempt.Reservation, &reservation) != nil ||
		reservation.ID != attempt.TaskID || reservation.IssueID != attempt.IssueID || reservation.WorkflowID != attempt.WorkflowID ||
		reservation.DispatchGeneration != attempt.Generation || reservation.RunID != "" || reservation.Status != "queued" || reservation.CreatedAt.IsZero() {
		return domain.Task{}, errIssueContentInvalid
	}
	switch attempt.State {
	case "started":
		if validMySQLRunID(attempt.RunID) && attempt.ActorID == 0 && attempt.Reason == "" {
			return reservation, nil
		}
	case "failed", "released":
		if attempt.RunID == "" && attempt.ActorID == 0 && attempt.Reason == "" {
			return reservation, nil
		}
	case "abandoned":
		if attempt.RunID == "" && attempt.ActorID > 0 && attempt.Reason != "" {
			return reservation, nil
		}
	}
	return domain.Task{}, errIssueContentInvalid
}

func validImportedIssueTaskStatus(status, state string) bool {
	switch state {
	case "started":
		return status == "completed" || status == "failed" || status == "cancelled"
	case "failed":
		return status == "failed"
	case "released", "abandoned":
		return status == issuestore.TaskStatusDispatchAbandoned
	}
	return false
}

func (history scyllaImportedIssueHistory) predecessor(intent issuestore.DispatchIntent, workflowID string) (domain.Task, error) {
	var prior domain.Task
	if intent.Mode == "primary" {
		for _, entry := range history.tasks {
			task := entry.task
			if task.WorkflowID != workflowID || !issuestore.IsAbandonedDispatch(task) || task.DispatchMode == "rerun" {
				continue
			}
			if prior.ID != "" || task.DispatchGeneration == math.MaxInt64 ||
				(task.DispatchMode != "primary" && task.DispatchMode != "scheduled" && task.DispatchMode != "") {
				return domain.Task{}, runstore.ErrRunDispatchConflict
			}
			prior = task
		}
	}
	if prior.ID == "" && history.tasks[intent.TaskID(workflowID)].task.ID != "" {
		return domain.Task{}, runstore.ErrRunDispatchConflict
	}
	return prior, nil
}

func (history scyllaImportedIssueHistory) verifyReceipt(receipt scyllaIssueDispatchReceipt) error {
	if receipt.ImportedGeneration == nil {
		return nil
	}
	prior, err := history.predecessor(receipt.Intent, receipt.Task.WorkflowID)
	if err != nil || prior.ID != receipt.Task.ID || prior.DispatchGeneration != *receipt.ImportedGeneration || !receipt.Task.CreatedAt.Equal(prior.CreatedAt) {
		return errors.Join(errIssueContentInvalid, err)
	}
	return nil
}
