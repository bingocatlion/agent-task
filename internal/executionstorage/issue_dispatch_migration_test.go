// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestIssueDispatchMigrationKeepsExactAttemptHistory(t *testing.T) {
	at := time.Date(2026, 12, 15, 0, 0, 0, 123456000, time.UTC)
	legacy := issueDispatchMigrationAttempt{
		TaskID: "task-1", IssueID: "issue-1", ProjectID: "project-1", WorkflowID: "flow-1",
		State: "abandoned", ActorID: 34, Reason: "Old writer drained 🧪",
		FinishedAt: "2026-12-15T00:00:01.123456789Z",
		Reservation: json.RawMessage(`{"id":"task-1","issueId":"issue-1","runId":"","workflowId":"flow-1","status":"queued",
			"createdAt":"2026-12-15T00:00:00.123456789Z","futureData":{"value":9223372036854775807,"ratio":12.50}}`),
	}
	current := legacy
	current.Generation, current.IssueSequence, current.State, current.RunID = 1, 1, "started", "run-1"
	current.ActorID, current.Reason = 0, ""
	current.Reservation = json.RawMessage(`{"id":"task-1","issueId":"issue-1","runId":"","workflowId":"flow-1","status":"queued",
		"createdAt":"2026-12-15T00:00:00.123456789Z","dispatchGeneration":1,"dispatchReservedAt":"2026-12-15T00:00:01.9Z"}`)
	task := issueDispatchMigrationTask{
		ID: legacy.TaskID, IssueID: legacy.IssueID, RunID: current.RunID, Status: "completed", CreatedAt: at, UpdatedAt: at.Add(2 * time.Second),
		Payload: json.RawMessage(`{"id":"task-1","issueId":"issue-1","runId":"run-1","workflowId":"flow-1","status":"completed",
			"createdAt":"2026-12-15T00:00:00.123456789Z","dispatchGeneration":1,"dispatchReservedAt":"2026-12-15T00:00:01.9Z"}`),
	}
	ledger := issueDispatchMigrationLedger{Attempts: []issueDispatchMigrationAttempt{legacy, current}, Tasks: []issueDispatchMigrationTask{task}}
	if err := validateIssueDispatchMigrationLedger("project-1", ledger); err != nil {
		t.Fatal(err)
	}

	digestInput := func(ledger issueDispatchMigrationLedger) string {
		t.Helper()
		var records bytes.Buffer
		if err := writeIssueDispatchMigrationDigest(json.NewEncoder(&records), ledger); err != nil {
			t.Fatal(err)
		}
		return records.String()
	}
	want := digestInput(ledger)
	if !strings.Contains(want, "9223372036854775807") || !strings.Contains(want, legacy.Reason) || !strings.Contains(want, legacy.FinishedAt) {
		t.Fatalf("digest input lost ledger data: %s", want)
	}
	normalized := legacy
	normalized.Reservation = json.RawMessage(`{"futureData":{"ratio":1.25e1,"value":9223372036854775807},
		"createdAt":"2026-12-15T00:00:00.123456789Z","status":"queued","workflowId":"flow-1","runId":"","issueId":"issue-1","id":"task-1"}`)
	copy := ledger
	copy.Attempts = []issueDispatchMigrationAttempt{normalized, current}
	if got := digestInput(copy); got != want {
		t.Fatal("equivalent MySQL JSON and PostgreSQL JSONB produced different evidence")
	}
	copy.Attempts[0].Reason = "changed by operator"
	if digestInput(copy) == want || digestInput(issueDispatchMigrationLedger{}) != "" {
		t.Fatal("tampering was ignored or an empty ledger changed the previous digest")
	}

	invalid := []struct {
		name     string
		attempts []issueDispatchMigrationAttempt
		tasks    []issueDispatchMigrationTask
	}{
		{"unproven generation", nil, ledger.Tasks},
		{"reversed generations", []issueDispatchMigrationAttempt{current, legacy}, ledger.Tasks},
		{"mutable original identity", []issueDispatchMigrationAttempt{legacy, current},
			[]issueDispatchMigrationTask{{ID: task.ID, IssueID: "other-issue", RunID: task.RunID, Status: task.Status, Payload: task.Payload, CreatedAt: task.CreatedAt, UpdatedAt: task.UpdatedAt}}},
	}
	active := current
	active.State = "reserved"
	invalid = append(invalid, struct {
		name     string
		attempts []issueDispatchMigrationAttempt
		tasks    []issueDispatchMigrationTask
	}{"in-flight reservation", []issueDispatchMigrationAttempt{legacy, active}, nil})
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateIssueDispatchMigrationLedger("project-1", issueDispatchMigrationLedger{Attempts: tc.attempts, Tasks: tc.tasks}); err == nil {
				t.Fatal("unsafe Issue dispatch history passed migration validation")
			}
		})
	}
}

func TestIssueDispatchMigrationChecksOriginalRunTask(t *testing.T) {
	task := issueDispatchMigrationTask{ID: "task-1", IssueID: "issue-1", RunID: "root"}
	for _, tc := range []struct {
		name, runID, taskID, issueID string
		anchor                       issueDispatchMigrationTask
		allowed                      bool
	}{
		{"legacy", "legacy", "", "", issueDispatchMigrationTask{}, true},
		{"root", "root", "task-1", "issue-1", task, true},
		{"root drops its Task", "root", "", "issue-1", task, false},
		{"descendant inherits exact Task", "child", "task-1", "issue-1", task, true},
		{"descendant does not inherit Task", "child", "", "", task, true},
		{"foreign task", "child", "other-task", "issue-1", task, false},
		{"foreign issue", "child", "task-1", "other-issue", task, false},
		{"unbound task", "legacy", "task-1", "issue-1", issueDispatchMigrationTask{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := domain.TelemetryContext{TaskID: tc.taskID, IssueID: tc.issueID}
			if matchesMySQLMigrationIssueDispatchTask(tc.runID, e, tc.anchor) != tc.allowed {
				t.Fatalf("unexpected result for Run %s", tc.runID)
			}
		})
	}
}

func TestIssueDispatchMigrationPreservesOriginalAttemptsOnReverse(t *testing.T) {
	original := issueDispatchMigrationAttempt{
		TaskID: "task-1", IssueID: "issue-1", ProjectID: "project-1", WorkflowID: "flow-1",
		State: "abandoned", ActorID: 42, Reason: "Operator recovery", FinishedAt: "2026-12-15T00:00:01.123456789Z",
		Reservation: json.RawMessage(`{"id":"task-1","label":"sample","ext":1.200}`),
	}
	reencoded := original
	reencoded.Reservation = json.RawMessage(`{"ext":1.2,"label":"sample","id":"task-1"}`)
	next := original
	next.Generation, next.IssueSequence = 1, 1
	prior := issueDispatchMigrationLedger{Attempts: []issueDispatchMigrationAttempt{original}}
	current := issueDispatchMigrationLedger{Attempts: []issueDispatchMigrationAttempt{reencoded, next}}
	if err := checkOriginalIssueDispatchAttempts(prior, current); err != nil {
		t.Fatal(err)
	}
	if err := checkOriginalIssueDispatchAttempts(prior, issueDispatchMigrationLedger{Attempts: []issueDispatchMigrationAttempt{next}}); err == nil {
		t.Fatal("missing original Issue attempt was accepted")
	}
	current.Attempts[0].Reason = "changed"
	if err := checkOriginalIssueDispatchAttempts(prior, current); err == nil {
		t.Fatal("modified original Issue attempt was accepted")
	}
}
