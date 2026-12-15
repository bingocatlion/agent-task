// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

func TestScyllaNativeIssueReverseRequiresExactPublicationLaneAndSettlement(t *testing.T) {
	const issue, project, workflow = "original-issue", "original-project", "original-workflow"
	intent := issuestore.DispatchIntent{IssueID: issue, ProjectID: project, Key: "resume-primary", Mode: "primary"}
	runID, err := runIDForCommand(project, intent.RunDispatchKey())
	if err != nil {
		t.Fatal(err)
	}
	taskID := "original-task"
	reserve, arm, publish := gocql.UUID{1}, gocql.UUID{2}, gocql.UUID{3}
	receipt := scyllaIssueDispatchReceipt{Intent: intent, HeadRevision: 2, operation: publish,
		Task: domain.Task{ID: taskID, RunID: runID, WorkflowID: workflow}}
	history := newScyllaReverseNativeIssueHistory()
	history.byIssue[issue] = []scyllaIssueDispatchReceipt{receipt}
	newHead := func(pending, revision uint64) ScyllaMySQLReverseNativeRow {
		return reverseIssueFixtureWireRow(issueContentTable, map[string][]byte{
			"execution_links": binary.BigEndian.AppendUint64(nil, 1), "execution_pending": binary.BigEndian.AppendUint64(nil, pending),
			"revision": binary.BigEndian.AppendUint64(nil, revision),
		})
	}
	newLinks := func(publication gocql.UUID) map[scyllaReverseIssueCoordinate]scyllaReverseIssueLink {
		return map[scyllaReverseIssueCoordinate]scyllaReverseIssueLink{
			{issue, runID, issueExecutionHistoryKind}:    {receipt.link(), reserve},
			{issue, taskID, issueExecutionTaskKind}:      {receipt.link(), reserve},
			{issue, workflow, issueDispatchLaneKind}:     {receipt.link(), arm},
			{issue, runID, issueDispatchPublicationKind}: {receipt.link(), publication},
		}
	}
	history.heads[issue] = newHead(0, 6)
	if err := history.verifyLinks(newLinks(publish)); err != nil {
		t.Fatalf("proved authority was rejected: %v", err)
	}
	if err := history.verifyLinks(newLinks(reserve)); err == nil {
		t.Fatal("stale reservation operation was accepted as the immutable publication")
	}
	history.heads[issue] = newHead(1, 6)
	if err := history.verifyLinks(newLinks(publish)); err == nil {
		t.Fatal("an undrained native Issue execution was accepted")
	}
}

func TestScyllaNativeIssueReverseProjectsExactTaskGenerations(t *testing.T) {
	created := time.Date(2020, 1, 2, 3, 4, 5, 123456789, time.UTC)
	indexedCreated := created.Truncate(time.Microsecond)
	reserved := created.Add(time.Hour).Truncate(time.Millisecond)
	started := reserved.Add(123456789)
	finished := started.Add(432109876)
	codec := scyllaReverseCodec{projection: make(map[string]int), widening: make(map[string]int), widths: make(map[string]int),
		runs: map[string]runCommand{"first-run": {run: domain.Run{ID: "first-run", Status: "succeeded", CreatedAt: started, UpdatedAt: finished}},
			"rerun-run": {run: domain.Run{ID: "rerun-run", Status: "failed", CreatedAt: started, UpdatedAt: finished}}}}
	oldGen := int64(1)
	resumed := scyllaIssueDispatchReceipt{Intent: issuestore.DispatchIntent{ProjectID: "original-project"}, ImportedGeneration: &oldGen,
		Task: domain.Task{ID: "original-task", IssueID: "original-issue", WorkflowID: "original-workflow", RunID: "first-run",
			Status: "queued", CreatedAt: created, UpdatedAt: reserved, DispatchGeneration: 2, DispatchReservedAt: &reserved}}
	baseline := executionstorage.MySQLReverseStageRow{Table: "tasks", Columns: []string{"created_at"}, Values: []any{indexedCreated}}
	first, err := codec.nativeIssueTaskSQLRow(&baseline, resumed, 4)
	if err != nil {
		t.Fatal(err)
	}
	rerun := scyllaIssueDispatchReceipt{Intent: issuestore.DispatchIntent{ProjectID: "original-project", IssueID: "original-issue", Key: "native-rerun", Mode: "rerun"},
		Task: domain.Task{IssueID: "original-issue", WorkflowID: "original-workflow", RunID: "rerun-run", Status: "queued", CreatedAt: reserved, UpdatedAt: reserved}}
	rerun.Task.ID = rerun.Intent.TaskID(rerun.Task.WorkflowID)
	second, err := codec.nativeIssueTaskSQLRow(nil, rerun, 5)
	if err != nil {
		t.Fatal(err)
	}
	for i, fixture := range []struct {
		row                  executionstorage.MySQLReverseStageRow
		id, status           string
		generation, sequence int64
		created, indexed     time.Time
	}{{first, resumed.Task.ID, "completed", 2, 4, created, indexedCreated}, {second, rerun.Task.ID, "failed", 1, 5, reserved, reserved}} {
		var current, reservation domain.Task
		body := reverseIssueSQLCells(fixture.row)
		attempt := reverseIssueSQLCells(codec.rows[i])
		if json.Unmarshal(body["payload"].(json.RawMessage), &current) != nil ||
			json.Unmarshal(attempt["reservation"].(json.RawMessage), &reservation) != nil || current.ID != fixture.id || current.Status != fixture.status ||
			current.DispatchGeneration != fixture.generation || !current.CreatedAt.Equal(fixture.created) || !current.UpdatedAt.Equal(finished) ||
			reservation.DispatchGeneration != fixture.generation || reservation.RunID != "" || reservation.Status != "queued" ||
			reservation.DispatchReservedAt == nil || !reservation.DispatchReservedAt.Equal(reserved) || !reservation.UpdatedAt.Equal(reserved) ||
			body["created_at"] != fixture.indexed || attempt["issue_sequence"] != fixture.sequence ||
			attempt["finished_at"] != started.Format(time.RFC3339Nano) {
			t.Fatalf("Task generation or exact source timestamp changed: %+v %+v", body, attempt)
		}
	}
	if codec.widening["tasks.id"] != 75 || codec.widening["issue_dispatch_attempts.task_id"] != 75 {
		t.Fatalf("required exact ID widths were not reported: %+v", codec.widening)
	}
}
