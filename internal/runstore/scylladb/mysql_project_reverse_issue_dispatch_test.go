// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func TestScyllaReverseOriginalIssueAnchorsRequireExactRoster(t *testing.T) {
	const project, issue = "frozen-reverse-project", "frozen-reverse-issue"
	payload := json.RawMessage(`{"id":"frozen-reverse-issue","projectId":"frozen-reverse-project","number":7,"latestTaskId":"first-task"}`)
	anchors := map[string]json.RawMessage{issue: payload}
	scope := issueProjectScope(project)
	archive := scyllaReverseArchive{byTable: map[string][]ScyllaMySQLReverseNativeRow{
		issueContentTable: {reverseIssueFixtureWireRow(issueContentTable, map[string][]byte{
			"issue_id": []byte(issue), "kind": binary.BigEndian.AppendUint32(nil, 0), "project_id": []byte(project),
			"issue_number": binary.BigEndian.AppendUint64(nil, 7), "payload": payload,
		})},
		issueIndexTable: {
			reverseIssueFixtureWireRow(issueIndexTable, map[string][]byte{
				"scope": []byte(issueIndexGlobal), "issue_id": []byte(issue), "bucket": binary.BigEndian.AppendUint32(nil, uint32(issueCandidateBucket(issue))),
			}),
			reverseIssueFixtureWireRow(issueIndexTable, map[string][]byte{
				"scope": []byte(scope), "issue_id": []byte(issue), "bucket": binary.BigEndian.AppendUint32(nil, uint32(issueCandidateBucket(issue))),
			}),
		},
		issueCounterTable: {reverseIssueFixtureWireRow(issueCounterTable, map[string][]byte{
			"project_id": []byte(scope), "value": binary.BigEndian.AppendUint64(nil, 7), "operation_id": append(make([]byte, 15), 1),
		})},
	}}
	if err := archive.checkOriginalIssueAnchors(project, anchors); err != nil {
		t.Fatalf("exact v26 Issue anchors were rejected: %v", err)
	}
	archive.byTable[issueIndexTable] = append(archive.byTable[issueIndexTable], archive.byTable[issueIndexTable][0])
	if err := archive.checkOriginalIssueAnchors(project, anchors); err == nil || !strings.Contains(err.Error(), "index row") {
		t.Fatalf("duplicate native index evidence was accepted: %v", err)
	}
	archive.byTable[issueIndexTable] = archive.byTable[issueIndexTable][:2]
	archive.byTable[issueContentTable] = append(archive.byTable[issueContentTable], reverseIssueFixtureWireRow(issueContentTable, map[string][]byte{
		"issue_id": []byte(issue), "kind": binary.BigEndian.AppendUint32(nil, issueDispatchReceiptKind), "entry_id": []byte("new-native-dispatch"),
	}))
	if err := archive.checkOriginalIssueAnchors(project, anchors); err == nil || !strings.Contains(err.Error(), "outside the original frozen anchors") {
		t.Fatalf("native Issue dispatch was accepted by the original-ledger format: %v", err)
	}
}

func TestScyllaReverseOriginalIssueSQLRowsPreserveGenerationAndExactFinish(t *testing.T) {
	created := time.Date(2020, 1, 2, 3, 4, 5, 123456000, time.UTC)
	const finished = "2020-01-02T03:04:06.123456789Z"
	payload := json.RawMessage(`{"id":"task-original","opaque":9007199254740993}`)
	ledger := executionstorage.MySQLIssueDispatchLedger{
		Attempts: []executionstorage.MySQLIssueDispatchAttempt{{TaskID: "task-original", Generation: 2, IssueID: "issue-original", IssueSequence: 5,
			ProjectID: "project-original", WorkflowID: "workflow-original", State: "released", FinishedAt: finished, Reservation: payload}},
		Tasks: []executionstorage.MySQLIssueDispatchTask{{ID: "task-original", IssueID: "issue-original", Status: "abandoned", Payload: payload,
			CreatedAt: created, UpdatedAt: created.Add(time.Second)}},
	}
	rows := []executionstorage.MySQLReverseStageRow{
		{Table: "issue_dispatch_attempts", Columns: []string{"task_id", "generation", "issue_id", "issue_sequence", "project_id", "workflow_id", "state",
			"run_id", "actor_id", "reason", "finished_at", "reservation"},
			Values: []any{"task-original", int64(2), "issue-original", int64(5), "project-original", "workflow-original", "released", "", int64(0), "", finished, payload}},
		{Table: "tasks", Columns: []string{"id", "issue_id", "run_id", "status", "payload", "created_at", "updated_at"},
			Values: []any{"task-original", "issue-original", "", "abandoned", payload, created, created.Add(time.Second)}},
	}
	if err := checkScyllaReverseOriginalIssueSQLRows(rows, ledger); err != nil {
		t.Fatalf("exact typed SQL ledger was rejected: %v", err)
	}
	rows[0].Values[10] = "2020-01-02T03:04:06.123456788Z"
	if err := checkScyllaReverseOriginalIssueSQLRows(rows, ledger); err == nil {
		t.Fatal("changed original finish precision was accepted")
	}
}

func TestScyllaReverseOriginalUnkeyedRunUsesOnlyProvedStorageCoordinates(t *testing.T) {
	const project, id = "project-original", "run-original-without-key"
	address := mySQLUnkeyedRunAddress(project, id)
	command := runCommand{address: address, projectID: project, state: commandActive, run: domain.Run{ID: id},
		mySQLOrigin: &mySQLDispatchOrigin{Version: mySQLProjectOriginVersion, Unkeyed: true, OriginalRunID: id}}
	digest := mySQLDispatchIdentityDigest(command)
	codec := scyllaReverseCodec{archive: scyllaReverseArchive{issueDispatch: true}}
	if !codec.validOriginalOrNativeCoordinates(project, address, command, digest, true) {
		t.Fatal("the proved v26 original Run required a fabricated dispatch key")
	}
	if codec.validOriginalOrNativeCoordinates(project, address, command, "wrong-proof", true) ||
		codec.validOriginalOrNativeCoordinates(project, address, command, digest, false) {
		t.Fatal("unverified storage coordinates were accepted for an unkeyed Run")
	}
}

func reverseIssueFixtureWireRow(table string, values map[string][]byte) ScyllaMySQLReverseNativeRow {
	row := ScyllaMySQLReverseNativeRow{Table: table}
	for name, value := range values {
		row.Columns = append(row.Columns, `"`+name+`"`)
		row.Cells = append(row.Cells, value)
	}
	return row
}
