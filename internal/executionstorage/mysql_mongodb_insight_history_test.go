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

func TestMySQLMongoInsightHistoryCanonicalScope(t *testing.T) {
	at := time.Date(2026, 10, 3, 9, 8, 7, 654000000, time.UTC)
	e := domain.InsightExecution{ID: "run-observation", ExternalExecutionID: "remote-execution", Type: "workflow_execution",
		Workflow: domain.InsightWorkflow{ID: "ci", Name: "Example CI"}, ExternalUserID: "external:user",
		URL: "https://example.invalid/run?key=must-not-enter-archive", StartedAt: at.Add(-time.Second), FinishedAt: at, Status: "succeeded",
		Usage: []domain.InsightUsage{{Provider: "fixture", Model: "fixture", InputTokens: 123, CostStatus: "unknown"}}}
	body, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	var reordered map[string]json.RawMessage
	if err := json.Unmarshal(body, &reordered); err != nil {
		t.Fatal(err)
	}
	sqlJSON, err := json.Marshal(reordered)
	if err != nil || bytes.Equal(body, sqlJSON) {
		t.Fatal("fixture must use MySQL-like object order")
	}
	row := mysqlMongoInsightHistoryExecution{ID: insightHistoryKey("source", e.ID), ExecutionKey: insightHistoryKey("source", e.ExternalExecutionID),
		SourceID: "source", ProjectID: "project", UserID: 42, ContentSHA256: insightHistoryDigest(body), FinishedAt: at, ReceivedAt: at.Add(time.Second)}
	archived, err := insightHistorySourceRow(row, sqlJSON, "project", "source", "project", "source", "project", "42")
	if err != nil || !archived.URLOmitted || archived.Execution.URL != "" {
		t.Fatalf("archive did not preserve the typed execution while omitting its URL: %+v %v", archived, err)
	}
	for _, test := range []struct{ source, project, payloadID, payloadProject, mapping string }{
		{"SOURCE", "project", "source", "project", "42"},
		{"source", "another-project", "source", "project", "42"},
		{"source", "project", "source", "other-payload-project", "42"},
		{"source", "project", "source", "project", "43"},
		{"source", "project", "source", "project", `"42"`},
	} {
		if _, err := insightHistorySourceRow(row, sqlJSON, "project", test.source, test.project, test.payloadID, test.payloadProject, test.mapping); err == nil {
			t.Fatalf("accepted incomplete or conflicting source attribution: %+v", test)
		}
	}
	if _, err := insightHistorySourceRow(row, bytes.Replace(sqlJSON, []byte("123"), []byte("124"), 1), "project", "source", "project", "source", "project", "42"); err == nil {
		t.Fatal("accepted modified typed execution content")
	}
	if _, err := insightHistorySourceRow(row, append(append([]byte(nil), sqlJSON...), []byte(" {}")...), "project", "source", "project", "source", "project", "42"); err == nil {
		t.Fatal("accepted trailing JSON")
	}

	encoded, err := json.Marshal([1]mysqlMongoInsightHistoryExecution{archived})
	if err != nil || bytes.Contains(encoded, []byte("must-not-enter-archive")) {
		t.Fatalf("archived policy leaked an execution URL: %v", err)
	}
	coverage, _ := json.Marshal([]any{MySQLMongoInsightHistoryVersion, mysqlMongoInsightHistoryScope, 1})
	base := MySQLMongoProofRow{Kind: mysqlMongoMRHistoryHeader, ID: "project", Encoded: []byte("MR proof remains separate")}
	archiveRows := []MySQLMongoProofRow{base,
		{Kind: mysqlMongoInsightHistoryRow, ID: archived.ID, Encoded: encoded},
		{Kind: mysqlMongoInsightHistoryHeader, ID: "project", Encoded: coverage}}
	prefix, err := VerifyMySQLMongoInsightHistoryProof("project", MySQLMongoInsightHistoryVersion, 1, archiveRows)
	if err != nil || len(prefix) != 1 || !bytes.Equal(prefix[0].Encoded, base.Encoded) {
		t.Fatalf("Insight suffix changed the MR-compatible prefix: %v", err)
	}
	legacy, err := VerifyMySQLMongoInsightHistoryProof("project", 0, 0, archiveRows[:1])
	if err != nil || len(legacy) != 1 || !bytes.Equal(legacy[0].Encoded, base.Encoded) {
		t.Fatalf("legacy proof was changed: %v", err)
	}
	if _, err := VerifyMySQLMongoInsightHistoryProof("project", 0, 0, archiveRows); err == nil {
		t.Fatal("accepted hidden Insight data in a legacy receipt")
	}

	archiveRows[1].Encoded = bytes.Replace(encoded, []byte(`"UserID":42`), []byte(`"UserID":42,"TokenPrefix":"must-not-enter-archive"`), 1)
	if _, err := VerifyMySQLMongoInsightHistoryProof("project", MySQLMongoInsightHistoryVersion, 1, archiveRows); err == nil || !strings.Contains(err.Error(), "unexpected Insight history cells") {
		t.Fatalf("accepted extra sensitive archive fields: %v", err)
	}
}
