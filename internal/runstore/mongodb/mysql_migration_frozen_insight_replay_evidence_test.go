// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/insightstore"
)

func TestFrozenInsightReplayFactsDigest(t *testing.T) {
	row := frozenInsightReplayFixture()
	approved, err := executionstorage.FrozenInsightReplayFactsDigest(row)
	if err != nil || !mongoMigrationSHA(approved) {
		t.Fatalf("approved execution did not produce replay evidence: %v", err)
	}
	other := row
	other.SourceID = "replacement"
	other.ID = insightKey(other.SourceID, other.Value.ID)
	other.Value.ExternalUserID = "replacement-user-display-id"
	other.Value.URL = "https://example.invalid/?token=private"
	other.Value.Workflow.Name = "renamed-workflow"
	other.Value.StartedAt = row.Value.StartedAt.In(time.FixedZone("UTC+8", 8*60*60))
	other.Value.FinishedAt = row.Value.FinishedAt.In(time.FixedZone("UTC+8", 8*60*60))
	if digest, err := executionstorage.FrozenInsightReplayFactsDigest(other); err != nil || digest != approved {
		t.Fatalf("transport metadata changed an identical fact digest: %v", err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*insightstore.Execution)
	}{
		{"project", func(row *insightstore.Execution) { row.ProjectID = "different-project" }},
		{"record", func(row *insightstore.Execution) { row.Value.ID = "different-record" }},
		{"execution", func(row *insightstore.Execution) { row.Value.ExternalExecutionID = "different-execution" }},
		{"user", func(row *insightstore.Execution) { row.UserID++ }},
		{"workflow", func(row *insightstore.Execution) { row.Value.Workflow.ID = "different-workflow" }},
		{"status", func(row *insightstore.Execution) { row.Value.Status = "failed" }},
		{"start", func(row *insightstore.Execution) { row.Value.StartedAt = row.Value.StartedAt.Add(time.Millisecond) }},
		{"finish", func(row *insightstore.Execution) { row.Value.FinishedAt = row.Value.FinishedAt.Add(time.Millisecond) }},
		{"duration", func(row *insightstore.Execution) { duration := int64(0); row.Value.ExecutionDurationMs = &duration }},
		{"usage", func(row *insightstore.Execution) { row.Value.Usage[0].InputTokens++ }},
		{"cost", func(row *insightstore.Execution) {
			cost := 0.0
			row.Value.Usage[0].CostUSD = &cost
			row.Value.Usage[0].CostStatus = "reported"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := frozenInsightReplayFixture()
			test.mutate(&changed)
			if digest, err := executionstorage.FrozenInsightReplayFactsDigest(changed); err != nil || digest == approved {
				t.Fatalf("changed fact did not produce distinct replay evidence: %v", err)
			}
		})
	}
	row.UserID = 0
	if digest, err := executionstorage.FrozenInsightReplayFactsDigest(row); err == nil || digest != "" {
		t.Fatal("unmapped user produced scoped replay evidence")
	}
}

func TestFrozenInsightReplayEvidenceRequiresVerifiedOriginalKeys(t *testing.T) {
	row := frozenInsightReplayFixture()
	archived := executionstorage.MySQLMongoHistoricalInsight{Observation: row, ExecutionKey: insightKey(row.SourceID, row.Value.ExternalExecutionID)}
	history := []executionstorage.MySQLMongoHistoricalInsight{archived}
	roster := []executionstorage.MySQLMongoFrozenInsightSource{{ID: row.SourceID}}
	coverage := executionstorage.MySQLMongoFrozenInsightCoverage{SourceCount: 1, ExecutionCount: 1}
	legacy, err := executionstorage.ProjectFrozenInsightExecutionIdentities(row.ProjectID, roster, history, coverage, false)
	if err != nil || len(legacy) != 1 || legacy[0].ReplayFactsSHA256 != "" {
		t.Fatalf("v1 exported replay evidence: %+v %v", legacy, err)
	}
	execution, err := executionstorage.ProjectFrozenInsightExecutionIdentities(row.ProjectID, roster, history, coverage, true)
	if err != nil || len(execution) != 1 || !mongoMigrationSHA(execution[0].ReplayFactsSHA256) {
		t.Fatalf("verified coverage did not produce replay evidence: %+v %v", execution, err)
	}
	execution[0].ReplayFactsSHA256 = ""
	if execution[0] != legacy[0] {
		t.Fatal("v2 changed original identity evidence")
	}
	other := archived
	other.Observation.SourceID = "replacement"
	// A source's coordinates cannot be derived from an identical execution.
	// An independently verified replacement would need its own keys.
	for _, test := range []struct {
		name    string
		project string
		roster  []executionstorage.MySQLMongoFrozenInsightSource
		row     executionstorage.MySQLMongoHistoricalInsight
	}{
		{"missing coverage", row.ProjectID, nil, archived},
		{"foreign project", "foreign-project", roster, archived},
		{"unknown original source", row.ProjectID, roster, other},
		{"matching facts wrong keys", row.ProjectID, []executionstorage.MySQLMongoFrozenInsightSource{{ID: other.Observation.SourceID}}, other},
		{"other execution key", row.ProjectID, roster, executionstorage.MySQLMongoHistoricalInsight{Observation: row, ExecutionKey: insightKey(row.SourceID, "wrong-execution")}},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := executionstorage.ProjectFrozenInsightExecutionIdentities(test.project, test.roster, []executionstorage.MySQLMongoHistoricalInsight{test.row}, coverage, true)
			if err == nil || got != nil {
				t.Fatalf("unproven source or key produced replay evidence: %+v %v", got, err)
			}
		})
	}
	coverage.SourceCount = 2
	if got, err := executionstorage.ProjectFrozenInsightExecutionIdentities(row.ProjectID, append(roster, roster[0]), history, coverage, true); err == nil || got != nil {
		t.Fatalf("duplicate roster produced replay evidence: %+v %v", got, err)
	}
	if got, err := executionstorage.ProjectFrozenInsightExecutionIdentities(row.ProjectID, append(roster, roster[0]), history, coverage, false); err != nil || len(got) != 1 || got[0] != legacy[0] {
		t.Fatalf("v2 roster validation changed the legacy projection: %+v %v", got, err)
	}
	coverage.SourceCount = 1
	archived.ExecutionKey = "opaque-already-verified-key"
	if got, err := executionstorage.ProjectFrozenInsightExecutionIdentities(row.ProjectID, roster, []executionstorage.MySQLMongoHistoricalInsight{archived}, coverage, false); err != nil ||
		len(got) != 1 || got[0].ExecutionKey != archived.ExecutionKey || got[0].ReplayFactsSHA256 != "" {
		t.Fatalf("v2 key verification changed the legacy projection: %+v %v", got, err)
	}
}

func frozenInsightReplayFixture() insightstore.Execution {
	started := time.Date(2026, 10, 1, 9, 5, 0, 0, time.UTC)
	return insightstore.Execution{
		ID: insightKey("original-source", "original-record"), SourceID: "original-source", ProjectID: "frozen-project", UserID: 47,
		Value: domain.InsightExecution{
			ID: "original-record", Type: "workflow_execution", ExternalExecutionID: "original-execution", ExternalUserID: "original-user-id",
			StartedAt: started, FinishedAt: started.Add(time.Second), Status: "succeeded",
			Workflow: domain.InsightWorkflow{ID: "workflow-id", Name: "original-workflow"},
			Usage:    []domain.InsightUsage{{Provider: "provider", Model: "model", InputTokens: 11, OutputTokens: 7, CostStatus: "unknown"}},
		},
	}
}
