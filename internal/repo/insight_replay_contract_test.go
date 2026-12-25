// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
)

func TestSQLiteInsightReplayContract(t *testing.T) {
	testInsightReplayContract(t, openSQLiteContractFixture(t))
}

func TestMySQLInsightReplayContract(t *testing.T) {
	testInsightReplayContract(t, openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_INSIGHT_REPLAY_MYSQL_DSN"))
}

func TestPostgresInsightReplayContract(t *testing.T) {
	testInsightReplayContract(t, openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_INSIGHT_REPLAY_POSTGRES_DSN"))
}

func testInsightReplayContract(t *testing.T, open func() (*Store, error)) {
	t.Helper()
	store, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)

	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	tokenHash := hexSHA256("insight-replay-contract-token")
	source := domain.InsightSource{ID: "replay-contract-source", ProjectID: "replay-contract-project",
		UserMappings: map[string]int64{"external-actor": 31}, CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
	if err := store.CreateInsightSource(source, tokenHash); err != nil {
		t.Fatal(err)
	}
	input := domain.InsightExecution{
		ID: "original", ExternalExecutionID: "external-original", ExternalUserID: "external-actor",
		Type: "workflow_execution", Workflow: domain.InsightWorkflow{ID: "original-flow", Name: "Original flow"},
		StartedAt: now.Add(-time.Minute).In(time.FixedZone("fixture", 19800)), FinishedAt: now,
		Status: "succeeded", Usage: []domain.InsightUsage{{Provider: "fixture", Model: "fixture-model", InputTokens: 5, CostStatus: "unknown"}},
	}
	commit := func(t *testing.T, input domain.InsightExecution, replay bool, want error) {
		t.Helper()
		duplicate, err := store.CommitInsightExecution(ctx, source.ID, tokenHash, input)
		if duplicate != replay || !errors.Is(err, want) {
			t.Fatalf("commit %s = replay %t, error %v; want replay %t, error %v", input.ID, duplicate, err, replay, want)
		}
	}
	commit(t, input, false, nil)
	commit(t, input, true, nil)

	// Replaying the original input must still check the persisted observation,
	// even when its primary key and original request digest did not change.
	rowID := hexSHA256(source.ID + "\x00" + input.ID)
	update := func(t *testing.T, column string, value any) {
		t.Helper()
		if err := store.DB.WithContext(ctx).Model(&insightExecutionRow{}).Where("id = ?", rowID).Update(column, value).Error; err != nil {
			t.Fatal(err)
		}
	}
	changed := input
	changed.Usage = []domain.InsightUsage{{InputTokens: 15, CostStatus: "unknown"}}
	for _, tc := range []struct {
		column          string
		wrong, original any
	}{
		{"execution_key", hexSHA256(source.ID + "\x00other-execution"), hexSHA256(source.ID + "\x00" + input.ExternalExecutionID)},
		{"source_id", "different-source", source.ID},
		{"project_id", "different-project", source.ProjectID},
		{"user_id", int64(32), source.UserMappings[input.ExternalUserID]},
		{"payload", jsonBytes(changed), jsonBytes(input)},
	} {
		t.Run(tc.column, func(t *testing.T) {
			update(t, tc.column, tc.wrong)
			commit(t, input, false, insightstore.ErrConflict)
			update(t, tc.column, tc.original)
			commit(t, input, true, nil)
		})
	}

	// A stale expiry projection must not allow the expired source payload to
	// acknowledge a replay or append another observation.
	expired := source
	expired.ExpiresAt = now.Add(-time.Second)
	if err := store.DB.WithContext(ctx).Model(&insightSourceRow{}).Where("id = ?", source.ID).Update("payload", jsonBytes(expired)).Error; err != nil {
		t.Fatal(err)
	}
	commit(t, input, false, insightstore.ErrNotFound)
	input.ID, input.ExternalExecutionID = "another", "another-execution"
	commit(t, input, false, insightstore.ErrNotFound)
	var rows int64
	if err := store.DB.WithContext(ctx).Model(&insightExecutionRow{}).Where("source_id = ?", source.ID).Count(&rows).Error; err != nil || rows != 1 {
		t.Fatalf("expected the unmodified history of one accepted event, found %d: %v", rows, err)
	}
}
