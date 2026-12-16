// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"fmt"
	"testing"
	"time"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoWorkflowMetricsScanFullScopedHistory(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	const (
		project  = "metrics-authorized"
		other    = "metrics-other"
		workflow = "metrics-shared"
	)
	start := time.Now().UTC().Add(-time.Hour)
	makeRun := func(id, project string, index int, tokens int64) domain.Run {
		created := start.Add(time.Duration(index) * time.Second)
		return domain.Run{ID: id, WorkflowID: workflow, Status: "succeeded", CreatedAt: created,
			UpdatedAt:        created.Add(12 * time.Second),
			ExecutionContext: domain.TelemetryContext{ProjectID: project},
			Usage:            domain.TokenUsage{TotalTokens: tokens},
			Nodes: map[string]*domain.NodeRun{"review": {NodeID: "review", Status: "succeeded",
				Attempt: 2, ReworkCount: 1, StartedAt: created.Add(time.Second), FinishedAt: created.Add(3 * time.Second)}}}
	}
	const records = fixedRunListLimit + 3
	for i := range records {
		run := makeRun(fmt.Sprintf("metrics-%04d", i), project, i, 3)
		if err := repo.insertRun(ctx, run, ""); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.insertRun(ctx, makeRun("metrics-foreign", other, records, 23), ""); err != nil {
		t.Fatal(err)
	}
	defs := []domain.WorkflowDefinition{{ID: workflow, Nodes: []domain.WorkflowNode{{ID: "review", Name: "Review"}}}}
	rows, err := repo.FixedWorkflowMetrics(ctx, []string{project, project}, defs)
	if err != nil || len(rows) != 1 {
		t.Fatalf("load project report: count=%d err=%v", len(rows), err)
	}
	got := rows[0]
	if got.TotalRuns != records || got.SucceededRuns != records || got.TotalTokens != 3*records ||
		got.ReworkedRuns != records || got.AverageDuration != 3000 || len(got.RecentRuns) != 5 ||
		got.RecentRuns[0].ID != fmt.Sprintf("metrics-%04d", records-1) {
		t.Fatalf("scoped full history: %+v", got)
	}
	if len(got.NodeMetrics) != 1 || got.NodeMetrics[0].Name != "Review" ||
		got.NodeMetrics[0].Executions != 2*records || got.NodeMetrics[0].AverageDuration != 2000 {
		t.Fatalf("scoped node history: %+v", got.NodeMetrics)
	}
	global, err := repo.FixedWorkflowMetrics(ctx, nil, defs)
	if err != nil || len(global) != 1 || global[0].TotalRuns != records+1 || global[0].TotalTokens != 3*records+23 {
		t.Fatalf("unrestricted metrics: %+v err=%v", global, err)
	}
	empty, err := repo.FixedWorkflowMetrics(ctx, []string{}, defs)
	if err != nil || len(empty) != 1 || empty[0].TotalRuns != 0 || len(empty[0].RecentRuns) != 0 {
		t.Fatalf("empty scope matched history: %+v err=%v", empty, err)
	}
	if _, err := repo.db.Collection(runEntries).DeleteOne(ctx,
		bson.D{{Key: "run_id", Value: "metrics-0000"}, {Key: "kind", Value: nodeEntry}}); err != nil {
		t.Fatal(err)
	}
	if partial, err := repo.FixedWorkflowMetrics(ctx, []string{project}, defs); err == nil || partial != nil {
		t.Fatalf("inconsistent node rows returned history: %+v err=%v", partial, err)
	}
}
