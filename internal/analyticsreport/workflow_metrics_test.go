// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import (
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestWorkflowMetricsHistoryAndTiming(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	a := NewWorkflowAccumulator([]domain.WorkflowDefinition{{ID: "unused"}}, now)
	start := now.Add(-time.Hour)
	for _, id := range []string{"c", "e", "b", "g", "f", "d", "a"} {
		run := domain.Run{ID: id, WorkflowID: "retired", CreatedAt: start, UpdatedAt: now, Status: "running"}
		switch id {
		case "g":
			run.Status = "succeeded"
			run.Nodes = map[string]*domain.NodeRun{"gate": {Status: "succeeded", Attempt: 2, ReworkCount: 1, StartedAt: start.Add(time.Second), FinishedAt: start.Add(3 * time.Second)}}
		case "a":
			run.UpdatedAt = now.Add(-5 * time.Minute)
		case "b":
			run.Status = "waiting"
			run.Nodes = map[string]*domain.NodeRun{"gate": {Status: "waiting_approval"}}
		}
		a.Add(run)
	}
	rows := a.Metrics()
	if len(rows) != 2 || rows[1].WorkflowID != "unused" || rows[1].LastRunAt != nil {
		t.Fatalf("catalog: %+v", rows)
	}
	m := rows[0]
	if m.TotalRuns != 7 || m.ActiveRuns != 4 || m.WaitingRuns != 1 || m.ReworkedRuns != 1 || m.AverageDuration != 3000 || m.LastRunStatus != "succeeded" || len(m.RecentRuns) != 5 || len(m.NodeMetrics) != 1 {
		t.Fatalf("history: %+v", m)
	}
	for i, id := range []string{"g", "f", "e", "d", "c"} {
		if m.RecentRuns[i].ID != id {
			t.Fatalf("recent: %+v", m.RecentRuns)
		}
	}
	if n := m.NodeMetrics[0]; n.Waiting != 1 || n.Executions != 2 || n.Reworks != 1 || n.AverageDuration != 2000 || n.Name != "gate" {
		t.Fatalf("gate: %+v", n)
	}
}
