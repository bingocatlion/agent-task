package analyticsreport

import (
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestRequirementPhaseDurations(t *testing.T) {
	start := time.Date(2026, 9, 21, 8, 0, 0, 0, time.UTC)
	finish := func(minutes int) time.Time { return start.Add(time.Duration(minutes) * time.Minute) }
	run := domain.Run{
		WorkflowSnapshot: domain.WorkflowDefinition{
			ID: "requirement-delivery",
			Nodes: []domain.WorkflowNode{
				{ID: "shape", Name: "需求澄清"},
				{ID: "code", Name: "后端研发"},
				{ID: "verify", Name: "测试验证"},
			},
		},
		Nodes: map[string]*domain.NodeRun{
			"shape":  {StartedAt: start, FinishedAt: finish(10)},
			"code":   {StartedAt: start, FinishedAt: finish(35)},
			"verify": {StartedAt: start, FinishedAt: finish(12)},
		},
	}
	clarification, development, testDuration := requirementPhaseDurations(run, domain.WorkflowDefinition{})
	if clarification != int64(10*time.Minute/time.Millisecond) {
		t.Fatalf("clarification=%d", clarification)
	}
	if development != int64(35*time.Minute/time.Millisecond) {
		t.Fatalf("development=%d", development)
	}
	if testDuration != int64(12*time.Minute/time.Millisecond) {
		t.Fatalf("test=%d", testDuration)
	}
}

func TestRequirementPhaseMeasurementsPreferFrozenStage(t *testing.T) {
	start := time.Date(2026, 9, 21, 8, 0, 0, 0, time.UTC)
	run := domain.Run{
		ID: "run-1",
		WorkflowSnapshot: domain.WorkflowDefinition{ID: "delivery", Nodes: []domain.WorkflowNode{
			{ID: "test-named-code", Name: "测试脚本", MetricStage: "development"},
			{ID: "verify", Name: "测试验证", MetricStage: "none"},
			{ID: "opaque", Name: "自定义步骤"},
		}},
		Nodes: map[string]*domain.NodeRun{
			"test-named-code": {StartedAt: start, FinishedAt: start.Add(5 * time.Minute)},
			"verify":          {StartedAt: start, FinishedAt: start.Add(2 * time.Minute)},
			"opaque":          {StartedAt: start, FinishedAt: start.Add(time.Minute)},
		},
	}
	measured := requirementPhaseMeasurements(run, domain.WorkflowDefinition{})
	if measured.development != int64(5*time.Minute/time.Millisecond) || measured.test != 0 {
		t.Fatalf("unexpected durations: %+v", measured)
	}
	if measured.samples.Development != 1 || measured.samples.Testing != 0 || measured.samples.Inferred != 0 || measured.unclassified != 1 {
		t.Fatalf("unexpected coverage: %+v", measured)
	}
	if len(measured.evidence) != 1 || measured.evidence[0].RunID != "run-1" || measured.evidence[0].Source != "explicit" {
		t.Fatalf("unexpected evidence: %+v", measured.evidence)
	}
}

func TestRequirementPhaseMeasurementsMarksLegacyInference(t *testing.T) {
	start := time.Date(2026, 9, 21, 8, 0, 0, 0, time.UTC)
	run := domain.Run{
		ID:               "run-old",
		WorkflowSnapshot: domain.WorkflowDefinition{ID: "old", Nodes: []domain.WorkflowNode{{ID: "test", Name: "测试"}}},
		Nodes:            map[string]*domain.NodeRun{"test": {StartedAt: start, FinishedAt: start.Add(3 * time.Minute)}},
	}
	measured := requirementPhaseMeasurements(run, domain.WorkflowDefinition{})
	if measured.samples.Testing != 1 || measured.samples.Inferred != 1 || measured.evidence[0].Source != "inferred" {
		t.Fatalf("unexpected legacy measurement: %+v", measured)
	}
}

func TestRequirementPhaseMeasurementsSkipsComposedSOPNode(t *testing.T) {
	start := time.Date(2026, 9, 21, 8, 0, 0, 0, time.UTC)
	run := domain.Run{
		WorkflowSnapshot: domain.WorkflowDefinition{ID: "parent", Nodes: []domain.WorkflowNode{{ID: "child", Name: "研发 LOOP", Type: "sop", MetricStage: "development"}}},
		Nodes:            map[string]*domain.NodeRun{"child": {StartedAt: start, FinishedAt: start.Add(time.Hour)}},
	}
	measured := requirementPhaseMeasurements(run, domain.WorkflowDefinition{})
	if measured.development != 0 || measured.samples.Development != 0 || len(measured.evidence) != 0 {
		t.Fatalf("composed LOOP container counted twice: %+v", measured)
	}
}
