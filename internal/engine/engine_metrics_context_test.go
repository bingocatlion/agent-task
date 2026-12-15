package engine

import (
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

func TestObservationContextCarriesTapdAndFrozenMetricStage(t *testing.T) {
	t.Parallel()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if err := s.PutIssue(domain.Issue{ID: "local-issue", ProjectID: "alpha", Source: "tapd", ExternalRef: &domain.ExternalRef{Source: "tapd", ExternalID: "1001"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutTask(domain.Task{ID: "task-1", IssueID: "local-issue", RunID: "run-1"}); err != nil {
		t.Fatal(err)
	}
	run := domain.Run{
		ID: "run-1", WorkflowID: "delivery",
		WorkflowSnapshot: domain.WorkflowDefinition{Version: 2, Nodes: []domain.WorkflowNode{{ID: "build", MetricStage: "development"}}},
		Nodes:            map[string]*domain.NodeRun{"build": {NodeID: "build", Attempt: 1}},
	}
	ctx := New(s, nil).observationContext(run, "build", run.Nodes["build"], domain.TelemetryEvent{})
	if ctx.TAPDID != "1001" || ctx.MetricStage != "development" || ctx.TaskID != "task-1" || ctx.IssueID != "local-issue" {
		t.Fatalf("unexpected metrics context: %+v", ctx)
	}
}

func TestObservationContextUsesSelectedIssueTaskHistory(t *testing.T) {
	t.Parallel()
	open := func() *repo.Store {
		t.Helper()
		s, err := repo.OpenTest()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		return s
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	primary, selected := open(), open()
	run := domain.Run{
		ID: "shared-run", WorkflowID: "delivery", Status: "running",
		WorkflowSnapshot: domain.WorkflowDefinition{Version: 2, Nodes: []domain.WorkflowNode{{ID: "build", MetricStage: "development"}}},
		Nodes:            map[string]*domain.NodeRun{"build": {NodeID: "build", Status: "running", Attempt: 2, SandboxID: "sandbox"}},
	}
	seed := func(store *repo.Store, project, taskID, tapdID string) {
		t.Helper()
		must(store.PutRun(run))
		must(store.PutIssue(domain.Issue{ID: "shared-issue", ProjectID: project, Source: "tapd",
			ExternalRef: &domain.ExternalRef{Source: "tapd", ExternalID: tapdID}}))
		must(store.PutTask(domain.Task{ID: taskID, IssueID: "shared-issue", RunID: run.ID}))
	}
	seed(primary, "other", "unrelated", "1001")
	seed(selected, "selected", "selected-task", "2002")
	e := NewWithExecutionRuntime(primary, nil, nil, nil, ExecutionConfiguration{},
		ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Timeline: selected.RunsRepo})
	event := domain.TelemetryEvent{ID: "test-observation", Name: "process.stdout", Category: "process", Message: "ok",
		NodeID: "build", SessionID: "session", ParentID: "parent", Source: domain.TelemetrySource{Layer: "executor", Adapter: "test"}}
	must(e.IngestWorkerEnvelope(run.ID, domain.WorkerEnvelope{
		SpecVersion: domain.ObservabilitySpecVersion, Type: "observation", Observation: &event,
	}))
	stored, ok := selected.Run(run.ID)
	if !ok || len(stored.Telemetry) != 1 || len(stored.Logs) != 1 {
		t.Fatalf("selected timeline missing observation or log: %d / %d", len(stored.Telemetry), len(stored.Logs))
	}
	for _, got := range []domain.TelemetryContext{stored.Telemetry[0].Context, stored.Logs[0].Context} {
		if got.ProjectID != "selected" || got.IssueID != "shared-issue" || got.TaskID != "selected-task" || got.TAPDID != "2002" ||
			got.WorkflowVersion != 2 || got.MetricStage != "development" || got.Attempt != 2 || got.SandboxID != "sandbox" ||
			got.SpanID != "shared-run:build:2" || got.SessionID != "session" || got.ParentSpanID != "parent" {
			t.Fatalf("wrong selected observation: %+v", got)
		}
	}
	if original, ok := primary.Run(run.ID); !ok || len(original.Telemetry) != 0 || len(original.Logs) != 0 {
		t.Fatal("observation leaked to primary timeline")
	}

	// An explicit catalog wins even when the lifecycle remains on primary.
	e = NewWithExecutionConfiguration(primary, nil, nil, nil, ExecutionConfiguration{Issues: selected.IssuesRepo})
	observe := func() domain.TelemetryContext {
		return e.observationContext(run, "build", run.Nodes["build"], event)
	}
	if got := observe(); got.TaskID != "selected-task" || got.ProjectID != "selected" || got.TAPDID != "2002" {
		t.Fatalf("ignored explicit Issue catalog: %+v", got)
	}
	for _, frozen := range []domain.TelemetryContext{
		{ProjectID: "other"},
		{ProjectID: "other", IssueID: "shared-issue", TaskID: "old-task", TAPDID: "frozen"},
		{ProjectID: "selected", IssueID: "another-issue"},
		{ProjectID: "selected", TaskID: "another-task"},
	} {
		run.ExecutionContext = frozen
		got := observe()
		if got.ProjectID != frozen.ProjectID || got.IssueID != frozen.IssueID || got.TaskID != frozen.TaskID || got.TAPDID != frozen.TAPDID {
			t.Fatalf("overwrote frozen scope %+v with %+v", frozen, got)
		}
	}
	run.ExecutionContext = domain.TelemetryContext{}
	run.Kind = domain.RunKindWorkspace
	if got := observe(); got.ProjectID != "" || got.TaskID != "" || got.IssueID != "" || got.TAPDID != "" {
		t.Fatalf("personal workspace inherited project history: %+v", got)
	}
	run.Kind = ""
	run.WorkflowSnapshot.ProjectID = "other"
	if got := observe(); got.TaskID != "" || got.ProjectID != "" || got.IssueID != "" || got.TAPDID != "" {
		t.Fatalf("cross-project history attached through workflow: %+v", got)
	}
	run.WorkflowSnapshot.Shared = true
	if got := observe(); got.ProjectID != "selected" || got.TaskID != "selected-task" {
		t.Fatalf("shared workflow owner replaced legacy Issue scope: %+v", got)
	}
	run.WorkflowSnapshot.ProjectID = ""
	run.ID = "only-in-primary"
	must(primary.PutTask(domain.Task{ID: "primary-only", RunID: run.ID, IssueID: "shared-issue"}))
	if got := observe(); got.TaskID != "" || got.ProjectID != "" || got.IssueID != "" || got.TAPDID != "" {
		t.Fatalf("missing selected task fell back to primary: %+v", got)
	}
	run.ExecutionContext = domain.TelemetryContext{ProjectID: "selected", IssueID: "shared-issue", TaskID: "pinned"}
	if got := observe(); got.TaskID != "pinned" || got.TAPDID != "2002" {
		t.Fatalf("did not resolve frozen issue from the selected catalog: %+v", got)
	}
}
