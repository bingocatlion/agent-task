package httpapi

import (
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestRunDetailAndPublicLiveIncludeAutoAssignFailure(t *testing.T) {
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	h := New(s, engine.New(s, runtime.NewManager(t.TempDir())), tracker.NewService(), "", "")
	now := time.Now().UTC()
	for _, scenario := range []struct {
		name              string
		autoSelectSandbox bool
		executionMode     string
	}{
		{name: "fixed-sandbox"},
		{name: "automatic-sandbox", autoSelectSandbox: true},
		{name: "already-bound", autoSelectSandbox: true, executionMode: domain.ExecutionModeCloud},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			run := domain.Run{
				ID: scenario.name, WorkflowID: "wf", Status: "failed", CreatedAt: now,
				ExecutionContext: domain.TelemetryContext{
					ProjectID: "platform", ExecutionPool: domain.ExecutionPoolProjectAuto, ExecutionMode: scenario.executionMode,
				},
				WorkflowSnapshot: domain.WorkflowDefinition{
					ID: "wf", AutoSelectSandbox: scenario.autoSelectSandbox,
					Nodes: []domain.WorkflowNode{{ID: "work", Type: "script"}},
				},
				Nodes: map[string]*domain.NodeRun{"work": {NodeID: "work", Status: "pending"}},
			}
			var want []domain.RunEvent
			if scenario.autoSelectSandbox {
				selected := domain.RunEvent{ID: "sandbox", RunID: run.ID, Type: domain.RunEventSandboxSelected, Message: "已选择沙箱", Timestamp: now}
				run.Events = append(run.Events, selected)
				want = append(want, selected)
			}
			run.Events = append(run.Events, domain.RunEvent{
				ID: "first-failure", RunID: run.ID, Type: domain.RunEventFailed, Message: "上次自动分配失败", Timestamp: now,
			})
			// Published snapshots may contain more events than the detail history cap.
			for i := range 80 {
				run.Events = append(run.Events, domain.RunEvent{ID: "queued-" + strconv.Itoa(i), RunID: run.ID, Type: "run.queued", Timestamp: now})
			}
			failed := domain.RunEvent{
				ID: "latest-failure", RunID: run.ID, Type: domain.RunEventFailed, Timestamp: now,
				Message: "兼容的项目执行机器已离线超过 2 分钟，请启动执行机器后重试",
			}
			run.Events = append(run.Events, failed)
			if scenario.executionMode == "" {
				want = append(want, failed)
			}
			if err := s.PutRun(run); err != nil {
				t.Fatal(err)
			}

			detail := requestEmptyJSON[domain.Run](t, h, http.MethodGet, "/api/runs/"+run.ID, http.StatusOK)
			if !slices.Equal(detail.Events, want) {
				t.Fatalf("GET events = %+v, want %+v", detail.Events, want)
			}
			stream, ok := s.RunStreamView(run.ID)
			if !ok {
				t.Fatal("run stream view is unavailable")
			}
			if live := publicLiveRun(stream); !slices.Equal(live.Events, want) {
				t.Fatalf("initial SSE events = %+v, want %+v", live.Events, want)
			}
			full, ok := s.RunState(run.ID)
			if !ok {
				t.Fatal("full run state is unavailable")
			}
			if live := publicLiveRun(full); !slices.Equal(live.Events, want) {
				t.Fatalf("published SSE events = %+v, want %+v", live.Events, want)
			}
		})
	}
}

func TestRunDetailDistinguishesMissingFromUnavailable(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "run-detail-failure-fixture")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	store := cvAStore(t)
	owner := domain.User{ID: 8711, StaffID: 8711, LoginName: "run-detail-owner"}
	outsider := domain.User{ID: 8712, StaffID: 8712, LoginName: "run-detail-outsider"}
	const projectID = "run-detail-fixture"
	const runID = "existing-run-detail"
	for _, user := range []domain.User{owner, outsider} {
		if err := store.PutUser(user); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.PutProject(domain.Project{ID: projectID, Name: "Run detail fixture", OwnerID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutRun(domain.Run{ID: runID, Status: "succeeded", ExecutionContext: domain.TelemetryContext{
		ProjectID: projectID, ResponsibleUserID: owner.ID,
	}}); err != nil {
		t.Fatal(err)
	}
	router := New(store, engine.New(store, runtime.NewManager(t.TempDir())), tracker.NewService(), "", "")
	path := "/api/runs/" + runID
	loaded := requestJSONAuthed[domain.Run](t, router, owner, http.MethodGet, path, nil, http.StatusOK)
	if loaded.ID != runID {
		t.Fatalf("detail selected %q", loaded.ID)
	}

	if err := store.DB.Exec("ALTER TABLE run_events RENAME TO run_events_fixture_unavailable").Error; err != nil {
		t.Fatal(err)
	}
	requestJSONAuthed[map[string]string](t, router, owner, http.MethodGet, "/api/runs/missing-run-detail", nil, http.StatusNotFound)
	requestJSONAuthed[map[string]string](t, router, outsider, http.MethodGet, path, nil, http.StatusForbidden)
	detailFailure := requestJSONAuthed[map[string]string](t, router, owner, http.MethodGet, path, nil, http.StatusServiceUnavailable)
	if detailFailure["code"] != "run_detail_unavailable" {
		t.Fatalf("failed detail read returned %+v", detailFailure)
	}
	if err := store.DB.Exec("ALTER TABLE run_events_fixture_unavailable RENAME TO run_events").Error; err != nil {
		t.Fatal(err)
	}
	requestJSONAuthed[domain.Run](t, router, owner, http.MethodGet, path, nil, http.StatusOK)
}
