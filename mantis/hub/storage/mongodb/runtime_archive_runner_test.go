// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestMongoRuntimeArchiveProjectsSettledRunnerState(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	project := projectID{Tenant: tenant, Project: "build"}
	binding := storage.DispatchBinding{ID: "target", Project: project.Project, BaseURL: "https://fixture.invalid",
		PlatformProject: "isolated", WorkflowID: "verify", RunnerID: "worker", Enabled: true, Version: 1}
	fixture[runnerBindingCollection] = []any{runnerBinding{ID: runnerBindingID{Scope: project, Binding: binding.ID}, Value: binding}}
	state := fixture[projectCollection][0].(projectState)
	state.RunnerPolicy = &runnerAutoPolicy{Value: storage.AutoDispatchPolicy{Project: project.Project, BindingID: binding.ID,
		BindingVersion: binding.Version, AgentID: "builder", Enabled: false}, Version: 2, Platform: binding.BaseURL}
	fixture[projectCollection][0] = state
	task := fixture[taskCollection][0].(taskDocument)
	task.Value.Status, task.Value.Revision, task.Submission, task.RunnerRetry = "blocked", 0, nil, true
	task.Value.Notes = []storage.RuntimeNote{{ID: 3, Kind: "runner_result", Body: "Fixture failed", Author: "builder", Created: state.LeaseClock}}
	fixture[taskCollection][0] = task
	ref := storage.RunnerDispatchRef{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: project.Project}, RequestID: "original-dispatch"}
	dispatch := storage.Dispatch{TaskID: task.ID.Task, Attempt: 1, Status: "failed", Title: task.Value.Title, Key: storage.KeyedDispatchPrefix + strings.Repeat("c", 64),
		Target: &binding, RunID: "original-run"}
	dispatch.Input = storage.RunnerDispatchInput(ref, dispatch.TaskID, dispatch.Attempt, dispatch.Title)
	dispatch.InputDigest = digestCredential(dispatch.Input)
	original := runnerDispatch{ID: runnerRefID(ref), Value: dispatch, Agent: "builder", CredentialDigest: strings.Repeat("a", 64),
		Fingerprint: strings.Repeat("b", 64), Generation: 1, Evidence: "Fixture failed", ResultDigest: digestCredential("Fixture failed")}
	fixture[runnerDispatchCollection] = []any{original}
	data := encodeRuntimeArchive(t, fixture)
	image, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
	if err != nil {
		t.Fatal(err)
	}
	if image.Unmapped[runnerBindingCollection] != 0 || image.Unmapped[runnerDispatchCollection] != 0 ||
		image.Unmapped["projects.runner_policy"] != 0 || image.Unmapped["tasks.runner"] != 0 {
		t.Fatalf("the settled dispatch and retry state must migrate, got deferred %v", image.Unmapped)
	}
	runner := image.CutoverProjection(state.LeaseClock, nil).Runner
	if len(runner.Bindings) != 1 || len(runner.Policies) != 1 || len(runner.Dispatches) != 1 || runner.RetryTasks != 1 ||
		runner.Bindings[0] != binding || runner.Policies[0].Version != 2 || runner.Policies[0].Enabled ||
		runner.Dispatches[0].RunnerDispatchRef != ref || runner.Dispatches[0].InputDigest != dispatch.InputDigest ||
		runner.Dispatches[0].RunID != dispatch.RunID || runner.Dispatches[0].LeaseGeneration != 1 {
		t.Fatal("projection must carry the original disabled policy, request, run, immutable input and retry state")
	}
	if runner.Dispatches[0].ResultEvidenceSHA256 != original.ResultDigest {
		t.Fatalf("projection dropped Runner evidence digest: got %q", runner.Dispatches[0].ResultEvidenceSHA256)
	}
	t.Run("retain the original response and reject a different attempt", func(t *testing.T) {
		stored := original
		response := original.Value
		response.ReleasePending = true
		body, err := json.Marshal(response)
		if err != nil {
			t.Fatal(err)
		}
		stored.TerminalResponse = body
		fixture[runnerDispatchCollection][0] = stored
		defer func() { fixture[runnerDispatchCollection][0] = original }()
		data := encodeRuntimeArchive(t, fixture)
		image, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
		if err != nil || len(image.Runner.Dispatches) != 1 ||
			!bytes.Equal(image.Runner.Dispatches[0].TerminalResponse, stored.TerminalResponse) || image.Runner.Dispatches[0].ReleasePending {
			t.Fatalf("projection did not preserve the original response separately from the released dispatch: %v", err)
		}
		response.Attempt++
		stored.TerminalResponse, err = json.Marshal(response)
		if err != nil {
			t.Fatal(err)
		}
		fixture[runnerDispatchCollection][0] = stored
		data = encodeRuntimeArchive(t, fixture)
		_, _, _, err = ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
		if err == nil || !strings.Contains(err.Error(), "invalid Runner dispatch or immutable input") {
			t.Fatalf("preflight must reject a response for another attempt: %v", err)
		}
	})

	t.Run("reject an evidence digest inconsistent with the verified result", func(t *testing.T) {
		changed := original
		changed.ResultDigest = digestCredential("Different evidence")
		fixture[runnerDispatchCollection][0] = changed
		defer func() { fixture[runnerDispatchCollection][0] = original }()
		data := encodeRuntimeArchive(t, fixture)
		_, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
		if err == nil || !strings.Contains(err.Error(), "invalid Runner dispatch or immutable input") {
			t.Fatalf("preflight must reject an inconsistent result digest, got %v", err)
		}
	})

	t.Run("legacy Runner history carries no fabricated digest", func(t *testing.T) {
		legacy := original
		legacy.ResultDigest = ""
		fixture[runnerDispatchCollection][0] = legacy
		defer func() { fixture[runnerDispatchCollection][0] = original }()
		data := encodeRuntimeArchive(t, fixture)
		image, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
		if err != nil || len(image.Runner.Dispatches) != 1 || image.Runner.Dispatches[0].ResultEvidenceSHA256 != "" {
			t.Fatalf("legacy result unexpectedly changed during projection: %v", err)
		}
	})

	t.Run("reject changed pinned input", func(t *testing.T) {
		changed := fixture[runnerDispatchCollection][0].(runnerDispatch)
		changed.Value.Input += " changed"
		changed.Value.InputDigest = digestCredential(changed.Value.Input)
		fixture[runnerDispatchCollection][0] = changed
		data := encodeRuntimeArchive(t, fixture)
		_, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
		if err == nil || !strings.Contains(err.Error(), "invalid Runner dispatch or immutable input") {
			t.Fatalf("preflight must reject a changed execution input with a matching digest, got %v", err)
		}
		fixture[runnerDispatchCollection][0] = original
	})

	t.Run("report a manually reblocked task without the native retry marker", func(t *testing.T) {
		task.RunnerRetry = false
		fixture[taskCollection][0] = task
		data := encodeRuntimeArchive(t, fixture)
		image, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
		if err != nil || image.Unmapped["tasks.runner_retry_state"] != 1 || image.Runner.RetryTasks != 0 {
			t.Fatalf("preflight must report the mismatched retry rule, got %v, %v", image.Unmapped, err)
		}
	})

	t.Run("carry the verified retry of the attempt before a later manual block", func(t *testing.T) {
		state.EventCursor = 5
		fixture[projectCollection][0] = state
		task.RunnerRetry = false
		fixture[taskCollection][0] = task
		event := func(cursor int64, kind, status, actor string) eventDocument {
			return eventDocument{ID: eventID{Scope: project, Cursor: cursor}, Value: storage.RuntimeProjectEvent{
				Cursor: cursor, TaskID: task.ID.Task, Actor: actor, Kind: kind, Status: status, At: state.LeaseClock}}
		}
		fixture[eventCollection][1] = event(1, "task_claimed", "doing", "builder")
		fixture[eventCollection] = append(fixture[eventCollection],
			event(4, "dispatch_retry_enabled", "todo", "owner"), event(5, "task_updated", "blocked", "owner"))
		data := encodeRuntimeArchive(t, fixture)
		image, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
		if err != nil || image.Unmapped["tasks.runner_retry_state"] != 0 || image.Runner.RetryTasks != 0 {
			t.Fatalf("a later manual block must preserve the verified retry of this Runner attempt, got %v, %v", image.Unmapped, err)
		}
	})
}
