// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"path/filepath"
	"slices"
	"testing"
)

func TestSQLiteRunnerPolicyFencePreservesInitialPendingReservationOnUpgrade(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	store, err := Open(filepath.Join(t.TempDir(), "runner.sqlite"), Options{})
	check(err)
	t.Cleanup(func() { check(store.Close()) })
	scripts, err := loadMigrations()
	check(err)
	prior, err := store.applyMigrations(ctx, scripts[:57])
	check(err)
	const project = "legacy-policy"
	owner := Actor{ID: "owner", Owner: true}
	_, err = store.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	_, err = store.CreateTasks(ctx, owner, CreateTasksInput{Project: project, RequestID: "first-task", Tasks: []BatchTaskDraft{
		{Ref: "first", TaskDraft: TaskDraft{Title: "Recover a legacy automatic reservation"}},
	}})
	check(err)
	agent, err := store.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Scheduler", Scope: "write"})
	check(err)
	binding, err := store.PutDispatchBinding(ctx, owner, DispatchBinding{Project: project, BaseURL: "http://127.0.0.1:7412",
		PlatformProject: "workflows", WorkflowID: "build", RunnerID: "runner-one", Enabled: true})
	check(err)
	policy := AutoDispatchPolicy{Project: project, BindingID: binding.ID, AgentID: agent.ID, Enabled: true}
	_, err = store.PutAutoDispatchPolicy(ctx, owner, policy)
	check(err)
	jobs, err := store.AutomaticDispatchWork(ctx)
	check(err)
	if len(jobs) != 1 {
		t.Fatalf("expected a legacy job: %+v", jobs)
	}
	job := jobs[0]
	// SQL 057 stored only the binding, with no policy generation on its outbox row.
	legacy, err := store.reserveDispatch(ctx, job.Actor, job.Input, keyedDispatchPrefix, &job.Target, 0)
	check(err)
	if legacy == nil || !legacy.Automatic {
		t.Fatal("the fixture did not create a legacy automatic reservation")
	}
	upgraded, err := store.applyMigrations(ctx, scripts[:58])
	check(err)
	if upgraded.Version != 58 || len(upgraded.Recorded) != 1 || !slices.Equal(upgraded.History[:57], prior.History) {
		t.Fatalf("migration did not preserve the original ledger: version %d", upgraded.Version)
	}
	current, err := store.Migrate(ctx)
	check(err)
	if current.Version != len(scripts) || !slices.Equal(current.History[:58], upgraded.History) {
		t.Fatalf("later migrations changed the SQL 058 policy ledger: version %d", current.Version)
	}
	ref := RunnerDispatchRef{Project: project, RequestID: job.Input.RequestID}
	work, err := store.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	check(err)
	initial, err := store.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
	check(err)
	if work.ClaimID == "" || !initial || work.Dispatch.Key != legacy.Key {
		t.Fatal("upgrading did not retain the original initial policy and reservation")
	}
	_, err = store.PutAutoDispatchPolicy(ctx, owner, AutoDispatchPolicy{Project: project})
	check(err)
	_, err = store.PutAutoDispatchPolicy(ctx, owner, policy)
	check(err)
	allowed, err := store.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
	check(err)
	if allowed {
		t.Fatal("a replacement policy revived an unversioned legacy reservation")
	}
	t.Log("SQLite SQL 058 preserved the initial legacy reservation and fenced it after policy replacement")
}
