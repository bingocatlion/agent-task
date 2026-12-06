// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
)

func TestSQLiteAutomaticRunnerReservationRecoversItsOriginalDispatch(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "runner.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{})
		check(err)
		t.Cleanup(func() { check(store.Close()) })
		return store
	}
	writer, peer := open(), open()
	check(writer.Init(ctx))
	const project = "auto-receipt"
	owner := Actor{ID: "owner", Owner: true}
	_, err := writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	tasks, err := writer.CreateTasks(ctx, owner, CreateTasksInput{Project: project, RequestID: "seed-automatic", Tasks: []BatchTaskDraft{
		{Ref: "lead", TaskDraft: TaskDraft{Title: "First scheduled task"}},
		{Ref: "next", TaskDraft: TaskDraft{Title: "Keep queued"}},
	}})
	check(err)
	if len(tasks.Tasks) != 2 {
		t.Fatalf("expected two fixture tasks: %+v", tasks)
	}
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Scheduler", Scope: "write"})
	check(err)
	binding, err := writer.PutDispatchBinding(ctx, owner, DispatchBinding{Project: project, BaseURL: "http://127.0.0.1:7412",
		PlatformProject: "workflows", WorkflowID: "build", RunnerID: "runner-one", Enabled: true})
	check(err)
	_, err = writer.PutAutoDispatchPolicy(ctx, owner, AutoDispatchPolicy{Project: project, BindingID: binding.ID, AgentID: agent.ID, Enabled: true})
	check(err)
	jobs, err := writer.AutomaticDispatchWork(ctx)
	check(err)
	if len(jobs) != 1 || jobs[0].Input.Project != project {
		t.Fatalf("expected one automatic Runner job: %+v", jobs)
	}
	job := jobs[0]
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	connector := &commitFaultConnector{dsn: dsn.String(), cancel: func() {}}
	faultDB := sql.OpenDB(connector)
	t.Cleanup(func() { check(faultDB.Close()) })
	broken := *writer
	broken.db = faultDB
	uncertain, err := broken.ReserveAutomaticDispatch(ctx, job)
	if uncertain != nil || PublicFault(err).Code != "COMMIT_UNKNOWN" {
		t.Fatalf("uncommitted automatic reservation returned a dispatch: %+v (%v)", uncertain, err)
	}
	before, err := peer.GetTask(ctx, owner, project, tasks.Tasks[0].Task.ID)
	check(err)
	if before.Attempt != 0 || before.Status != "todo" {
		t.Fatalf("uncommitted automatic reservation changed the task: %+v", before)
	}
	connector.commitData, connector.cancel = true, func() {}
	reserved, err := broken.ReserveAutomaticDispatch(ctx, job)
	if err != nil || reserved == nil || !reserved.Automatic || reserved.Start || reserved.TaskID != tasks.Tasks[0].Task.ID || !reserved.KeyedCreation() {
		t.Fatalf("could not recover the original automatic reservation without a second start: %+v (%v)", reserved, err)
	}
	outbox := RunnerDispatchRef{Project: project, RequestID: job.Input.RequestID}
	work, err := peer.ClaimRunnerDispatch(ctx, binding.BaseURL, outbox)
	if err != nil || work.ClaimID == "" || !work.CanAdvance || work.Dispatch.Key != reserved.Key {
		t.Fatalf("peer did not claim the original outbox: %+v (%v)", work, err)
	}
	another := job
	another.Input.RequestID = "different-auto-request"
	duplicate, err := peer.ReserveAutomaticDispatch(ctx, another)
	if err != nil || duplicate != nil {
		t.Fatalf("a second scheduler acquired another task: %+v (%v)", duplicate, err)
	}
	after, err := peer.GetTask(ctx, owner, project, tasks.Tasks[1].Task.ID)
	check(err)
	if after.Attempt != 0 || after.Status != "todo" {
		t.Fatalf("the original reservation consumed the second task: %+v", after)
	}
	t.Log("SQLite recovered the original automatic Runner reservation after losing the commit reply")
}
