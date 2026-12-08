// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func runtimeReadReplies(policy, channel string) []bson.D {
	return []bson.D{
		findTasksReply(credentialCollection, credentialAuthority{Actor: "agent", Project: "demo", Channel: channel, Policy: policy}),
		findTasksReply(agentCollection, bson.M{"name": "Worker", "active": true}),
		findTasksReply(grantCollection, bson.M{"scope": "write"}),
		findTasksReply(projectCollection, projectState{ID: keyForProject(claimProject), UnblockOn: "done", EventCursor: 7}),
	}
}

func runtimeProjectReadReplies(policy, channel string) []bson.D {
	replies := claimFenceReplies()
	replies[0][1].Value = credentialAuthority{Actor: "agent", Project: "demo", Channel: channel, Policy: policy}
	project := projectState{ID: keyForProject(claimProject), UnblockOn: "done", EventCursor: 7}
	return append(replies[:3:3], findTasksReply(projectCollection, project))
}

func TestMongoRuntimeAuthenticationPreservesScopedChannelAndTaskBoundary(t *testing.T) {
	ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelMCP)
	const bearer = "fixture-worker-scope"
	const policy = `[{"resource":"task","resource_id":"task-a","action":"read","channel":"mcp"}]`
	base := runtimeReadReplies(policy, "mcp")
	ok := mongoWriteAccepted()
	store, commands := mockTaskStore(t, base[:3]...)
	identity, err := store.AuthenticateRuntime(ctx, claimProject.Tenant, bearer)
	if err != nil || identity.ID != "agent" || identity.Scope != "write" || identity.Project != claimProject.Project ||
		identity.CredentialPolicy != policy {
		t.Fatalf("transport failed to resolve the scoped bearer: %+v (%v)", identity, err)
	}
	if len(*commands) != 3 {
		t.Fatalf("authentication should only read the credential, identity and grant, got %d commands", len(*commands))
	}
	match := (*commands)[0].Command.Lookup("filter").Document()
	key := match.Lookup("_id").Document()
	if (*commands)[0].CommandName != "find" || key.Lookup("tenant").StringValue() != claimProject.Tenant ||
		key.Lookup("digest").StringValue() != digestCredential(bearer) || bytes.Contains((*commands)[0].Command, []byte(bearer)) ||
		(*commands)[2].Command.Lookup("find").StringValue() != grantCollection {
		t.Fatal("authentication did not use tenant-scoped read-only authority without exposing the bearer")
	}
	store, commands = mockTaskStore(t, base[0])
	_, err = store.AuthenticateRuntime(storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST), claimProject.Tenant, bearer)
	assertClaimFault(t, err, "FORBIDDEN")
	if len(*commands) != 1 {
		t.Fatal("wrong channel advanced to identity lookup")
	}
	fences := runtimeProjectReadReplies(policy, "mcp")
	store, commands = mockTaskStore(t, fences[0], ok)
	_, err = store.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: claimProject, TaskID: "task-b", Credential: bearer})
	assertClaimFault(t, err, "FORBIDDEN")
	if (*commands)[1].CommandName != "abortTransaction" {
		t.Fatal("an unauthorized task lookup advanced beyond the credential")
	}
	row := claimFixtureRow("task-a", "todo")
	store, _ = mockTaskStore(t, append(fences, findTasksReply(taskCollection, row), findTasksReply(dependencyCollection), ok)...)
	data, err := store.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: claimProject, TaskID: row.ID.Task, Credential: bearer})
	if err != nil || data.ID != row.ID.Task {
		t.Fatalf("authorized scoped task could not be read: %+v (%v)", data, err)
	}
	store, _ = mockTaskStore(t, fences[0], ok)
	taskContext := storage.WithTaskCredentialOperation(ctx, claimProject.Project, row.ID.Task, storage.CredentialTaskRead)
	_, err = store.SnapshotRuntimeProject(taskContext, claimProject, bearer)
	assertClaimFault(t, err, "FORBIDDEN")
	store, commands = mockTaskStore(t, append(base[:2:2], findTasksReply(grantCollection))...)
	_, err = store.AuthenticateRuntime(ctx, claimProject.Tenant, bearer)
	assertClaimFault(t, err, "UNAUTHORIZED")
	if len(*commands) != 3 {
		t.Fatal("inactive grant reached a committed identity")
	}
}

func TestMongoRuntimeProjectsOnlyListsWorkerGrant(t *testing.T) {
	base := runtimeProjectReadReplies("", "both")
	store, commands := mockTaskStore(t, append(base, mongoWriteAccepted())...)
	rows, err := store.RuntimeProjects(t.Context(), claimProject.Tenant, "fixture-worker")
	if err != nil || len(rows) != 1 || rows[0].ID != claimProject.Project {
		t.Fatalf("worker project selection failed: %+v (%v)", rows, err)
	}
	filter := (*commands)[3].Command.Lookup("filter").Document()
	if filter.Lookup("_id.tenant").StringValue() != claimProject.Tenant ||
		filter.Lookup("_id.project").StringValue() != claimProject.Project {
		t.Fatal("worker queried projects outside its current grant")
	}
}

func TestMongoRuntimeSnapshotDerivesDependenciesAtSameCursor(t *testing.T) {
	row := claimFixtureRow("task-a", "todo")
	prior := claimFixtureRow("task-b", "done")
	row.Value.Dependencies = []storage.RuntimeDependency{{ID: prior.ID.Task, Status: "doing", Satisfied: false}}
	edge := dependencyEdge{ID: dependencyID{TaskRef: row.ID, Prerequisite: prior.ID.Task}}
	base := runtimeProjectReadReplies("", "both")
	replies := append(base, findTasksReply(taskCollection, row, prior), findTasksReply(dependencyCollection, edge), mongoWriteAccepted())
	store, commands := mockTaskStore(t, replies...)
	view, err := store.SnapshotRuntimeProject(t.Context(), claimProject, "fixture-worker")
	if err != nil || view.Cursor != 7 || len(view.Tasks) != 2 || len(view.Tasks[0].Dependencies) != 1 ||
		view.Tasks[0].Dependencies[0].Status != "done" || !view.Tasks[0].Dependencies[0].Satisfied {
		t.Fatalf("dependency state did not reflect the task and cursor snapshot: %+v (%v)", view, err)
	}
	first := (*commands)[0].Command
	if first.Lookup("readConcern", "level").StringValue() != "snapshot" {
		t.Fatal("expected a primary snapshot for project detail")
	}
	for i, event := range *commands {
		if i == 6 {
			if event.CommandName != "commitTransaction" {
				t.Fatal("snapshot did not finish after its dependencies")
			}
			continue
		}
		expected := "find"
		if i < 3 {
			expected = "findAndModify"
		}
		if event.CommandName != expected || event.Command.Lookup("txnNumber").AsInt64() != first.Lookup("txnNumber").AsInt64() {
			t.Fatal("authority and project reads did not share the same snapshot")
		}
	}
	bad := edge
	bad.ID.Prerequisite = "missing"
	store, _ = mockTaskStore(t, append(replies[:5:5], findTasksReply(dependencyCollection, bad),
		findTasksReply(taskCollection), mongoWriteAccepted())...)
	out, err := store.SnapshotRuntimeProject(t.Context(), claimProject, "fixture-worker")
	if err == nil || len(out.Tasks) != 0 {
		t.Fatal("a snapshot with missing dependency returned a partial task list")
	}
}

func TestMongoRuntimeResumeUsesPrimaryLeaseClockAndBoundedNotes(t *testing.T) {
	lease, row := leaseFixture()
	for i := range storage.ResumeContextNoteLimit + 10 {
		row.Value.Notes = append(row.Value.Notes, storage.RuntimeNote{ID: int64(i + 1), Kind: "progress"})
	}
	base := append(runtimeProjectReadReplies("", "both"), findTasksReply(taskCollection, row), findTasksReply(dependencyCollection))
	for _, current := range []bool{true, false} {
		active := findTasksReply(taskCollection)
		if current {
			active = findTasksReply(taskCollection, bson.M{"_id": row.ID})
		}
		store, commands := mockTaskStore(t, append(base[:6:6], active, mongoWriteAccepted())...)
		context, held, err := store.ReadRuntimeTaskResume(t.Context(), lease.TaskAccess)
		if err != nil || len(context.Notes) != storage.ResumeContextNoteLimit+1 || held != current ||
			context.Notes[len(context.Notes)-1].ID != int64(len(row.Value.Notes)) {
			t.Fatalf("unexpected resume proof (active %v): %+v (%v)", current, context, err)
		}
		query := (*commands)[6].Command.Lookup("filter").Document()
		clock, _ := query.Lookup("$expr", "$gt").Array().Values()
		if len(clock) != 2 || clock[1].StringValue() != "$$NOW" || query.Lookup("value.holder").StringValue() != "agent" ||
			query.Lookup("_id.task").StringValue() != row.ID.Task {
			t.Fatal("resume eligibility did not check the active worker against the primary clock")
		}
	}
}

func TestMongoRuntimeWhoamiReportsCurrentClaimsWithoutForgingHeartbeat(t *testing.T) {
	_, row := leaseFixture()
	row.Value.Notes = []storage.RuntimeNote{{Kind: "review_reject", Body: "Cover expiry"}, {Kind: "progress", Body: "Updated"}}
	project := projectState{ID: row.ID.Scope, UnblockOn: "done", EventCursor: 7, LeaseClock: claimTime}
	ok := mongoWriteAccepted()
	base := append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, project), ok)
	store, commands := mockTaskStore(t, append(base[:5:5], ok, findTasksReply(taskCollection, row), ok)...)
	me, err := store.ReportRuntimeIdentity(t.Context(), claimProject.Tenant, "fixture-worker", storage.RuntimePresence{Machine: "mac", Model: "fixture"})
	if err != nil || me.Actor.ID != "agent" || len(me.ActiveClaims) != 1 || me.ActiveClaims[0].ReviewFeedback != "Cover expiry" ||
		!me.ActiveClaims[0].LeaseUntil.Equal(claimTime.Add(time.Minute)) {
		t.Fatalf("unexpected identity and live claim reference: %+v (%v)", me, err)
	}
	set := mongoUpdateFields(t, (*commands)[5].Command)
	if set.Lookup("$set", "machine").StringValue() != "mac" || set.Lookup("$max").Type != 0 ||
		mongoUpdateFields(t, (*commands)[4].Command).Lookup("$currentDate", "last_used_at").Boolean() != true {
		t.Fatal("whoami did not record metadata and credential use independently of heartbeats")
	}
}

func TestMongoRuntimeAgentPresenceDistinguishesLeaseAndCredentialState(t *testing.T) {
	base := runtimeProjectReadReplies("", "both")
	project := keyForProject(claimProject)
	grant := func(actor string) presenceGrant {
		return presenceGrant{ID: grantID{Tenant: project.Tenant, Project: project.Project, Actor: actor}, Scope: "write"}
	}
	identity := func(actor, name string, active, recent bool) presenceIdentity {
		return presenceIdentity{ID: agentID{Tenant: project.Tenant, Actor: actor}, Name: name, Active: active, RecentHeartbeat: recent}
	}
	until := claimTime.Add(time.Hour)
	store, commands := mockTaskStore(t, append(base,
		findTasksReply(grantCollection, grant("a"), grant("b"), grant("c"), grant("d")),
		findTasksReply(agentCollection, identity("d", "A", true, false), identity("a", "D", true, true),
			identity("b", "B", true, true), identity("c", "C", true, true)),
		findTasksReply(credentialCollection, presenceCredential{Actor: "a", Active: true, Expires: until},
			presenceCredential{Actor: "b", Active: true, Expires: until}, presenceCredential{Actor: "d", Active: true, Expires: until}),
		findTasksReply(taskCollection, presenceTask{Actor: "a", Task: "task-a"}, presenceTask{Actor: "c", Task: "task-c"}),
		mongoWriteAccepted())...)
	agents, err := store.ListRuntimeAgents(t.Context(), claimProject, "fixture-worker")
	if err != nil || len(agents) != 4 || agents[0].ID != "d" || agents[0].State != "offline" || agents[1].State != "online" ||
		agents[2].State != "disabled" || agents[3].State != "doing" || agents[3].TaskID != "task-a" || !agents[3].Expires.Equal(until) {
		t.Fatalf("unexpected presence directory: %+v (%v)", agents, err)
	}
	for _, index := range []int{6, 7} {
		command := (*commands)[index].Command
		steps, err := command.Lookup("pipeline").Array().Values()
		if err != nil || len(steps) < 3 || (*commands)[index].CommandName != "aggregate" ||
			steps[0].Document().Lookup("$match", "_id.tenant").StringValue() != project.Tenant {
			t.Fatal("presence query lost the tenant before aggregating credentials or leases")
		}
	}
}
