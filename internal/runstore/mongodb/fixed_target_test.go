// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoFixedDispatchTargetPreflightSnapshot(t *testing.T) {
	const project, runnerID = "preflight-project", "preflight-runner"
	const owner, member int64 = 101, 102
	var f mongoFixedTargetFixture
	var armed atomic.Bool
	var aggregates, finds, snapshotStarts, commits atomic.Int64
	offlineResult := make(chan error, 1)
	monitor := &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		if !armed.Load() {
			return
		}
		switch cmd.CommandName {
		case "aggregate":
			if cmd.Command.Lookup("aggregate").StringValue() != runnerRegistryEntries {
				return
			}
			aggregates.Add(1)
			start, _ := cmd.Command.Lookup("startTransaction").BooleanOK()
			concern, _ := cmd.Command.Lookup("readConcern").DocumentOK()
			level, _ := concern.Lookup("level").StringValueOK()
			if start && level == "snapshot" {
				snapshotStarts.Add(1)
			}
		case "find":
			finds.Add(1)
		case "commitTransaction":
			if commits.Add(1) == 1 {
				// Both documents have been read, but the preflight has
				// not yet returned its snapshot to the caller.
				offlineResult <- f.runners.MarkRunnerOffline(runnerID, time.Now())
			}
		}
	}}
	f = newMongoFixedTargetFixture(t, monitor)
	f.project(t, project, owner, domain.ProjectMember{UserID: member, Role: domain.ProjectRoleMember})
	f.runner(t, runnerID, owner, 1)
	f.share(t, runnerID, owner, project)

	armed.Store(true)
	allowedRunner, allowed := f.runners.RunnerForDispatch(f.ctx, runnerID, project, member)
	armed.Store(false)
	select {
	case err := <-offlineResult:
		if err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatal("preflight did not commit its snapshot")
	}
	if aggregates.Load() != 1 || finds.Load() != 0 || snapshotStarts.Load() != 1 || commits.Load() != 1 {
		t.Fatalf("preflight should use one aggregate and one snapshot commit: aggregates=%d finds=%d snapshotStarts=%d commits=%d",
			aggregates.Load(), finds.Load(), snapshotStarts.Load(), commits.Load())
	}
	if !allowed || allowedRunner.ID != runnerID || allowedRunner.Status != domain.RunnerStatusOnline {
		t.Fatalf("preflight did not return the authorized snapshot state: allowed=%t status=%q", allowed, allowedRunner.Status)
	}
	if offline, allowed := f.runners.RunnerForDispatch(f.ctx, runnerID, project, member); !allowed || offline.Status != domain.RunnerStatusOffline {
		t.Fatalf("fresh preflight did not see authorized offline state: allowed=%t status=%q", allowed, offline.Status)
	}
	setArchivedAt := func(at *time.Time) {
		t.Helper()
		if err := f.projects.SetProjectArchived(project, at, owner); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC()
	setArchivedAt(&now)
	if denied, allowed := f.runners.RunnerForDispatch(f.ctx, runnerID, project, member); allowed || denied.ID != "" {
		t.Fatalf("archived project exposed the offline Runner: allowed=%t id=%q", allowed, denied.ID)
	}
	setArchivedAt(nil)
	if offline, allowed := f.runners.RunnerForDispatch(f.ctx, runnerID, project, owner); !allowed || offline.Status != domain.RunnerStatusOffline {
		t.Fatalf("explicit archive null lost the owner's grant: allowed=%t status=%q", allowed, offline.Status)
	}
	f.projectRole(t, project, member, domain.ProjectRoleViewer)
	if denied, allowed := f.runners.RunnerForDispatch(f.ctx, runnerID, project, member); allowed || denied.ID != "" {
		t.Fatalf("demoted member received Runner details: allowed=%t id=%q", allowed, denied.ID)
	}
	f.projectRole(t, project, member, domain.ProjectRoleMember)
	registry := f.runs.db.Collection(runnerRegistryEntries)
	if _, err := registry.UpdateOne(f.ctx, idFilter(runnerID), bson.M{"$set": bson.M{"revoked_at_ns": nil}}); err != nil {
		t.Fatal(err)
	}
	if denied, allowed := f.runners.RunnerForDispatch(f.ctx, runnerID, project, member); allowed || denied.ID != "" {
		t.Fatalf("preflight treated a present revocation field as active: allowed=%t id=%q", allowed, denied.ID)
	}
	if _, err := registry.UpdateOne(f.ctx, idFilter(runnerID), bson.M{"$unset": bson.M{"revoked_at_ns": ""}}); err != nil {
		t.Fatal(err)
	}
	f.share(t, runnerID, owner)
	if denied, allowed := f.runners.RunnerForDispatch(f.ctx, runnerID, project, member); allowed || denied.ID != "" {
		t.Fatalf("revoked share returned a Runner: allowed=%t id=%q", allowed, denied.ID)
	}
	run := fixedTargetRun("preflight-revoked", project, allowedRunner.ID, member)
	if saved, created, err := f.runs.CreateDispatchedRun(f.ctx, run, fixtureDispatch(project, run.ID), FixedTargetSettings{}); created ||
		saved.ID != "" || !errors.Is(err, runstore.ErrRunTargetDenied) {
		t.Fatalf("admission reused an earlier preflight after revocation: id=%q created=%t err=%v", saved.ID, created, err)
	}
	for _, name := range []string{dispatchCommands, dispatchKeys, runSnapshots, admissionGates} {
		requireCount(t, f.ctx, f.runs.db.Collection(name), bson.D{}, 0)
	}
	t.Run("indexes", testMongoDispatchTargetPreflightUsesBothIDIndexes)
}

func testMongoDispatchTargetPreflightUsesBothIDIndexes(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const project, runnerID = "preflight-index-project", "preflight-index-runner"
	const owner int64 = 101
	f.project(t, project, owner)
	f.runner(t, runnerID, owner, 1)
	f.share(t, runnerID, owner, project)
	for _, suffix := range []string{"-a", "-b", "-c"} {
		f.project(t, project+suffix, owner)
		f.runner(t, runnerID+suffix, owner, 1)
	}

	aggregate := bson.D{
		{Key: "aggregate", Value: runnerRegistryEntries},
		{Key: "pipeline", Value: runnerDispatchTargetPipeline(runnerID, project)},
		{Key: "cursor", Value: bson.D{}}, {Key: "hint", Value: "_id_"},
	}
	var explanation struct {
		Stages []struct {
			Cursor *struct {
				ExecutionStats struct {
					TotalKeysExamined int64 `bson:"totalKeysExamined"`
					TotalDocsExamined int64 `bson:"totalDocsExamined"`
				} `bson:"executionStats"`
			} `bson:"$cursor"`
			Lookup            bson.Raw `bson:"$lookup"`
			IndexesUsed       []string `bson:"indexesUsed"`
			CollectionScans   int64    `bson:"collectionScans"`
			TotalDocsExamined int64    `bson:"totalDocsExamined"`
		} `bson:"stages"`
	}
	command := bson.D{{Key: "explain", Value: aggregate}, {Key: "verbosity", Value: "executionStats"}}
	if err := f.runs.db.RunCommand(f.ctx, command).Decode(&explanation); err != nil {
		t.Fatal(err)
	}
	var runnerIndexed, projectIndexed bool
	for _, stage := range explanation.Stages {
		if stage.Cursor != nil {
			stats := stage.Cursor.ExecutionStats
			runnerIndexed = stats.TotalKeysExamined == 1 && stats.TotalDocsExamined == 1
		}
		if len(stage.Lookup) != 0 {
			projectIndexed = slices.Equal(stage.IndexesUsed, []string{"_id_"}) &&
				stage.CollectionScans == 0 && stage.TotalDocsExamined == 1
		}
	}
	if !runnerIndexed || !projectIndexed {
		t.Fatalf("preflight must use bounded _id matching: Runner=%t project=%t", runnerIndexed, projectIndexed)
	}
}

func TestMongoFixedTargetDispatchAuthorizationAndReplay(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const project, private, platform = "dispatch-scope", "dispatch-private", "dispatch-platform"
	const owner, member, viewer = int64(11), int64(22), int64(33)
	f.project(t, project, owner, domain.ProjectMember{UserID: member, Role: domain.ProjectRoleMember},
		domain.ProjectMember{UserID: viewer, Role: domain.ProjectRoleViewer})
	f.runner(t, private, owner, 1)
	f.runner(t, platform, 0, 1)
	settings := FixedTargetSettings{PlatformRunnerIDs: []string{platform}, PlatformRunLimit: 1}

	deny := func(id, target string, user int64, settings FixedTargetSettings, want error) {
		t.Helper()
		run, created, err := f.runs.CreateDispatchedRun(f.ctx, fixedTargetRun(id, project, target, user), fixtureDispatch(project, id), settings)
		if created || run.ID != "" || !errors.Is(err, want) {
			t.Fatalf("dispatch %q returned run=%q created=%v error=%v, want %v", id, run.ID, created, err, want)
		}
	}
	deny("nonmember", private, 123, settings, runstore.ErrRunDispatchForbidden)
	deny("viewer", private, viewer, settings, runstore.ErrRunDispatchForbidden)
	deny("unshared", private, member, settings, runstore.ErrRunTargetDenied)
	deny("unconfigured-platform", platform, member, FixedTargetSettings{}, runstore.ErrRunTargetDenied)
	deny("private-as-platform", private, member, FixedTargetSettings{PlatformRunnerIDs: []string{private}}, runstore.ErrRunTargetDenied)
	wrongMode := fixedTargetRun("unfrozen-execution-mode", project, platform, member)
	wrongMode.ExecutionContext.ExecutionMode = domain.ExecutionModeCloud
	if _, created, err := f.runs.CreateDispatchedRun(f.ctx, wrongMode, fixtureDispatch(project, wrongMode.ID), settings); created || !errors.Is(err, runstore.ErrRunTargetDenied) {
		t.Fatalf("a claimed Runner with cloud-mode execution returned created=%v error=%v", created, err)
	}
	if err := f.runners.MarkRunnerOffline(platform, time.Now()); err != nil {
		t.Fatal(err)
	}
	deny("offline-platform", platform, member, settings, runstore.ErrRunTargetUnavailable)
	for _, name := range []string{dispatchCommands, dispatchKeys, runSnapshots, admissionGates} {
		requireCount(t, f.ctx, f.runs.db.Collection(name), bson.D{}, 0)
	}

	f.share(t, private, owner, project)
	original := f.create(t, "private-original", project, private, member, settings, "running")
	if !original.ConcurrencyExempt || original.AdmissionState != "held" {
		t.Fatal("private dispatch failed to hold its own quota bucket")
	}
	queued := f.create(t, "private-queued", project, private, member, settings, "queued")
	if !queued.ConcurrencyExempt || queued.AdmissionState != "queued" {
		t.Fatal("second private dispatch ignored its persisted Runner quota")
	}
	if err := f.runners.MarkRunnerOffline(private, time.Now()); err != nil {
		t.Fatal(err)
	}
	entry := fixtureDispatch(project, original.ID)
	replay := fixedTargetRun("never-created", project, private, member)
	if saved, created, err := f.runs.CreateDispatchedRun(f.ctx, replay, entry, FixedTargetSettings{}); err != nil || created || saved.ID != original.ID {
		t.Fatalf("same-key replay on offline Runner: run=%q created=%v error=%v", saved.ID, created, err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 2)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(runstore.RunnerAdmissionBucketKey(private), "held"), 1)
	f.projectRole(t, project, member, domain.ProjectRoleViewer)
	if _, created, err := f.runs.CreateDispatchedRun(f.ctx, replay, entry, settings); created || !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("reconciliation using a demoted dispatch identity returned created=%v error=%v", created, err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), idFilter(replay.ID), 0)
}

func TestMongoFixedTargetPromotionSkipsRevokedHeadsAndPreservesActiveLease(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const target = "queue-shared-runner"
	const removedProject, revokedProject, archivedProject, validProject = "removed-caller", "revoked-share", "archived", "valid"
	const owner, member = int64(11), int64(22)
	for _, project := range []string{removedProject, revokedProject, archivedProject, validProject} {
		f.project(t, project, owner, domain.ProjectMember{UserID: member, Role: domain.ProjectRoleMember})
	}
	f.runner(t, target, owner, 1)
	f.share(t, target, owner, removedProject, revokedProject, archivedProject, validProject)
	settings := FixedTargetSettings{}
	active := f.create(t, "active-run-with-sunk-work", revokedProject, target, member, settings, "running")
	removed := f.create(t, "01-removed", removedProject, target, member, settings, "queued")
	revoked := f.create(t, "02-revoked", revokedProject, target, member, settings, "queued")
	archived := f.create(t, "03-archived", archivedProject, target, member, settings, "queued")
	winner := f.create(t, "04-valid", validProject, target, member, settings, "queued")
	const taskID = "leased-before-revocation"
	mustPutMongoRunnerTask(t, f.runners, domain.RunnerTask{
		ID: taskID, RunID: active.ID, RunnerID: target, Provider: "codex", Invocation: mongoRunnerInvocation(active.ID),
	})
	now := time.Now().UTC()
	task := mustClaimMongoRunnerTask(t, f.runners, target, "codex", taskID, now)
	if err := f.runners.StartRunnerTask(taskID, target, task.Attempt, now); err != nil {
		t.Fatal(err)
	}
	mustAppendMongoRunnerEvents(t, f.runners, taskID, target, task.Attempt, now,
		[]domain.RunnerTaskEvent{{Seq: 1, Type: "stdout", Data: "work started before the grant changed", Ts: now}}, 1)

	f.projectRole(t, removedProject, member, "")
	f.share(t, target, owner, removedProject, archivedProject, validProject)
	if err := f.projects.SetProjectArchived(archivedProject, &now, owner); err != nil {
		t.Fatal(err)
	}
	bucket := runstore.RunnerAdmissionBucketKey(target)
	if id, err := f.runs.PromoteQueuedRun(f.ctx, bucket, settings); err != nil || id != "" {
		t.Fatalf("queue advancement while held slot is occupied: id=%q error=%v", id, err)
	}
	for _, run := range []domain.Run{removed, revoked, archived} {
		f.assertRejected(t, run)
	}
	if current, ok := f.runs.RunProgress(active.ID); !ok || current.Status != "running" || current.AdmissionState != "held" ||
		current.OwnerInstanceID != active.OwnerInstanceID || current.Generation != active.Generation || !current.LeaseUntil.Equal(active.LeaseUntil) {
		t.Fatal("revoking queue scope modified an already-admitted run lease")
	}
	if err := f.runners.CompleteRunnerTask(taskID, target, task.Attempt, domain.RunnerTaskSuccess, nil,
		"completed work already in flight", "", nil, nil, now.Add(time.Second)); err != nil {
		t.Fatal("revocation interrupted a previously acquired task lease:", err)
	}
	if complete, ok := f.runners.RunnerTask(taskID); !ok || complete.Status != domain.RunnerTaskSuccess || complete.Attempt != task.Attempt ||
		complete.Result != "completed work already in flight" || len(f.runners.RunnerTaskEvents(taskID)) != 1 {
		t.Fatal("the accepted task attempt or output was lost during revocation")
	}
	f.succeed(t, active)
	if id, err := f.runs.PromoteQueuedRun(f.ctx, bucket, settings); err != nil || id != winner.ID {
		t.Fatalf("authorized FIFO successor did not start: id=%q error=%v", id, err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "held"), 1)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "queued"), 0)
}

func TestMongoFixedTargetPlatformQueuePreservesUnavailableHead(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const first, second, project = "first-platform-runner", "second-platform-runner", "platform-fifo"
	const owner = int64(41)
	f.project(t, project, owner)
	f.runner(t, first, 0, 9)
	f.runner(t, second, 0, 9)
	settings := FixedTargetSettings{PlatformRunnerIDs: []string{first, second}, PlatformRunLimit: 1}
	active := f.create(t, "active-platform", project, second, owner, settings, "running")
	head := f.create(t, "01-queued-on-first", project, first, owner, settings, "queued")
	tail := f.create(t, "02-queued-on-second", project, second, owner, settings, "queued")
	if active.ConcurrencyExempt || head.ConcurrencyExempt || tail.ConcurrencyExempt {
		t.Fatal("platform executions incorrectly used private quotas")
	}
	f.succeed(t, active)
	if err := f.runners.MarkRunnerOffline(first, time.Now()); err != nil {
		t.Fatal(err)
	}
	if id, err := f.runs.PromoteQueuedRun(f.ctx, runstore.PlatformAdmissionBucketKey, settings); err != nil || id != "" {
		t.Fatalf("temporarily unavailable head was bypassed: id=%q error=%v", id, err)
	}
	if current, ok := f.runs.RunProgress(head.ID); !ok || current.Status != "queued" || current.Revision != head.Revision ||
		len(current.Events) != len(head.Events) {
		t.Fatal("temporarily offline Runner caused a terminal queue transition")
	}
	if err := f.runners.DeregisterRunner(first, time.Now()); err != nil {
		t.Fatal(err)
	}
	if id, err := f.runs.PromoteQueuedRun(f.ctx, runstore.PlatformAdmissionBucketKey, settings); err != nil || id != tail.ID {
		t.Fatalf("deregistered platform Runner blocked the next configured target: id=%q error=%v", id, err)
	}
	f.assertRejected(t, head)
}

func TestMongoFixedTargetPromotionRetainsHeadOnAuthorizationReadFailure(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const project, target = "project-read-failure", "runner-read-failure"
	const owner = int64(51)
	f.project(t, project, owner)
	f.runner(t, target, owner, 1)
	f.share(t, target, owner, project)
	settings := FixedTargetSettings{}
	active := f.create(t, "busy-before-read-failure", project, target, owner, settings, "running")
	head := f.create(t, "queued-before-read-failure", project, target, owner, settings, "queued")
	f.succeed(t, active)
	collection := f.runs.db.Collection(projectEntries)
	// A read/decode failure is an operational error, even when MongoDB is
	// reachable. It must preserve the queued command for a later retry.
	if _, err := collection.UpdateOne(f.ctx, idFilter(project), setFields(bson.D{{Key: "members", Value: "unreadable-fixture-roster"}})); err != nil {
		t.Fatal(err)
	}
	bucket := runstore.RunnerAdmissionBucketKey(target)
	if id, err := f.runs.PromoteQueuedRun(f.ctx, bucket, settings); err == nil || id != "" {
		t.Fatalf("authorization read failure was silently classified as a terminal denial: id=%q error=%v", id, err)
	}
	if current, ok := f.runs.RunProgress(head.ID); !ok || current.Status != "queued" || current.Revision != head.Revision ||
		len(current.Events) != len(head.Events) {
		t.Fatal("authorization read failure modified the queued command")
	}
	if _, err := collection.UpdateOne(f.ctx, idFilter(project), setFields(bson.D{{Key: "members", Value: bson.A{}}})); err != nil {
		t.Fatal(err)
	}
	if id, err := f.runs.PromoteQueuedRun(f.ctx, bucket, settings); err != nil || id != head.ID {
		t.Fatalf("queue did not recover after the project projection became readable: id=%q error=%v", id, err)
	}
}

func TestMongoFixedTargetPromotionObservesConcurrentRevocation(t *testing.T) {
	var armed atomic.Bool
	entered, resume := make(chan struct{}), make(chan struct{})
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, command *event.CommandStartedEvent) {
		if command.CommandName != "findAndModify" || command.Command.Lookup("findAndModify").StringValue() != projectEntries || !armed.CompareAndSwap(true, false) {
			return
		}
		close(entered)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}}
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	f := newMongoFixedTargetFixture(t, monitor)
	const project, target = "race-project", "race-runner"
	const owner, member = int64(61), int64(62)
	f.project(t, project, owner, domain.ProjectMember{UserID: member, Role: domain.ProjectRoleMember})
	f.runner(t, target, owner, 1)
	f.share(t, target, owner, project)
	settings := FixedTargetSettings{}
	active := f.create(t, "busy", project, target, owner, settings, "running")
	head := f.create(t, "old-queue-head", project, target, member, settings, "queued")
	f.succeed(t, active)
	bucket := runstore.RunnerAdmissionBucketKey(target)
	type outcome struct {
		id  string
		err error
	}
	done := make(chan outcome, 1)
	armed.Store(true)
	go func() {
		id, err := f.runs.PromoteQueuedRun(f.ctx, bucket, settings)
		done <- outcome{id, err}
	}()
	select {
	case <-entered:
	case result := <-done:
		t.Fatalf("promotion returned before reaching project authority check: %+v", result)
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	f.share(t, target, owner)
	close(resume)
	select {
	case result := <-done:
		if result.id != "" || result.err != nil {
			t.Fatalf("promotion used authority from before the committed revocation: %+v", result)
		}
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	f.assertRejected(t, head)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "held"), 0)
}

type mongoFixedTargetFixture struct {
	ctx      context.Context
	runs     *RunsRepo
	projects *ProjectsRepo
	runners  *RunnersRepo
}

func newMongoFixedTargetFixture(t *testing.T, monitor *event.CommandMonitor) mongoFixedTargetFixture {
	t.Helper()
	ctx, runs := testRepo(t, monitor)
	projects, err := OpenProjectsRepo(ctx, runs.db)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := OpenRunnersRepo(ctx, runs.db)
	if err != nil {
		t.Fatal(err)
	}
	return mongoFixedTargetFixture{ctx: ctx, runs: runs, projects: projects, runners: runners}
}

func (f mongoFixedTargetFixture) project(t *testing.T, id string, owner int64, members ...domain.ProjectMember) {
	t.Helper()
	mustPutMongoProject(t, f.projects, domain.Project{ID: id, OwnerID: owner, Members: members})
}

func (f mongoFixedTargetFixture) projectRole(t *testing.T, id string, user int64, role string) {
	t.Helper()
	project, ok := f.projects.Project(id)
	if !ok {
		t.Fatalf("project %q is missing", id)
	}
	project.Members = slices.DeleteFunc(project.Members, func(member domain.ProjectMember) bool { return member.UserID == user })
	if role != "" {
		project.Members = append(project.Members, domain.ProjectMember{UserID: user, Role: role})
	}
	mustPutMongoProject(t, f.projects, project)
}

func (f mongoFixedTargetFixture) runner(t *testing.T, id string, owner int64, limit int) {
	t.Helper()
	registerMongoTeamRunner(t, f.runners, id, owner, domain.RunnerVersionArtifactTransfer)
	if _, err := f.runners.db.Collection(runnerRegistryEntries).UpdateOne(f.ctx, idFilter(id), setFields(bson.D{{Key: "run_limit", Value: limit}})); err != nil {
		t.Fatal(err)
	}
}

func (f mongoFixedTargetFixture) share(t *testing.T, runner string, owner int64, projects ...string) {
	t.Helper()
	if err := f.runners.SetRunnerSharedProjects(runner, owner, projects); err != nil {
		t.Fatal(err)
	}
}

func fixedTargetRun(id, project, runner string, user int64) domain.Run {
	run := fixtureRun(project, id)
	run.ExecutionContext.ExecutionRunnerID, run.ExecutionContext.ResponsibleUserID = runner, user
	return run
}

func (f mongoFixedTargetFixture) create(t *testing.T, id, project, runner string, user int64, settings FixedTargetSettings, status string) domain.Run {
	t.Helper()
	run, created, err := f.runs.CreateDispatchedRun(f.ctx, fixedTargetRun(id, project, runner, user), fixtureDispatch(project, id), settings)
	if err != nil || !created || run.Status != status {
		t.Fatalf("create %s: created=%v status=%q (want %q) error=%v", id, created, run.Status, status, err)
	}
	return run
}

func (f mongoFixedTargetFixture) succeed(t *testing.T, run domain.Run) {
	t.Helper()
	run.Status = "succeeded"
	if err := f.runs.PutRun(run); err != nil {
		t.Fatal(err)
	}
}

func (f mongoFixedTargetFixture) assertRejected(t *testing.T, before domain.Run) {
	t.Helper()
	current, ok := f.runs.RunProgress(before.ID)
	if !ok || current.Status != "failed" || current.AdmissionState != "unstarted" || current.Revision != before.Revision+1 ||
		current.OwnerInstanceID != "" || !current.LeaseUntil.IsZero() || len(current.Events) != len(before.Events)+1 ||
		current.Events[len(current.Events)-1].Type != domain.RunEventFailed {
		t.Fatalf("queue rejection did not persist once for %s: status=%q admission=%q events=%d", before.ID, current.Status, current.AdmissionState, len(current.Events))
	}
}
