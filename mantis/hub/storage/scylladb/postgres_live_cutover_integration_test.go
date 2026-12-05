//go:build postgres_integration && scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/postgres"
)

func TestLiveScyllaPostgresTransfersFrozenTenant(t *testing.T) {
	ctx := t.Context()
	backend, source, peer := liveRuntimeRaceStores(t)
	query, target := postgresStageFixtureWithOptions(t, "MANTIS_POSTGRES_SCYLLA_LIVE_TEST_DSN", postgres.Options{
		InstanceID: "scylla-live-cutover", GraphBlobDir: filepath.Join(t.TempDir(), "graphs"),
	})
	project, neighbour := setupRuntimeFixture(t, source)
	repository := linkTestRepository(t, source, project)
	workBranch := storage.RepositoryBranch{Name: "feature/verify", Commit: strings.Repeat("b", 40)}
	inventory, err := source.PublishRuntimeBranchInventory(ctx, repository, testOwnerBearer, 0, "main",
		[]storage.RepositoryBranch{{Name: "main", Commit: strings.Repeat("a", 40)}, workBranch})
	if err != nil {
		t.Fatal(err)
	}
	policy, err := source.ReplaceRuntimeRefPolicy(ctx, repository, testOwnerBearer,
		storage.RuntimeRefPolicy{Mode: "restricted", Grants: map[string][]string{"agent": {workBranch.Name}}})
	if err != nil {
		t.Fatal(err)
	}
	graphInput := graphTestInput(repository)
	defaultBuild, err := source.PrepareRuntimeGraph(ctx, repository, testOwnerBearer, graphInput)
	if err != nil {
		t.Fatal(err)
	}
	graphInput.Branch, graphInput.RequestID = workBranch.Name, "scylla-graph-prepare"
	featureBuild, err := source.PrepareRuntimeGraph(ctx, repository, testOwnerBearer, graphInput)
	if err != nil {
		t.Fatal(err)
	}
	originalFeatureBuild := featureBuild
	failure := storage.GraphBuildFailure{Code: "indexer_failed", RequestID: "scylla-graph-failure"}
	featureBuild, err = source.FailRuntimeGraph(ctx, repository, testOwnerBearer, featureBuild.ID, failure)
	if err != nil || featureBuild.State != "failed" {
		t.Fatalf("record failed feature graph build: %v", err)
	}
	task := createLeaseTask(t, source, project)
	title := "Build on the activated target"
	edit := storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer},
		ExpectedVersion: task.Version, RequestID: "original-edit", InputSHA256: strings.Repeat("d", 64)}, Title: &title}
	cursor := liveProjectCursor(t, peer, project)
	backend.interruptResult = loseLiveRuntimeReply(t, peer, neighbour, "after-edit")
	edited, err := source.UpdateRuntimeTask(ctx, edit)
	if err != nil || backend.interruptResult != nil || edited.Title != title || edited.Version != task.Version+1 ||
		liveProjectCursor(t, peer, project) != cursor+1 {
		t.Fatalf("native edit lost its result or duplicated its event: %v", err)
	}
	claim := storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, RequestID: "original-claim", Credential: testAgentBearer}
	lease, err := source.Claim(ctx, claim)
	if err != nil || lease == nil {
		t.Fatalf("original task lease: %v", err)
	}
	heartbeat := storage.RuntimeTaskHeartbeat{TaskHeartbeat: storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{
		TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer},
		ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration}, Progress: "Frozen build"},
		RequestID: "original-progress", InputSHA256: strings.Repeat("a", 64)}
	original, err := source.HeartbeatRuntimeTask(ctx, heartbeat)
	if err != nil {
		t.Fatal(err)
	}
	note, noted, release, released := writeLiveLifecycleCommands(t, source, peer, backend, project, neighbour, heartbeat.ActiveTaskLease)
	plan := checklistImport(t, project, "cutover-dependencies", "- [ ] 1.1 Prepare\n- [ ] 1.2 Verify\n", true)
	planTasks, err := source.ImportRuntimePlan(ctx, plan)
	if err != nil || len(planTasks) != 2 {
		t.Fatalf("import checklist dependency fixture: %v", err)
	}
	dependency := storage.RuntimeTaskDependencyEdit{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: project, TaskID: planTasks[1].ID, Credential: testAgentBearer},
		ExpectedVersion: planTasks[1].Version, RequestID: "disable-original-edge", InputSHA256: strings.Repeat("e", 64)},
		PrerequisiteID: planTasks[0].ID}
	disabled, err := source.EditRuntimeTaskDependency(ctx, dependency)
	if err != nil || len(disabled.Dependencies) != 0 || disabled.Version != planTasks[1].Version+1 {
		t.Fatalf("disable source checklist prerequisite: %v", err)
	}
	reorder := storage.RuntimeTaskReorder{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess: dependency.TaskAccess, ExpectedVersion: disabled.Version,
		RequestID: "original-reorder", InputSHA256: strings.Repeat("f", 64)},
		AnchorID: planTasks[0].ID, ExpectedAnchorVersion: planTasks[0].Version, Side: "before"}
	cursor = liveProjectCursor(t, peer, project)
	backend.interruptResult = loseLiveRuntimeReply(t, peer, neighbour, "after-reorder")
	reordered, err := source.ReorderRuntimeTask(ctx, reorder)
	if err != nil || backend.interruptResult != nil || reordered.Version != disabled.Version+1 ||
		liveProjectCursor(t, peer, project) != cursor+1 {
		t.Fatalf("native reorder lost its result or duplicated its event: %v", err)
	}
	witnesses, err := peer.ListTenantPublications(ctx, project.Tenant)
	if err != nil || len(witnesses) != 4 {
		t.Fatalf("expected edit, note, release and reorder to retain their recovery pins: %v", err)
	}
	for _, witness := range witnesses {
		if _, err := peer.RecoverTenantPublication(ctx, witness.Pin); err != nil {
			t.Fatalf("recover publication before freezing: %v", err)
		}
	}
	fence, err := source.BeginTenantWriteFreeze(ctx, project.Tenant, "native-cutover")
	if err != nil {
		t.Fatal(err)
	}
	// Reopen a native session and recover the freeze from the persisted protection record.
	reopened, err := OpenTenants(ctx, backend.config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reopened.Close)
	persisted, err := reopened.CurrentTenantWriteFreeze(ctx, project.Tenant)
	if err != nil || persisted == nil || *persisted != fence {
		t.Fatalf("native freeze could not be recovered from another session: %v", err)
	}
	write := taskBatch(project, testAgentBearer, "after-transfer")
	if _, err := peer.CreateRuntimeTasks(ctx, write); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("source accepted a write while frozen: %v", err)
	}
	archive, err := reopened.ExportFrozenTenantArchive(ctx, *persisted)
	if err != nil || len(archive.Nodes) < 2 {
		t.Fatalf("could not export the reachable native graph: %v", err)
	}
	mutilated := archive
	mutilated.Nodes = slices.DeleteFunc(slices.Clone(archive.Nodes), func(node TenantArchiveNode) bool { return node.Ref == archive.Root })
	if _, err := ProjectRuntimeArchive(ctx, mutilated); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("archive validation accepted a missing root: %v", err)
	}
	image, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := target.StageScyllaCutover(ctx, fence.ID, image)
	if err != nil || stage.Phase != "staged" || len(stage.Deferred) != 0 || stage.Copied["graph_build_receipts"] != 2 {
		t.Fatalf("the true PostgreSQL target did not stage all native records: %v", err)
	}
	if _, err := target.CreateRuntimeTasks(ctx, write); err == nil {
		t.Fatal("target accepted a new write before the source seal")
	}
	coords, err := target.SealableScyllaCutover(ctx, project.Tenant, fence.ID, stage.TargetID, testOwnerBearer)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := reopened.SealTenantCutover(ctx, fence, coords)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.EndTenantWriteFreeze(ctx, fence); !errors.Is(err, ErrTenantSourceSealed) {
		t.Fatalf("old freeze handle could thaw the sealed source: %v", err)
	}
	if _, err := source.CreateRuntimeTasks(ctx, write); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("the sealed source accepted a new write: %v", err)
	}
	if _, err := target.ActivateScyllaCutover(ctx, proof, testOwnerBearer); err != nil {
		t.Fatal(err)
	}
	ownerInventory, err := target.ReadRuntimeBranchInventory(ctx, repository, testOwnerBearer)
	assertSourceReplay(t, "live cutover branch inventory", ownerInventory, inventory, err)
	ownerPolicy, err := target.ReadRuntimeRefPolicy(ctx, repository, testOwnerBearer)
	assertSourceReplay(t, "live cutover branch policy", ownerPolicy, policy, err)
	agentInventory, err := target.ReadRuntimeBranchInventory(ctx, repository, testAgentBearer)
	if err != nil || agentInventory.DefaultBranch != "" || !slices.Equal(agentInventory.Branches, []storage.RepositoryBranch{workBranch}) {
		t.Fatalf("activated target lost restricted branch visibility: %v", err)
	}
	build, err := target.ReadRuntimeGraphBuild(ctx, repository, testOwnerBearer, defaultBuild.ID)
	assertSourceReplay(t, "live cutover pending graph build", build, defaultBuild, err)
	build, err = target.ReadRuntimeGraphBuild(ctx, repository, testOwnerBearer, featureBuild.ID)
	assertSourceReplay(t, "live cutover failed graph build", build, featureBuild, err)
	prepared, err := target.PrepareRuntimeGraph(ctx, repository, testOwnerBearer, graphInput)
	assertSourceReplay(t, "historical graph preparation", prepared, originalFeatureBuild, err)
	failed, err := target.FailRuntimeGraph(ctx, repository, testOwnerBearer, featureBuild.ID, failure)
	assertSourceReplay(t, "historical graph failure", failed, featureBuild, err)
	changedFailure := failure
	changedFailure.Code = "invalid_artifact"
	_, err = target.FailRuntimeGraph(ctx, repository, testOwnerBearer, featureBuild.ID, changedFailure)
	assertRuntimeFault(t, err, "CONFLICT")
	defaultStatus, err := target.RuntimeGraphStatus(ctx, repository, testOwnerBearer, "", "")
	if err != nil || defaultStatus.Branch != "main" || defaultStatus.State != "building" || defaultStatus.RemoteHead != defaultBuild.Commit {
		t.Fatalf("destination default branch did not retain its pending graph target: %v", err)
	}
	featureStatus, err := target.RuntimeGraphStatus(ctx, repository, testAgentBearer, workBranch.Name, "")
	if err != nil || featureStatus.State != "failed" || featureStatus.FailureCode != "indexer_failed" || featureStatus.RemoteHead != workBranch.Commit {
		t.Fatalf("destination feature branch did not retain its failed graph target: %v", err)
	}
	replayedLease, err := target.TaskClaims().Claim(ctx, claim)
	assertSourceReplay(t, "live cutover claim", replayedLease, lease, err)
	replay, err := target.HeartbeatRuntimeTask(ctx, heartbeat)
	assertSourceReplay(t, "live cutover heartbeat", replay, original, err)
	replay, err = target.UpdateRuntimeTask(ctx, edit)
	assertSourceReplay(t, "live cutover task edit", replay, edited, err)
	replay, err = target.AddRuntimeTaskNote(ctx, note)
	assertSourceReplay(t, "live cutover task note", replay, noted, err)
	replay, err = target.ReleaseRuntimeTask(ctx, release)
	assertSourceReplay(t, "live cutover release", replay, released, err)
	replay, err = target.EditRuntimeTaskDependency(ctx, dependency)
	assertSourceReplay(t, "live cutover dependency edit", replay, disabled, err)
	replay, err = target.ReorderRuntimeTask(ctx, reorder)
	assertSourceReplay(t, "live cutover task reorder", replay, reordered, err)
	ordered, err := target.ListRuntimeTasks(ctx, project, testAgentBearer, plan.Change)
	if err != nil || len(ordered) != 2 || ordered[0].ID != reordered.ID || ordered[1].ID != reorder.AnchorID {
		t.Fatalf("destination list lost the effective queue order: %v", err)
	}
	next, err := target.TaskClaims().Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, Credential: testAgentBearer, Change: plan.Change})
	if err != nil || next == nil || next.TaskID != reordered.ID {
		t.Fatalf("destination claim-next did not follow the effective queue order: %v", err)
	}
	var enabled bool
	var provenance string
	err = query.QueryRow(ctx, `SELECT enabled,source FROM mantis.task_dependencies
		WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND prerequisite_id=$4`,
		project.Tenant, project.Project, dependency.TaskID, dependency.PrerequisiteID).Scan(&enabled, &provenance)
	if err != nil || enabled || provenance != "openspec" {
		t.Fatalf("cutover lost the disabled original checklist edge: %v", err)
	}
	if rows, err := target.CreateRuntimeTasks(ctx, write); err != nil || len(rows) != 1 {
		t.Fatalf("activated target rejected a fresh task: %v", err)
	}
	if _, err := target.ReadRuntimeProjectEvents(ctx, neighbour, testOwnerBearer, 0, true); err != nil {
		t.Fatalf("activated target lost another project from the frozen tenant: %v", err)
	}
}

func writeLiveLifecycleCommands(t *testing.T, source, peer *TenantStore, backend *stagedHeadBackend,
	project, neighbour storage.ProjectKey, active storage.ActiveTaskLease) (
	storage.RuntimeTaskNoteInput, storage.RuntimeTask, storage.RuntimeTaskRelease, storage.RuntimeTask,
) {
	t.Helper()
	ctx := t.Context()
	note := storage.RuntimeTaskNoteInput{ActiveTaskLease: active, Kind: "progress", Body: "Checked fixtures",
		RequestID: "original-note", InputSHA256: strings.Repeat("b", 64)}
	cursor := liveProjectCursor(t, peer, project)
	backend.interruptResult = loseLiveRuntimeReply(t, peer, neighbour, "after-note")
	noted, err := source.AddRuntimeTaskNote(ctx, note)
	if err != nil || backend.interruptResult != nil || len(noted.Notes) != 2 || liveProjectCursor(t, peer, project) != cursor+1 {
		t.Fatalf("native note lost its result or duplicated its event: %v", err)
	}
	rows, err := source.CreateRuntimeTasks(ctx, taskBatch(project, testOwnerBearer, "release-fixture"))
	if err != nil || len(rows) != 1 {
		t.Fatalf("create release fixture: %v", err)
	}
	access := storage.TaskAccess{ProjectKey: project, TaskID: rows[0].ID, Credential: testAgentBearer}
	lease, err := source.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, TaskID: access.TaskID, Credential: access.Credential})
	if err != nil || lease == nil {
		t.Fatalf("claim release fixture: %v", err)
	}
	release := storage.RuntimeTaskRelease{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: access,
		ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		Reason: "Hand back to the queue", RequestID: "original-release", InputSHA256: strings.Repeat("c", 64)}
	cursor = liveProjectCursor(t, peer, project)
	backend.interruptResult = loseLiveRuntimeReply(t, peer, neighbour, "after-release")
	released, err := source.ReleaseRuntimeTask(ctx, release)
	if err != nil || backend.interruptResult != nil || released.Status != "todo" || released.LeaseUntil != nil ||
		len(released.Notes) != 1 || released.Notes[0].Kind != "task_released" || liveProjectCursor(t, peer, project) != cursor+1 {
		t.Fatalf("native release lost its result or duplicated its event: %v", err)
	}
	return note, noted, release, released
}

func loseLiveRuntimeReply(t *testing.T, peer *TenantStore, neighbour storage.ProjectKey, request string) func() error {
	t.Helper()
	return func() error {
		if _, err := peer.CreateRuntimeTasks(t.Context(), taskBatch(neighbour, testOwnerBearer, request)); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
}
