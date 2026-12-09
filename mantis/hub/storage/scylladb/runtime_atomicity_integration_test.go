//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantPackedRootFencesLegacyWriter(t *testing.T) {
	backend, writer, reader := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	legacy, err := reader.Read(ctx, project.Tenant)
	if err != nil || legacy.head.packed || legacy.head.root == "" {
		t.Fatalf("expected a nonempty legacy head: %+v, %v", legacy.head, err)
	}
	if _, err := writer.CreateRuntimeTasks(ctx, taskBatch(project, testAgentBearer, "publish-packed-head")); err != nil {
		t.Fatal(err)
	}
	current, err := reader.Read(ctx, project.Tenant)
	if err != nil || !current.head.packed || current.head.revision <= legacy.head.revision {
		t.Fatalf("expected a new packed head: %+v, %v", current.head, err)
	}
	table := backend.keyspace() + ".tenant_heads"
	var raw string
	if err := backend.session.QueryWithContext(ctx, `SELECT root_ref FROM `+table+` WHERE tenant_id = ?`, project.Tenant).Scan(&raw); err != nil ||
		raw != current.head.storedRoot() || validNodeRef(raw) {
		t.Fatalf("older Hub could interpret the packed root as a content digest: %q, %v", raw, err)
	}
	// Use the newest revision and epoch with the legacy representation. Only the
	// format difference can make this conditional CQL update fail.
	applied, err := backend.executeCAS(ctx, `UPDATE `+table+` SET storage_epoch = ? WHERE tenant_id = ? IF revision = ? AND storage_epoch = ? AND root_ref = ?`,
		current.head.epoch+1, project.Tenant, current.head.revision, current.head.epoch, current.head.root)
	if err != nil || applied {
		t.Fatalf("legacy CAS could overwrite a packed head: applied=%v, err=%v", applied, err)
	}
	if _, err := reader.CreateRuntimeTasks(ctx, taskBatch(project, testAgentBearer, "write-after-packed-head")); err != nil {
		t.Fatalf("compatible Hub did not resume writes: %v", err)
	}
}

func TestLiveScyllaTenantPublishesTasksEventsAndReceiptAtOneHead(t *testing.T) {
	staging, writer, reader := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	old, err := reader.OpenSnapshot(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := old.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	input := taskBatch(project, testAgentBearer, "atomic-publish")
	input.Drafts = append(input.Drafts, storage.RuntimeTaskDraft{Ref: "next", Title: "Verify", DependsRefs: []string{"task"}})
	receiptKey := "receipt/create-task/" + project.Project + "/agent/" + input.RequestID
	var winner []storage.RuntimeTask
	staging.before = func(previous, next tenantHead) {
		if !sameTenantHeadPosition(previous, old.head) || next.revision != previous.revision+1 {
			t.Fatalf("unexpected head proposal: %+v -> %+v", previous, next)
		}
		// The staged tree is stored at quorum. A reader must still follow the published head.
		staged := nodeTree{snapshot: Snapshot{store: reader, tenant: project.Tenant, head: next}}
		_, _, leaf, err := staged.walk(ctx, next.root, keyDigest(receiptKey))
		if err != nil || leaf.Key != receiptKey {
			t.Fatalf("proposed receipt was not staged in the immutable tree: %+v, %v", leaf, err)
		}
		current, err := reader.Read(ctx, project.Tenant)
		if err != nil || !sameTenantHeadPosition(current.head, previous) {
			t.Fatalf("serial reader observed staged head: %+v, %v", current.head, err)
		}
		assertNoRuntimeValue(t, current, receiptKey)
		page, err := reader.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, 0, true)
		if err != nil || len(page.Items) != 0 {
			t.Fatalf("staged events became public: %+v, %v", page, err)
		}
		board, err := reader.SnapshotRuntimeProject(ctx, project, testAgentBearer)
		if err != nil || board.Cursor != 0 || len(board.Tasks) != 0 {
			t.Fatalf("board read crossed the publication barrier: %+v, %v", board, err)
		}
		winner, err = reader.CreateRuntimeTasks(ctx, input)
		if err != nil {
			t.Fatalf("competing native session could not publish: %v", err)
		}
	}
	rows, err := writer.CreateRuntimeTasks(ctx, input)
	if err != nil || !staging.compared || staging.applied || len(rows) != 2 || !reflect.DeepEqual(rows, winner) {
		t.Fatalf("the superseded writer did not recover the sole winning batch: %+v, %v", rows, err)
	}
	if len(rows[1].Dependencies) != 1 || rows[1].Dependencies[0].ID != rows[0].ID {
		t.Fatalf("published batch lost the dependency: %+v", rows)
	}
	current, err := reader.Read(ctx, project.Tenant)
	if err != nil || current.head.revision != old.head.revision+1 || current.head.root == old.head.root {
		t.Fatalf("serial reader did not see one new root: %+v, %v", current.head, err)
	}
	identity := keyDigest("agent/agent")
	_, oldLeaf, oldIdentity, err := (nodeTree{snapshot: old}).walk(ctx, old.head.root, identity)
	if err != nil || oldIdentity.Key != "agent/agent" || oldLeaf == "" {
		t.Fatalf("old root lost its identity leaf: %s, %v", oldLeaf, err)
	}
	_, newLeaf, currentIdentity, err := (nodeTree{snapshot: current}).walk(ctx, current.head.root, identity)
	if err != nil || currentIdentity.Key != oldIdentity.Key || newLeaf != oldLeaf {
		t.Fatalf("copy-on-write replaced an unchanged leaf: %s -> %s, %v", oldLeaf, newLeaf, err)
	}
	body, err := reader.db.readNode(ctx, project.Tenant, newLeaf)
	if err != nil || len(body) == 0 {
		t.Fatalf("shared identity leaf could not be read: %v", err)
	}
	if err := writer.db.insertNode(ctx, project.Tenant, newLeaf, []byte("different body for existing address")); err != nil {
		t.Fatal(err)
	}
	unchanged, err := reader.db.readNode(ctx, project.Tenant, newLeaf)
	if err != nil || !bytes.Equal(body, unchanged) {
		t.Fatalf("repeated CQL insert overwrote an immutable node: %v", err)
	}
	for _, task := range rows {
		actual, err := reader.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testOwnerBearer})
		if err != nil || !reflect.DeepEqual(actual, task) {
			t.Fatalf("independent task read disagreed with publication: %+v, %v", actual, err)
		}
		assertNoRuntimeValue(t, old, taskRecordKey(project.Project, task.ID))
	}
	assertNoRuntimeValue(t, old, receiptKey)
	page, err := reader.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 2 || page.Next != 2 || page.Items[0].TaskID != rows[0].ID || page.Items[1].TaskID != rows[1].ID {
		t.Fatalf("published events disagreed with task order: %+v, %v", page, err)
	}
	board, err := reader.SnapshotRuntimeProject(ctx, project, testAgentBearer)
	if err != nil || board.Cursor != page.Next || !reflect.DeepEqual(board.Tasks, rows) {
		t.Fatalf("board, dependency and cursor disagree with the winning publication: %+v, %v", board, err)
	}
	projects, err := reader.RuntimeProjects(ctx, project.Tenant, testAgentBearer)
	if err != nil || len(projects) != 1 || projects[0].ID != project.Project {
		t.Fatalf("project directory leaked projects or lost the authorized project: %+v, %v", projects, err)
	}
	replay, err := reader.CreateRuntimeTasks(ctx, input)
	if err != nil || !reflect.DeepEqual(rows, replay) {
		t.Fatalf("independent replay changed the original result: %+v, %v", replay, err)
	}
	if _, err = old.Apply(ctx, []Mutation{{Key: "stale-root", Value: []byte("value")}}); !errors.Is(err, ErrHeadChanged) {
		t.Fatalf("old root was allowed to publish: %v", err)
	}
	after, err := reader.Read(ctx, project.Tenant)
	if err != nil || !sameTenantHeadPosition(after.head, current.head) {
		t.Fatalf("replay or stale write changed the head: %+v, %v", after.head, err)
	}
	plan := checklistImport(t, project, "board-filter", "- [ ] 1.1 Review board\n", false)
	imported, err := reader.ImportRuntimePlan(ctx, plan)
	if err != nil || len(imported) != 1 {
		t.Fatalf("could not import a task for the list filter: %v", err)
	}
	filtered, err := reader.ListRuntimeTasks(ctx, project, testAgentBearer, plan.Change)
	if err != nil || len(filtered) != 1 || filtered[0].ID != imported[0].ID {
		t.Fatalf("change list returned unrelated tasks: %+v, %v", filtered, err)
	}
}

func TestLiveScyllaTenantReplaysLargeTaskReceiptWithBatchedReads(t *testing.T) {
	_, writer, peer := liveRuntimeStores(t)
	ctx := t.Context()
	project, _ := setupRuntimeFixture(t, writer)
	input := taskBatch(project, testAgentBearer, "large-task-receipt")
	const count = 64
	input.Drafts = make([]storage.RuntimeTaskDraft, count)
	for i := range input.Drafts {
		input.Drafts[i] = storage.RuntimeTaskDraft{Ref: fmt.Sprintf("task-%02d", i), Title: fmt.Sprintf("Task %02d", i)}
		if i > 0 {
			input.Drafts[i].DependsRefs = []string{input.Drafts[i-1].Ref}
		}
	}
	original, err := writer.CreateRuntimeTasks(ctx, input)
	if err != nil || len(original) != count {
		t.Fatalf("could not commit the original batch: %v", err)
	}

	counters := &hotTenantCounters{}
	peer.db = &observedLoadCatalog{cqlCatalog: peer.db.(*cqlCatalog), counters: counters}
	// Measure the old sequential read using the same verified-node cache as
	// the mutation planner. It reads immutable items from the same root.
	snapshot, err := peer.OpenSnapshot(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snapshot.Close(context.Background()) }()
	snapshot.verifiedNodes = make(map[string]treeNode)
	receiptKey := taskCreationReceiptKey(input, "agent")
	sequentialStart := time.Now()
	for i, want := range original {
		got, found, err := record[storage.RuntimeTask](ctx, snapshot, fmt.Sprintf("%s/%d", receiptKey, i))
		if err != nil || !found || !reflect.DeepEqual(got, want) {
			t.Fatalf("sequential read did not find receipt item %d: %v", i, err)
		}
	}
	sequentialElapsed := time.Since(sequentialStart)
	sequentialReads := counters.nodeReads.Swap(0)
	if err := snapshot.Close(ctx); err != nil {
		t.Fatal(err)
	}

	started := time.Now()
	replayed, err := peer.CreateRuntimeTasks(ctx, input)
	elapsed := time.Since(started)
	if err != nil || !reflect.DeepEqual(replayed, original) {
		t.Fatalf("peer did not replay the original ordered batch: %v", err)
	}
	directReads, batchCalls := counters.nodeReads.Load(), counters.nodeBatches.Load()
	if batchCalls == 0 || directReads+batchCalls >= sequentialReads {
		t.Fatalf("expected fewer serial read calls: sequential=%d direct=%d batched=%d", sequentialReads, directReads, batchCalls)
	}
	if counters.heads.Load() != 0 {
		t.Fatal("replaying an existing receipt attempted to publish another root")
	}
	changed := input
	changed.Drafts = slices.Clone(input.Drafts)
	changed.Drafts[0].Title = "Changed input"
	_, err = peer.CreateRuntimeTasks(ctx, changed)
	assertRuntimeFault(t, err, "CONFLICT")
	page, err := writer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != count || page.Next != count {
		t.Fatalf("replaying the large batch changed the project events: %v", err)
	}
	for i, event := range page.Items {
		if event.Kind != "task_created" || event.TaskID != original[i].ID {
			t.Fatalf("unexpected event for receipt item %d", i)
		}
	}
	t.Logf("sequential receipt paths %d read calls in %s; peer replay %d direct + %d batch calls in %s",
		sequentialReads, sequentialElapsed, directReads, batchCalls, elapsed)
}

func TestLiveScyllaTenantTaskEditDiscardsTheSupersededVersion(t *testing.T) {
	staging, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	task := createLeaseTask(t, writer, project)
	ctx := t.Context()
	title := "Winner"
	edit := storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer},
		ExpectedVersion: task.Version, RequestID: "edit-winner", InputSHA256: strings.Repeat("a", 64)}, Title: &title}
	loser := edit
	loserTitle := "Superseded"
	loser.Title, loser.RequestID, loser.InputSHA256 = &loserTitle, "edit-loser", strings.Repeat("b", 64)
	cursor := liveProjectCursor(t, peer, project)
	var winner storage.RuntimeTask
	staging.before = func(_, _ tenantHead) {
		current, err := peer.ReadRuntimeTask(ctx, edit.TaskAccess)
		if err != nil || current.Version != task.Version || current.Title != task.Title || liveProjectCursor(t, peer, project) != cursor {
			t.Fatalf("staged edit leaked into project reads: %v", err)
		}
		winner, err = peer.UpdateRuntimeTask(ctx, edit)
		if err != nil || winner.Version != task.Version+1 || winner.Title != title {
			t.Fatalf("peer edit did not win the version: %v", err)
		}
	}
	_, err := writer.UpdateRuntimeTask(ctx, loser)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	if !staging.compared || staging.applied {
		t.Fatal("the stale root replaced the winning task edit")
	}
	replayed, err := writer.UpdateRuntimeTask(ctx, edit)
	if err != nil || !reflect.DeepEqual(replayed, winner) {
		t.Fatalf("lost edit or replay changed the winning response: %v", err)
	}
	events, err := peer.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, cursor, true)
	if err != nil || events.Next != cursor+1 || len(events.Items) != 1 || events.Items[0].Kind != "task_updated" {
		t.Fatalf("multiple edits became visible in the project timeline: %v", err)
	}
}

func TestLiveScyllaTenantDependencyEditsCannotPublishReciprocalEdges(t *testing.T) {
	staging, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	batch := taskBatch(project, testOwnerBearer, "reciprocal-edges")
	batch.Drafts = append(batch.Drafts, storage.RuntimeTaskDraft{Ref: "second", Title: "Verify"})
	rows, err := writer.CreateRuntimeTasks(ctx, batch)
	if err != nil || len(rows) != 2 {
		t.Fatalf("create reciprocal edge fixtures: %v", err)
	}
	first := storage.RuntimeTaskDependencyEdit{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: project, TaskID: rows[0].ID, Credential: testAgentBearer},
		ExpectedVersion: rows[0].Version, RequestID: "first-edge", InputSHA256: strings.Repeat("a", 64)},
		PrerequisiteID: rows[1].ID, Enabled: true}
	second := first
	second.TaskID, second.PrerequisiteID = first.PrerequisiteID, first.TaskID
	second.RequestID, second.InputSHA256 = "second-edge", strings.Repeat("b", 64)
	cursor := liveProjectCursor(t, peer, project)
	staging.before = func(_, _ tenantHead) {
		updated, err := peer.EditRuntimeTaskDependency(ctx, second)
		if err != nil || len(updated.Dependencies) != 1 || updated.Dependencies[0].ID != first.TaskID {
			t.Fatalf("independent writer did not publish its edge: %v", err)
		}
	}
	_, err = writer.EditRuntimeTaskDependency(ctx, first)
	assertRuntimeFault(t, err, "DEPENDENCY_CYCLE")
	if !staging.compared || staging.applied || liveProjectCursor(t, peer, project) != cursor+1 {
		t.Fatal("reciprocal dependencies were both published or emitted events")
	}
	current, err := peer.ReadRuntimeTask(ctx, first.TaskAccess)
	if err != nil || len(current.Dependencies) != 0 || current.Version != rows[0].Version {
		t.Fatalf("the losing dependency changed task state: %v", err)
	}
}

func TestLiveScyllaTenantTaskReorderFencesConcurrentAnchorChanges(t *testing.T) {
	staging, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	batch := taskBatch(project, testOwnerBearer, "reorder-anchor-race")
	batch.Drafts = append(batch.Drafts, storage.RuntimeTaskDraft{Ref: "next", Title: "Verify"})
	rows, err := writer.CreateRuntimeTasks(ctx, batch)
	if err != nil || len(rows) != 2 {
		t.Fatalf("create queue fixtures: %v", err)
	}
	in := storage.RuntimeTaskReorder{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: project, TaskID: rows[1].ID, Credential: testAgentBearer},
		ExpectedVersion: rows[1].Version, RequestID: "stale-anchor-move", InputSHA256: strings.Repeat("a", 64)},
		AnchorID: rows[0].ID, ExpectedAnchorVersion: rows[0].Version, Side: "before"}
	title := "Edited anchor"
	anchorEdit := storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: project, TaskID: rows[0].ID, Credential: testAgentBearer},
		ExpectedVersion: rows[0].Version, RequestID: "edit-anchor", InputSHA256: strings.Repeat("b", 64)}, Title: &title}
	before := liveProjectCursor(t, peer, project)
	staging.before = func(_, _ tenantHead) {
		board, err := peer.SnapshotRuntimeProject(ctx, project, testAgentBearer)
		if err != nil || len(board.Tasks) != 2 || board.Tasks[0].ID != rows[0].ID || board.Cursor != before {
			t.Fatalf("unpublished queue order leaked: %v", err)
		}
		updated, err := peer.UpdateRuntimeTask(ctx, anchorEdit)
		if err != nil || updated.Version != rows[0].Version+1 {
			t.Fatalf("independent anchor edit did not win: %v", err)
		}
	}
	_, err = writer.ReorderRuntimeTask(ctx, in)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	if !staging.compared || staging.applied || liveProjectCursor(t, peer, project) != before+1 {
		t.Fatal("reorder with a changed anchor published a task event")
	}
	in.ExpectedAnchorVersion, in.InputSHA256 = in.ExpectedAnchorVersion+1, strings.Repeat("c", 64)
	moved, err := writer.ReorderRuntimeTask(ctx, in)
	if err != nil || moved.Version != rows[1].Version+1 {
		t.Fatalf("refreshed reorder did not publish: %v", err)
	}
	board, err := peer.SnapshotRuntimeProject(ctx, project, testAgentBearer)
	if err != nil || len(board.Tasks) != 2 || board.Tasks[0].ID != rows[1].ID || board.Tasks[1].Version != rows[0].Version+2 ||
		board.Cursor != before+2 {
		t.Fatalf("published reorder lost one of the moved task revisions: %v", err)
	}
}

func TestLiveScyllaTenantRepositoryRefPolicyFencesACompetingReplacement(t *testing.T) {
	staging, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	ref := linkTestRepository(t, writer, project)
	ctx := t.Context()
	main := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	feature := storage.RepositoryBranch{Name: "feature/review", Commit: strings.Repeat("b", 40)}
	if _, err := writer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, main.Name, []storage.RepositoryBranch{main, feature}); err != nil {
		t.Fatal(err)
	}
	initial, err := writer.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer,
		storage.RuntimeRefPolicy{Mode: "restricted", Grants: map[string][]string{"agent": {feature.Name}}})
	if err != nil {
		t.Fatal(err)
	}
	cursor := liveProjectCursor(t, peer, project)
	staging.before = func(_, _ tenantHead) {
		current, err := peer.ReadRuntimeBranchInventory(ctx, ref, testAgentBearer)
		if err != nil || current.DefaultBranch != "" || !slices.Equal(current.Branches, []storage.RepositoryBranch{feature}) ||
			liveProjectCursor(t, peer, project) != cursor {
			t.Fatalf("a staged permission replacement affected current visibility: %v", err)
		}
		revoked, err := peer.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer,
			storage.RuntimeRefPolicy{Version: initial.Version, Mode: "restricted"})
		if err != nil || len(revoked.Grants) != 0 || revoked.Version != initial.Version+1 {
			t.Fatalf("second session could not revoke the grant: %v", err)
		}
	}
	_, err = writer.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, storage.RuntimeRefPolicy{
		Version: initial.Version, Mode: "restricted", Grants: map[string][]string{"agent": {main.Name}}})
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	if !staging.compared || staging.applied || liveProjectCursor(t, peer, project) != cursor+1 {
		t.Fatal("stale permission replacement published an audit event")
	}
	inventory, err := peer.ReadRuntimeBranchInventory(ctx, ref, testAgentBearer)
	if err != nil || inventory.DefaultBranch != "" || len(inventory.Branches) != 0 {
		t.Fatalf("revoked Agent can still see branches: %v", err)
	}
	main.Commit = strings.Repeat("c", 40)
	staging.interruptResult = func() error {
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, "after-ref-publication")); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	_, err = writer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 1, main.Name, []storage.RepositoryBranch{main})
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	committed, err := peer.ReadRuntimeBranchInventory(ctx, ref, testOwnerBearer)
	if err != nil || committed.Version != 2 || !slices.Equal(committed.Branches, []storage.RepositoryBranch{main}) {
		t.Fatalf("inventory read could not reconcile the committed observation: %v", err)
	}
	if _, err := ProjectRuntimeArchive(ctx, runtimeExecutionTestArchive(t, peer, project)); err != nil {
		t.Fatalf("complete replacement left inconsistent archive data: %v", err)
	}
}

func TestLiveScyllaTenantGraphBuildRejectsAnObservationChangedDuringStaging(t *testing.T) {
	staging, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ref := linkTestRepository(t, writer, project)
	ctx := t.Context()
	main := storage.RepositoryBranch{Name: "main", Commit: strings.Repeat("a", 40)}
	if _, err := writer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, main.Name, []storage.RepositoryBranch{main}); err != nil {
		t.Fatal(err)
	}
	input := graphTestInput(ref)
	input.ExpectedCommit = main.Commit
	staging.before = func(_, _ tenantHead) {
		snapshot, err := peer.OpenSnapshot(ctx, ref.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		current, err := readGraphTargetRecord(ctx, snapshot, ref, main.Name)
		if closeErr := snapshot.Close(ctx); closeErr != nil {
			t.Fatal(closeErr)
		}
		if err != nil || current.Desired != "" {
			t.Fatalf("staged graph target became visible: %v", err)
		}
		main.Commit = strings.Repeat("b", 40)
		if _, err := peer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 1, main.Name, []storage.RepositoryBranch{main}); err != nil {
			t.Fatal(err)
		}
	}
	_, err := writer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, input)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	if !staging.compared || staging.applied {
		t.Fatal("graph preparation committed the superseded branch head")
	}
	input.ExpectedCommit = main.Commit
	winner, err := writer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, input)
	if err != nil || winner.Commit != main.Commit || winner.State != "building" {
		t.Fatalf("refreshed observation could not prepare its build: %v", err)
	}
	replay, err := peer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, input)
	if err != nil || replay != winner {
		t.Fatalf("a second CQL session did not reuse the prepared build: %v", err)
	}
}

func TestLiveScyllaTenantRevocationFencesStagedCrossProjectWrite(t *testing.T) {
	staging, writer, admin := liveRuntimeRaceStores(t)
	primary, secondary := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	change := storage.RuntimeCredentialChange{Tenant: secondary.Tenant, Project: secondary.Project,
		AgentID: "agent", OwnerCredential: testOwnerBearer}
	grant := storage.AgentProjectGrant{Scope: "write", Enabled: true}
	if _, err := admin.PutRuntimeProjectGrant(ctx, change, grant, 0); err != nil {
		t.Fatal(err)
	}
	change.NewCredential, change.Lifetime, change.Channel = secondaryBearer, time.Hour, storage.CredentialChannelBoth
	if _, err := admin.IssueRuntimeCredential(ctx, change); err != nil {
		t.Fatal(err)
	}
	_, err := writer.CreateRuntimeTasks(ctx, taskBatch(secondary, testAgentBearer, "wrong-project"))
	assertRuntimeFault(t, err, "FORBIDDEN")
	before, err := admin.ReadRuntimeProjectEvents(ctx, secondary, testOwnerBearer, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	input := taskBatch(secondary, secondaryBearer, "revoked-in-staging")
	key := "receipt/create-task/" + secondary.Project + "/agent/" + input.RequestID
	var revoked tenantHead
	staging.before = func(previous, next tenantHead) {
		staged := nodeTree{snapshot: Snapshot{store: admin, tenant: secondary.Tenant, head: next}}
		_, _, leaf, err := staged.walk(ctx, next.root, keyDigest(key))
		if err != nil || leaf.Key != key {
			t.Fatalf("expected a real staged receipt: %+v, %v", leaf, err)
		}
		if _, err := admin.PutRuntimeProjectGrant(ctx, change, storage.AgentProjectGrant{}, 1); err != nil {
			t.Fatal(err)
		}
		observed, err := admin.Read(ctx, secondary.Tenant)
		if err != nil || observed.head.revision != previous.revision+1 || observed.head.root == next.root {
			t.Fatalf("revocation did not publish independently: %+v, %v", observed.head, err)
		}
		revoked = observed.head
	}
	_, err = writer.CreateRuntimeTasks(ctx, input)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	_, err = writer.AuthenticateRuntime(ctx, secondary.Tenant, secondaryBearer)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	err = writer.CheckRuntimeProjectRead(ctx, secondary, secondaryBearer)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	if !staging.compared || staging.applied {
		t.Fatal("the real CQL compare did not reject the superseded write")
	}
	after, err := admin.Read(ctx, secondary.Tenant)
	if err != nil || !sameTenantHeadPosition(after.head, revoked) {
		t.Fatalf("stale writer changed the published root: %+v, %v", after.head, err)
	}
	assertNoRuntimeValue(t, after, key)
	page, err := admin.ReadRuntimeProjectEvents(ctx, secondary, testOwnerBearer, before.Next, true)
	if err != nil || len(page.Items) != 1 || page.Items[0].Kind != "agent_project_grant_revoked" {
		t.Fatalf("failed write emitted events: %+v, %v", page, err)
	}
	if _, err := writer.CreateRuntimeTasks(ctx, taskBatch(primary, testAgentBearer, "home-still-allowed")); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.PutRuntimeProjectGrant(ctx, change, grant, 2); err != nil {
		t.Fatal(err)
	}
	_, err = writer.CreateRuntimeTasks(ctx, input)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	change.NewCredential = "fixture-renewed-project-credential"
	if _, err := admin.IssueRuntimeCredential(ctx, change); err != nil {
		t.Fatal(err)
	}
	input.Credential = change.NewCredential
	if _, err := writer.CreateRuntimeTasks(ctx, input); err != nil {
		t.Fatalf("a newly authorized credential could not publish: %v", err)
	}
}

// All reads, writes and LWT decisions use native CQL. Hooks control reply timing.
type stagedHeadBackend struct {
	*cqlCatalog
	before          func(tenantHead, tenantHead)
	failBefore      error
	interruptResult func() error
	afterHeadRead   func(context.Context, tenantHead)
	compared        bool
	applied         bool
}

func (db *stagedHeadBackend) readHead(ctx context.Context, tenant string) (tenantHead, error) {
	head, err := db.cqlCatalog.readHead(ctx, tenant)
	if hook := db.afterHeadRead; err == nil && hook != nil {
		hook(ctx, head)
	}
	return head, err
}

func (db *stagedHeadBackend) compareHead(ctx context.Context, tenant string, previous, next tenantHead) (bool, error) {
	if failure := db.failBefore; failure != nil {
		db.failBefore = nil
		return false, failure
	}
	before := db.before
	if before != nil {
		db.before = nil
		before(previous, next)
	}
	applied, err := db.cqlCatalog.compareHead(ctx, tenant, previous, next)
	if before != nil {
		db.compared, db.applied = err == nil, applied
	}
	if interrupt := db.interruptResult; interrupt != nil {
		db.interruptResult = nil
		if applied && err == nil {
			return false, interrupt()
		}
	}
	return applied, err
}

func assertNoRuntimeValue(t *testing.T, snapshot Snapshot, key string) {
	t.Helper()
	if _, exists, err := snapshot.Get(t.Context(), key); err != nil || exists {
		t.Fatalf("unexpected value in snapshot for %q: exists=%v, %v", key, exists, err)
	}
}

func liveRuntimeRaceStores(t *testing.T) (*stagedHeadBackend, *TenantStore, *TenantStore) {
	t.Helper()
	backend, writer, peer := liveRuntimeStores(t)
	// Inject a peer with its own local queues so it can publish while the
	// writer is paused, as an independent Hub process could.
	catalog, ok := peer.db.(*cqlCatalog)
	if !ok {
		t.Fatal("integration peer requires a native CQL session")
	}
	catalog.tenantQueueScope += "/fixture-peer"
	return backend, writer, peer
}

func liveRuntimeStores(t *testing.T) (*stagedHeadBackend, *TenantStore, *TenantStore) {
	t.Helper()
	cfg := Config{Port: 9042, Keyspace: "mantis_atomic_" + strings.ToLower(rand.Text())}
	if endpoints := os.Getenv("MANTIS_SCYLLADB_TEST_TEAM_HOSTS"); endpoints != "" {
		cfg.Hosts, cfg.DataCenter = strings.Split(endpoints, ","), os.Getenv("MANTIS_SCYLLADB_TEST_TEAM_DC")
		cfg.TLSServerName, cfg.CAFile = os.Getenv("MANTIS_SCYLLADB_TEST_TEAM_TLS_NAME"), os.Getenv("MANTIS_SCYLLADB_TEST_TEAM_CA_FILE")
	} else if os.Getenv("MANTIS_SCYLLADB_TEST_LOOPBACK") == "1" {
		cfg.Hosts, cfg.DataCenter, cfg.Development = []string{"127.0.0.1"}, "datacenter1", true
	} else {
		t.Fatal("ScyllaDB integration requires an explicit isolated development or team fixture")
	}
	schema, err := OpenSchema(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := schema.Close(); err != nil {
			t.Error(err)
		}
	})
	backend, ok := schema.db.(*cqlCatalog)
	if !ok {
		t.Fatal("integration schema requires a native CQL session")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := backend.execDDL(ctx, "DROP KEYSPACE IF EXISTS "+backend.keyspace()); err != nil {
			t.Error(err)
		}
	})
	if _, err := schema.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	writer, err := OpenTenants(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(writer.Close)
	reader, err := OpenTenants(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reader.Close)
	cql, ok := writer.db.(*cqlCatalog)
	if !ok {
		t.Fatal("integration writer requires a native CQL session")
	}
	staging := &stagedHeadBackend{cqlCatalog: cql}
	writer.db = staging
	return staging, writer, reader
}
