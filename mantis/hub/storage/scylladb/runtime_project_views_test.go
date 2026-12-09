// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaProjectSnapshotBatchesTaskPathsAndRejectsMissingNodes(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	ctx := t.Context()
	in := taskBatch(key, testAgentBearer, "wide-board")
	for i := range 30 {
		ref := fmt.Sprintf("task-%d", i)
		in.Drafts = append(in.Drafts, storage.RuntimeTaskDraft{Ref: ref, Title: ref})
	}
	rows, err := writer.CreateRuntimeTasks(ctx, in)
	if err != nil || len(rows) != len(in.Drafts) {
		t.Fatalf("create board fixture: %v", err)
	}
	backend := &observedBatchReadBackend{memoryTenantBackend: db}
	reader := &TenantStore{db: backend}
	board, err := reader.SnapshotRuntimeProject(ctx, key, testAgentBearer)
	if err != nil || len(board.Tasks) != len(rows) || board.Cursor != int64(len(rows)) {
		t.Fatalf("unexpected board from immutable task paths: %+v, %v", board, err)
	}
	if backend.widest < 2 {
		t.Fatalf("board did not read independent node references together: widest request %d", backend.widest)
	}
	root, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	_, missing, _, err := (nodeTree{snapshot: root}).walk(ctx, root.head.root, keyDigest(taskRecordKey(key.Project, rows[0].ID)))
	if err != nil || missing == "" {
		t.Fatalf("could not locate the fixture leaf: %v", err)
	}
	backend.omit = missing
	board, err = reader.SnapshotRuntimeProject(ctx, key, testAgentBearer)
	if !errors.Is(err, ErrNodeIntegrity) || len(board.Tasks) > 0 || board.Cursor != 0 {
		t.Fatalf("missing batched leaf produced a partial board: %+v, %v", board, err)
	}
	backend.omit, backend.corrupt = "", missing
	board, err = reader.SnapshotRuntimeProject(ctx, key, testAgentBearer)
	if !errors.Is(err, ErrNodeIntegrity) || len(board.Tasks) > 0 || board.Cursor != 0 {
		t.Fatalf("a corrupt batched leaf produced a partial board: %+v, %v", board, err)
	}
}

func TestScyllaProjectEventPageBatchesPathsWithoutPublishingPartialPage(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	ctx := t.Context()
	in := taskBatch(key, testAgentBearer, "event-page")
	for index := range 40 {
		id := fmt.Sprintf("event-task-%d", index)
		in.Drafts = append(in.Drafts, storage.RuntimeTaskDraft{Ref: id, Title: id})
	}
	if _, err := writer.CreateRuntimeTasks(ctx, in); err != nil {
		t.Fatal(err)
	}
	backend := &observedBatchReadBackend{memoryTenantBackend: db}
	reader := &TenantStore{db: backend}
	page, err := reader.ReadRuntimeProjectEvents(ctx, key, testAgentBearer, 1, true)
	if err != nil || len(page.Items) != 40 || page.Items[0].Cursor != 2 || page.Next != 41 || backend.widest < 2 {
		t.Fatalf("event page did not load from a batched pinned root: %+v, %v, widest batch %d", page, err, backend.widest)
	}
	root, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	block := taskCreationEventBlockKey(key.Project, taskCreationEventBlock(3))
	_, missing, _, err := (nodeTree{snapshot: root}).walk(ctx, root.head.root, keyDigest(block))
	if err != nil || missing == "" {
		t.Fatalf("could not locate the fixture event leaf: %v", err)
	}
	backend.omit = missing
	page, err = reader.ReadRuntimeProjectEvents(ctx, key, testAgentBearer, 1, true)
	if !errors.Is(err, ErrNodeIntegrity) || len(page.Items) != 0 || page.Next != 0 {
		t.Fatalf("missing event published a partial page: %+v, %v", page, err)
	}
}

func TestScyllaPrefetchedTaskLeafIsExactAndScoped(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	ctx := t.Context()
	rows, err := writer.CreateRuntimeTasks(ctx, taskBatch(key, testAgentBearer, "cached-leaf"))
	if err != nil || len(rows) != 1 {
		t.Fatalf("create fixture task: %+v, %v", rows, err)
	}
	reader := &TenantStore{db: &observedBatchReadBackend{memoryTenantBackend: db}}
	snap, err := reader.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close(context.Background()) })
	snap.verifiedNodes = make(map[string]treeNode)
	snap.verifiedLeaves = make(map[string][]byte)
	leafKey := taskRecordKey(key.Project, rows[0].ID)
	missingKey := taskRecordKey(key.Project, "missing")
	if err := snap.prefetchKeys(ctx, []string{leafKey, missingKey}); err != nil {
		t.Fatal(err)
	}
	if len(snap.verifiedLeaves) != 1 || len(snap.verifiedLeaves[leafKey]) == 0 {
		t.Fatalf("expected exactly one matching leaf: %v", len(snap.verifiedLeaves))
	}
	first, found, err := snap.Get(ctx, leafKey)
	if err != nil || !found || len(first) == 0 {
		t.Fatalf("get prefetched leaf: %v, %v", found, err)
	}
	first[0] = 0
	if row, err := loadTaskRecord(ctx, snap, key.Project, rows[0].ID); err != nil || row.ID != rows[0].ID {
		t.Fatalf("caller modified a cached value: %+v, %v", row, err)
	}
	if _, found, err := snap.Get(ctx, missingKey); err != nil || found {
		t.Fatalf("lookup used a different task's leaf: %v, %v", found, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if body, found, err := snap.Get(canceled, leafKey); !errors.Is(err, context.Canceled) || found || body != nil {
		t.Fatalf("cache ignored cancel: present %v, value bytes %d, error %v", found, len(body), err)
	}
	if err := snap.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := snap.Get(ctx, leafKey); !errors.Is(err, ErrSnapshotClosed) {
		t.Fatalf("cache outlived the pinned snapshot: %v", err)
	}
}

func TestScyllaPrefetchedKeysFollowCompressedBranches(t *testing.T) {
	db := newMemoryTenantBackend()
	store := &TenantStore{db: &observedBatchReadBackend{memoryTenantBackend: db}}
	ctx := t.Context()
	const tenant = "compressed"
	view, err := store.Read(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	const leaves = 24
	var edits []Mutation
	var keys []string
	for i := 0; len(edits) < leaves; i++ {
		key := fmt.Sprintf("kept-%d", i)
		prefix := keyDigest(key)[0] & 0xf0
		if prefix != 0x80 {
			continue
		}
		edits = append(edits, Mutation{Key: key, Value: []byte(key)})
		keys = append(keys, key, fmt.Sprintf("absent-%d", i))
	}
	if _, err := view.Apply(ctx, edits); err != nil {
		t.Fatal(err)
	}
	snapshot, err := store.OpenSnapshot(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snapshot.Close(context.Background()) })
	snapshot.verifiedNodes = make(map[string]treeNode)
	snapshot.verifiedLeaves = make(map[string][]byte)
	if err := snapshot.prefetchKeys(ctx, append(keys, keys[0])); err != nil {
		t.Fatal(err)
	}
	if len(snapshot.verifiedLeaves) != leaves {
		t.Fatalf("prefetch cached %d leaves, want %d", len(snapshot.verifiedLeaves), leaves)
	}
	for _, key := range keys {
		body, found, err := snapshot.Get(ctx, key)
		present := strings.HasPrefix(key, "kept-")
		if err != nil || found != present || (present && string(body) != key) {
			t.Fatalf("prefetch changed the result for key %q: found %t, error %v", key, found, err)
		}
	}
}

func TestScyllaPrefetchStartsAdvertisedTaskBeforeLaterDirectoryLeaf(t *testing.T) {
	db := newMemoryTenantBackend()
	backend := &observedBatchReadBackend{memoryTenantBackend: db, batchRound: make(map[string]int)}
	store := &TenantStore{db: backend}
	ctx := t.Context()
	const tenant = "directory-overlap"
	root, err := store.Read(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	// The shallow directory page and its task are left of a much deeper page.
	var edits []Mutation
	keys := make(map[byte]string)
	for _, prefix := range []byte{0x00, 0x10, 0x80, 0xc0, 0xe0, 0xf0, 0xf8, 0xfc, 0xfe, 0xff} {
		for i := 0; ; i++ {
			key := fmt.Sprintf("prefetch-%d-%d", prefix, i)
			if keyDigest(key)[0] == prefix {
				keys[prefix] = key
				edits = append(edits, Mutation{Key: key, Value: []byte(key)})
				break
			}
		}
	}
	written, err := root.Apply(ctx, edits)
	if err != nil {
		t.Fatal(err)
	}
	read, err := store.OpenSnapshot(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = read.Close(context.Background()) })
	read.verifiedNodes = make(map[string]treeNode)
	read.verifiedLeaves = make(map[string][]byte)
	if err := read.prefetchKeyPaths(ctx, []string{keys[0x00], keys[0xff]}, func(key string, _ []byte) ([]string, error) {
		if key == keys[0x00] {
			return []string{keys[0x10]}, nil
		}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	tree := nodeTree{snapshot: written}
	_, task, _, err := tree.walk(ctx, written.head.root, keyDigest(keys[0x10]))
	if err != nil {
		t.Fatal(err)
	}
	_, latePage, _, err := tree.walk(ctx, written.head.root, keyDigest(keys[0xff]))
	if err != nil {
		t.Fatal(err)
	}
	taskRound, pageRound := backend.batchRound[task], backend.batchRound[latePage]
	if taskRound == 0 || pageRound == 0 || taskRound >= pageRound {
		t.Fatalf("task was fetched in round %d, later directory page in round %d", taskRound, pageRound)
	}
}

func TestScyllaProjectSnapshotPrefetchesTheTaskDirectoryPages(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	ctx := t.Context()
	in := taskBatch(key, testAgentBearer, "multi-page-board")
	for i := range 2 * taskPositionPageSize {
		ref := fmt.Sprintf("task-%d", i)
		in.Drafts = append(in.Drafts, storage.RuntimeTaskDraft{Ref: ref, Title: ref})
	}
	if _, err := writer.CreateRuntimeTasks(ctx, in); err != nil {
		t.Fatal(err)
	}
	root, err := writer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	backend := &observedBatchReadBackend{memoryTenantBackend: db, direct: make(map[string]int), batched: make(map[string]int)}
	reader := &TenantStore{db: backend}
	board, err := reader.SnapshotRuntimeProject(ctx, key, testAgentBearer)
	if err != nil || len(board.Tasks) != len(in.Drafts) {
		t.Fatalf("multi-page board returned %d tasks: %v", len(board.Tasks), err)
	}
	for ref, calls := range backend.direct {
		if calls != 1 || backend.batched[ref] != 0 {
			t.Fatalf("a verified node from the authorized snapshot was read again: %d direct reads, %d batched reads",
				calls, backend.batched[ref])
		}
	}
	for start := 0; start < len(in.Drafts); start += taskPositionPageSize {
		page := taskDirectoryPageKey(key.Project, start)
		_, ref, _, err := (nodeTree{snapshot: root}).walk(ctx, root.head.root, keyDigest(page))
		if err != nil || ref == "" || backend.batched[ref] != 1 {
			t.Fatalf("directory page at position %d was not prefetched exactly once: %v", start, err)
		}
	}
}

type observedBatchReadBackend struct {
	*memoryTenantBackend
	widest     int
	omit       string
	corrupt    string
	direct     map[string]int
	batched    map[string]int
	batchRound map[string]int
	rounds     int
}

func (db *observedBatchReadBackend) readNode(ctx context.Context, tenant, ref string) ([]byte, error) {
	if db.direct != nil {
		db.direct[ref]++
	}
	return db.memoryTenantBackend.readNode(ctx, tenant, ref)
}

func (db *observedBatchReadBackend) readNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	db.widest = max(db.widest, len(refs))
	db.rounds++
	nodes := make(map[string][]byte, len(refs))
	for _, ref := range refs {
		if db.batchRound != nil {
			db.batchRound[ref] = db.rounds
		}
		if db.batched != nil {
			db.batched[ref]++
		}
		if ref == db.omit {
			continue
		}
		if ref == db.corrupt {
			nodes[ref] = []byte(`{"key":"unverified"}`)
			continue
		}
		body, err := db.memoryTenantBackend.readNode(ctx, tenant, ref)
		if err != nil {
			return nil, err
		}
		nodes[ref] = body
	}
	return nodes, nil
}

func TestScyllaDiscoveryAndProjectReadsPreserveCredentialBoundaries(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	in := taskBatch(key, testAgentBearer, "read-scope")
	in.Drafts = append(in.Drafts, storage.RuntimeTaskDraft{Ref: "verify", Title: "Verify"})
	rows, err := store.CreateRuntimeTasks(ctx, in)
	if err != nil || len(rows) != 2 {
		t.Fatalf("create scoped task fixtures: %v", err)
	}
	policy, err := json.Marshal([]storage.CredentialPermission{{Resource: "task", ResourceID: rows[0].ID,
		Action: storage.CredentialTaskRead, Channel: storage.CredentialChannelMCP}})
	if err != nil {
		t.Fatal(err)
	}
	change := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-board-narrow-read", Channel: storage.CredentialChannelMCP, Lifetime: time.Hour, PermissionPolicy: string(policy)}
	if _, err := store.IssueRuntimeCredential(ctx, change); err != nil {
		t.Fatal(err)
	}
	mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	rest := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	actor, err := store.AuthenticateRuntime(mcp, key.Tenant, change.NewCredential)
	if err != nil || actor.ID != "agent" || actor.Project != key.Project || actor.CredentialPolicy != string(policy) {
		t.Fatalf("MCP discovery lost the scoped identity: %+v, %v", actor, err)
	}
	_, err = store.AuthenticateRuntime(rest, key.Tenant, change.NewCredential)
	assertRuntimeFault(t, err, "FORBIDDEN")
	if err := store.CheckRuntimeProjectRead(mcp, key, testAgentBearer); err != nil {
		t.Fatalf("project-wide credential could not open a stream: %v", err)
	}
	access := storage.TaskAccess{ProjectKey: key, TaskID: rows[0].ID, Credential: change.NewCredential}
	allowed, err := store.ReadRuntimeTask(mcp, access)
	if err != nil || allowed.ID != access.TaskID {
		t.Fatalf("the scoped MCP credential cannot read its own task: %+v, %v", allowed, err)
	}
	prebound := storage.WithTaskCredentialOperation(mcp, key.Project, rows[0].ID, storage.CredentialTaskRead)
	access.TaskID = rows[1].ID
	_, err = store.ReadRuntimeTask(prebound, access)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = store.SnapshotRuntimeProject(prebound, key, change.NewCredential)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = store.RuntimeProjects(mcp, key.Tenant, change.NewCredential)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = store.ListRuntimeTasks(prebound, key, change.NewCredential, "")
	assertRuntimeFault(t, err, "FORBIDDEN")
	err = store.CheckRuntimeProjectRead(prebound, key, change.NewCredential)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = store.ReadRuntimeProjectEvents(prebound, key, change.NewCredential, 0, true)
	assertRuntimeFault(t, err, "FORBIDDEN")
	if err := store.RevokeRuntimeAgent(ctx, key.Tenant, testOwnerBearer, change.AgentID); err != nil {
		t.Fatal(err)
	}
	_, err = store.AuthenticateRuntime(mcp, key.Tenant, change.NewCredential)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
}

func TestScyllaResumeAndCheckpointReadsBindTheActualTask(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	in := taskBatch(key, testAgentBearer, "checkpoint-read-scope")
	in.Drafts = append(in.Drafts, storage.RuntimeTaskDraft{Ref: "next", Title: "Verify"})
	rows, err := store.CreateRuntimeTasks(ctx, in)
	if err != nil || len(rows) != 2 {
		t.Fatalf("create checkpoint fixtures: %v", err)
	}
	for _, task := range rows {
		lease, err := store.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: task.ID, Credential: testAgentBearer})
		if err != nil || lease == nil {
			t.Fatalf("claim checkpoint fixture: %v", err)
		}
		if _, err := store.SaveCheckpoint(ctx, storage.ActiveTaskLease{
			TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: task.ID, Credential: testAgentBearer},
			ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration,
		}, storage.TaskSnapshot{NextStep: "Verify " + task.Title}); err != nil {
			t.Fatal(err)
		}
	}
	policy, err := json.Marshal([]storage.CredentialPermission{{Resource: "task", ResourceID: rows[0].ID,
		Action: storage.CredentialTaskRead, Channel: storage.CredentialChannelMCP}})
	if err != nil {
		t.Fatal(err)
	}
	change := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-narrow-checkpoint-read", Channel: storage.CredentialChannelMCP, Lifetime: time.Hour, PermissionPolicy: string(policy)}
	if _, err := store.IssueRuntimeCredential(ctx, change); err != nil {
		t.Fatal(err)
	}
	mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	prebound := storage.WithTaskCredentialOperation(mcp, key.Project, rows[0].ID, storage.CredentialTaskRead)
	access := storage.TaskAccess{ProjectKey: key, TaskID: rows[1].ID, Credential: change.NewCredential}
	_, _, err = store.ReadRuntimeTaskResume(prebound, access)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = store.ReadRuntimeLatestCheckpoint(prebound, access)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = store.ListRuntimeCheckpointHistory(prebound, access, 0, 2)
	assertRuntimeFault(t, err, "FORBIDDEN")
	access.TaskID = rows[0].ID
	checkpoint, err := store.ReadRuntimeLatestCheckpoint(mcp, access)
	if err != nil || checkpoint.Snapshot.NextStep != "Verify "+rows[0].Title {
		t.Fatalf("valid scoped checkpoint read failed: %+v, %v", checkpoint, err)
	}
}

func TestScyllaProjectSnapshotContainsCurrentDependenciesAndMatchingCursor(t *testing.T) {
	_, store, key, secondary := runtimeFixture(t)
	ctx := t.Context()
	in := taskBatch(key, testAgentBearer, "board-with-dependency")
	in.Drafts = append(in.Drafts, storage.RuntimeTaskDraft{Ref: "verify", Title: "Verify", DependsRefs: []string{"task"}})
	rows, err := store.CreateRuntimeTasks(ctx, in)
	if err != nil || len(rows) != 2 {
		t.Fatalf("create two related tasks: %v", err)
	}
	lease, err := store.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: rows[0].ID, Credential: testAgentBearer})
	if err != nil || lease == nil {
		t.Fatalf("claim prerequisite: %v", err)
	}
	handoff, err := store.Handoff(ctx, storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{
		TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: rows[0].ID, Credential: testAgentBearer},
		ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration}, ToStatus: "review",
		Note: "Evidence for the reviewer", Snapshot: &storage.TaskSnapshot{NextStep: "Review the result"}, RequestID: "board-handoff"})
	if err != nil {
		t.Fatal(err)
	}
	view, err := store.SnapshotRuntimeProject(ctx, key, testAgentBearer)
	if err != nil || len(view.Tasks) != 2 || view.Tasks[0].ID != rows[0].ID || view.Tasks[1].ID != rows[1].ID {
		t.Fatalf("board lost task order or content: %+v, %v", view, err)
	}
	if view.Tasks[0].Notes != nil || view.Tasks[0].Checkpoint != nil || len(view.Tasks[1].Dependencies) != 1 ||
		view.Tasks[1].Dependencies[0].Status != "review" || view.Tasks[1].Dependencies[0].Satisfied {
		t.Fatalf("board used full task details or stale dependency state: %+v", view.Tasks)
	}
	if _, err := store.Review(ctx, storage.TaskReview{
		TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: rows[0].ID, Credential: testOwnerBearer},
		Verdict:    "approve", Revision: handoff.SubmissionRevision, RequestID: "board-approve",
	}); err != nil {
		t.Fatal(err)
	}
	after, err := store.SnapshotRuntimeProject(ctx, key, testAgentBearer)
	if err != nil || len(after.Tasks) != 2 || len(after.Tasks[1].Dependencies) != 1 ||
		!after.Tasks[1].Dependencies[0].Satisfied || after.Cursor != view.Cursor+1 {
		t.Fatalf("approval was not visible with its cursor and dependent: %+v, %v", after, err)
	}
	page, err := store.ReadRuntimeProjectEvents(ctx, key, testAgentBearer, view.Cursor, true)
	if err != nil || len(page.Items) != 1 || page.Next != after.Cursor || page.Items[0].TaskID != rows[0].ID {
		t.Fatalf("board refresh lost the event after its original cursor: %+v, %v", page, err)
	}
	_, err = store.SnapshotRuntimeProject(ctx, secondary, testAgentBearer)
	assertRuntimeFault(t, err, "FORBIDDEN")
}

func TestScyllaProjectDirectoryListsLegacyAndNewProjectsWithCurrentGrants(t *testing.T) {
	_, writer, primary, secondary := runtimeFixture(t)
	ctx := t.Context()
	peer := &TenantStore{db: writer.db}
	old, err := writer.Read(ctx, primary.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Apply(ctx, []Mutation{{Key: projectDirectoryKey, Delete: true}}); err != nil {
		t.Fatal(err)
	}
	initial, err := peer.RuntimeProjects(ctx, primary.Tenant, testOwnerBearer)
	if err != nil || len(initial) != 2 || initial[0].ID != primary.Project || initial[1].ID != secondary.Project {
		t.Fatalf("could not enumerate a tenant created before the directory existed: %+v, %v", initial, err)
	}
	third := storage.ProjectKey{Tenant: primary.Tenant, Project: "acceptance"}
	if _, err := writer.CreateRuntimeProject(ctx, third, testOwnerBearer, "review"); err != nil {
		t.Fatal(err)
	}
	root, err := peer.Read(ctx, primary.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	ids, found, err := record[[]string](ctx, root, projectDirectoryKey)
	if err != nil || !found || !slices.Equal(ids, []string{third.Project, primary.Project, secondary.Project}) {
		t.Fatalf("legacy directory was not rebuilt with the new project: %v, %v", ids, err)
	}
	projects, err := peer.RuntimeProjects(ctx, primary.Tenant, testOwnerBearer)
	if err != nil || len(projects) != 3 || projects[0].ID != third.Project || projects[0].UnblockOn != "review" {
		t.Fatalf("Owner listing lost project state or sorting: %+v, %v", projects, err)
	}
	projects, err = peer.RuntimeProjects(ctx, primary.Tenant, testAgentBearer)
	if err != nil || len(projects) != 1 || projects[0].ID != primary.Project {
		t.Fatalf("primary credential listed unauthorized projects: %+v, %v", projects, err)
	}
	change := storage.RuntimeCredentialChange{Tenant: secondary.Tenant, Project: secondary.Project, AgentID: "agent",
		OwnerCredential: testOwnerBearer, Channel: storage.CredentialChannelBoth, Lifetime: time.Hour, NewCredential: secondaryBearer}
	grant, err := writer.PutRuntimeProjectGrant(ctx, change, storage.AgentProjectGrant{Enabled: true, Scope: "read"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.IssueRuntimeCredential(ctx, change); err != nil {
		t.Fatal(err)
	}
	projects, err = peer.RuntimeProjects(ctx, primary.Tenant, secondaryBearer)
	if err != nil || len(projects) != 1 || projects[0].ID != secondary.Project {
		t.Fatalf("project credential did not preserve its project binding: %+v, %v", projects, err)
	}
	if _, err := writer.PutRuntimeProjectGrant(ctx, change, storage.AgentProjectGrant{}, grant.Version); err != nil {
		t.Fatal(err)
	}
	_, err = peer.RuntimeProjects(ctx, primary.Tenant, secondaryBearer)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
}

func TestScyllaArchiveRejectsAnIncompleteProjectDirectory(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	root, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := root.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil || len(image.Projects) != 2 || len(image.Unmapped) != 0 {
		t.Fatalf("valid directory interfered with archive projection: %+v, %v", image.Unmapped, err)
	}
	body, err := json.Marshal([]string{key.Project})
	if err != nil {
		t.Fatal(err)
	}
	damaged, err := root.Apply(ctx, []Mutation{{Key: projectDirectoryKey, Value: body}})
	if err != nil {
		t.Fatal(err)
	}
	archive, err = damaged.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ProjectRuntimeArchive(ctx, archive); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("archive accepted a directory that omits a published project: %v", err)
	}
}

func TestScyllaProjectViewsValidateInputsAndFilterAChange(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	_, err := store.AuthenticateRuntime(ctx, "invalid/tenant", testOwnerBearer)
	assertRuntimeFault(t, err, "VALIDATION")
	_, err = store.RuntimeProjects(ctx, "invalid/tenant", testOwnerBearer)
	assertRuntimeFault(t, err, "VALIDATION")
	_, err = store.RuntimeProjects(ctx, key.Tenant, "invalid-fixture-credential")
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	err = store.CheckRuntimeProjectRead(ctx, storage.ProjectKey{Tenant: key.Tenant}, testOwnerBearer)
	assertRuntimeFault(t, err, "VALIDATION")
	_, err = store.ListRuntimeTasks(ctx, key, testAgentBearer, "invalid/change")
	assertRuntimeFault(t, err, "VALIDATION")
	_, err = store.SnapshotRuntimeProject(ctx, storage.ProjectKey{Tenant: key.Tenant}, testOwnerBearer)
	assertRuntimeFault(t, err, "VALIDATION")
	if _, err := store.CreateRuntimeTasks(ctx, taskBatch(key, testAgentBearer, "manual")); err != nil {
		t.Fatal(err)
	}
	plan := checklistImport(t, key, "board-filter", "- [ ] 1.1 Review board\n", false)
	imported, err := store.ImportRuntimePlan(ctx, plan)
	if err != nil || len(imported) != 1 {
		t.Fatalf("import fixture checklist: %v", err)
	}
	filtered, err := store.ListRuntimeTasks(ctx, key, testAgentBearer, plan.Change)
	if err != nil || len(filtered) != 1 || filtered[0].ID != imported[0].ID {
		t.Fatalf("change filter disagreed with the current task directory: %+v, %v", filtered, err)
	}
}

func TestScyllaProjectViewsFailClosedOnMalformedDirectory(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	root, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.Apply(ctx, []Mutation{
		{Key: projectDirectoryKey, Value: []byte(`"invalid"`)},
		{Key: taskDirectoryKey(key.Project), Value: []byte("-1")},
	}); err != nil {
		t.Fatal(err)
	}
	projects, err := store.RuntimeProjects(ctx, key.Tenant, testOwnerBearer)
	if !errors.Is(err, ErrNodeIntegrity) || len(projects) != 0 {
		t.Fatalf("malformed project directory returned projects: %+v, %v", projects, err)
	}
	rows, err := store.ListRuntimeTasks(ctx, key, testAgentBearer, "")
	if !errors.Is(err, ErrNodeIntegrity) || len(rows) != 0 {
		t.Fatalf("malformed task directory returned task rows: %+v, %v", rows, err)
	}
	board, err := store.SnapshotRuntimeProject(ctx, key, testAgentBearer)
	if !errors.Is(err, ErrNodeIntegrity) || board.Cursor != 0 || len(board.Tasks) != 0 {
		t.Fatalf("malformed task directory returned a partial board: %+v, %v", board, err)
	}
}
