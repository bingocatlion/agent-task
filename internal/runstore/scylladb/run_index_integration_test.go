// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

func testScyllaRunIndex(t *testing.T) (context.Context, *RunsRepo, *RunsRepo) {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	open := func(connection *gocql.Session) *RunsRepo {
		t.Helper()
		store, err := OpenRunsRepo(ctx, connection, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	return ctx, open(session), open(peer)
}

func saveIndexFixture(t *testing.T, ctx context.Context, store *RunsRepo, project, key, status string,
	responsible int64,
) (domain.Run, runstore.Dispatch) {
	t.Helper()
	dispatch := runstore.Dispatch{ProjectID: project, DispatchKey: key, Fingerprint: strings.Repeat("a", 64)}
	proposal := scyllaRunFixture(project)
	proposal.ExecutionContext.ResponsibleUserID, proposal.Status = responsible, status
	proposal.WorkflowSnapshot.ProjectID = "workflow-definition-origin"
	proposal.WorkflowSnapshot.Nodes[0].Script = "printf private-workflow-definition-body"
	proposal.Input = strings.Repeat("a", 700)
	run, saved, err := store.CreateDispatchedRunContext(ctx, proposal, dispatch)
	if err != nil || !saved {
		t.Fatalf("create indexed run: saved=%t err=%v", saved, err)
	}
	return run, dispatch
}

func checkListRunIDs(t *testing.T, runs []domain.Run, err error, ids ...string) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(runs))
	for _, run := range runs {
		got = append(got, run.ID)
	}
	if !slices.Equal(got, ids) {
		t.Fatalf("run order and scope got %v, want %v", got, ids)
	}
}

func TestScyllaExecutionWorkflowReferencesIncludeQueuedAndOldRuns(t *testing.T) {
	_, first, peer := testScyllaRunIndex(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	const wanted = "reference-loop"
	create := func(ctx context.Context, project, key, workflow, status string) (domain.Run, error) {
		proposal := scyllaRunFixture(project)
		proposal.WorkflowID, proposal.WorkflowSnapshot.ID = workflow, workflow
		proposal.Status = status
		dispatch := runstore.Dispatch{ProjectID: project, DispatchKey: key, Fingerprint: strings.Repeat("b", 64)}
		run, saved, err := first.CreateDispatchedRunContext(ctx, proposal, dispatch)
		if err != nil {
			return domain.Run{}, err
		}
		if !saved {
			return domain.Run{}, fmt.Errorf("workflow reference fixture %q was not created", key)
		}
		return run, nil
	}
	oldest, err := create(ctx, "reference-project-a", "old-queued", wanted, "queued")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := create(ctx, "reference-project-a", "old-running", wanted, "running"); err != nil {
		t.Fatal(err)
	}
	for _, seed := range []struct{ key, status, nodeStatus string }{
		{"foreign-reference", "waiting", "waiting_approval"},
		{"completed-reference", "succeeded", "succeeded"},
	} {
		run, err := create(ctx, "reference-project-b", seed.key, wanted, "running")
		if err != nil {
			t.Fatal(err)
		}
		if err := first.TryAcquireRunLease(run.ID, "reference-index-worker", 0, 30*time.Second); err != nil {
			t.Fatal(err)
		}
		progress, found := first.RunState(run.ID)
		if !found {
			t.Fatalf("missing leased reference fixture %s", run.ID)
		}
		progress.Status = seed.status
		progress.Nodes["gate"].Status, progress.Nodes["gate"].Attempt = seed.nodeStatus, 1
		if err := first.PutRun(progress); err != nil {
			t.Fatal(err)
		}
	}
	// More recent eligible runs must not hide older references behind the
	// normal API's fixed-size run listing.
	group, batch := errgroup.WithContext(ctx)
	group.SetLimit(6)
	for i := 0; i < fixedRunIndexLimit; i++ {
		group.Go(func() error {
			_, err := create(batch, "reference-project-b", fmt.Sprintf("recent-%04d", i), "other-loop", "running")
			return err
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}
	visible, err := peer.ListExecutionRunHeaders(ctx, nil, 0)
	if err != nil || len(visible) != fixedRunIndexLimit || slices.ContainsFunc(visible, func(run domain.Run) bool { return run.ID == oldest.ID }) {
		t.Fatalf("fixture does not exercise history beyond the run listing: %d, %v", len(visible), err)
	}
	count, err := peer.ActiveWorkflowRunCount(ctx, wanted)
	if err != nil || count != 3 {
		t.Fatalf("expected the queued and two active references across both projects, got %d, %v", count, err)
	}
	count, err = peer.ActiveWorkflowRunCount(ctx, "missing-workflow")
	if err != nil || count != 0 {
		t.Fatalf("a different workflow was reported as a reference: %d, %v", count, err)
	}
}

func TestScyllaExecutionRunIndexHeadersAndProjectViews(t *testing.T) {
	ctx, first, peer := testScyllaRunIndex(t)
	const projectA, projectB = "run-project-a", "run-project-b"
	old, _ := saveIndexFixture(t, ctx, first, projectA, "old", "running", 12)
	other, _ := saveIndexFixture(t, ctx, peer, projectB, "foreign", "running", 12)
	latest, dispatch := saveIndexFixture(t, ctx, first, projectA, "later", "queued", 9)

	global, err := peer.ListExecutionRunHeaders(ctx, nil, 0)
	checkListRunIDs(t, global, err, latest.ID, other.ID, old.ID)
	scoped, err := peer.ListExecutionRunHeaders(ctx, []string{projectA, projectA}, 0)
	checkListRunIDs(t, scoped, err, latest.ID, old.ID)
	mine, err := peer.ListExecutionRunHeaders(ctx, []string{projectA}, 12)
	checkListRunIDs(t, mine, err, old.ID)
	empty, err := peer.ListExecutionRunHeaders(ctx, []string{}, 0)
	checkListRunIDs(t, empty, err)
	missing, err := peer.ListExecutionRunHeaders(ctx, []string{"absent-project"}, 0)
	checkListRunIDs(t, missing, err)
	if !latest.CreatedAt.After(other.CreatedAt) || global[0].Status != "queued" || !global[0].CreatedAt.Equal(latest.CreatedAt) {
		t.Fatal("workbench projection did not use authoritative status and creation time")
	}

	malformed := "run-sc-illegal"
	unreserved, err := RunIDForDispatch(projectA, "unreserved")
	if err != nil {
		t.Fatal(err)
	}
	if access, found, err := peer.RunAccess(latest.ID); err != nil || !found || access.ProjectID != projectA || access.ResponsibleUserID != 9 || access.PersonalWorkspace {
		t.Fatalf("point authorization scope omitted or different: found=%t err=%v", found, err)
	}
	all, err := peer.RunAccesses([]string{latest.ID, malformed, other.ID, unreserved, latest.ID})
	if err != nil || len(all) != 2 || all[latest.ID].ProjectID != projectA || all[other.ID].ProjectID != projectB {
		t.Fatalf("batched authorization scope did not derive from exact commands: %v", err)
	}
	projects, err := first.RunProjectIDs([]string{other.ID, old.ID, malformed, unreserved})
	if err != nil || len(projects) != 2 || projects[old.ID] != projectA || projects[other.ID] != projectB {
		t.Fatalf("run scope mapping used unexpected project or phantom identity: %v", err)
	}
	workflowProject, err := peer.RunWorkflowProjectID(latest.ID)
	if err != nil || workflowProject != "workflow-definition-origin" {
		t.Fatalf("workflow origin was replaced by execution scope: %q %v", workflowProject, err)
	}
	header, err := peer.RunHeader(latest.ID)
	if err != nil || header.ID != latest.ID || len(header.Nodes)+len(header.Events)+len(header.Artifacts) != 0 ||
		header.WorkflowSnapshot.Nodes[0].ID != latest.WorkflowSnapshot.Nodes[0].ID || header.WorkflowSnapshot.Nodes[0].Script != "" ||
		len(header.Input) >= len(latest.Input) {
		t.Fatalf("run header omitted scope or hydrated heavy graph bodies: %v", err)
	}
	nodes, err := peer.RunWithNodes(latest.ID)
	if err != nil || nodes.Nodes["gate"] == nil || len(nodes.Events) != 0 || len(nodes.Artifacts) != 0 {
		t.Fatalf("node detail lost the graph or loaded unrelated collections: %v", err)
	}
	detail, found := peer.RunView(latest.ID)
	if !found || detail.ID != latest.ID || detail.Input != latest.Input || detail.Nodes["gate"] == nil ||
		detail.WorkflowSnapshot.Nodes[0].Script != latest.WorkflowSnapshot.Nodes[0].Script {
		t.Fatal("run detail must retain the real graph rather than displaying its compact header")
	}
	if missing, err := peer.RunHeader(unreserved); err != nil || missing.ID != "" {
		t.Fatalf("unreserved command was visible to point reader: %v", err)
	}
	if existing, err := peer.RunForDispatch(projectA, dispatch.DispatchKey, dispatch.Fingerprint); err != nil || existing.ID != latest.ID {
		t.Fatalf("new projections changed the dispatch receipt: %v", err)
	}
}

func TestScyllaExecutionRunIndexSkipsUncommittedAndStaleCandidates(t *testing.T) {
	ctx, first, peer := testScyllaRunIndex(t)
	const project = "bounded-run-history"
	current, _ := saveIndexFixture(t, ctx, first, project, "new", "running", 42)
	before := current.CreatedAt.AddDate(0, -2, 0).UTC()
	older := seedDatedIndexFixture(t, ctx, first, project, "old-same-time-1", before)
	secondOld := seedDatedIndexFixture(t, ctx, peer, project, "old-same-time-2", before)

	// Publish only a candidate for a proposed dispatch. A seal competes
	// with the missing authority row and cannot expose the staged run.
	key := "staged-sealed"
	orphanID, err := RunIDForDispatch(project, key)
	if err != nil {
		t.Fatal(err)
	}
	orphan, err := initialRun(orphanID, project, scyllaRunFixture(project))
	if err != nil {
		t.Fatal(err)
	}
	orphanAddress, _ := commandAddress(orphanID)
	if err := first.stageRunIndex(ctx, runCommand{address: orphanAddress, projectID: project, key: key, state: commandActive, run: orphan}); err != nil {
		t.Fatal(err)
	}
	id, _ := commandAddress(current.ID)
	shard, _ := runIndexShard(id, runIndexProjectShards)
	nonOwnerScope := runIndexProjectPrefix + "not-the-original-scope"
	wrong := []runIndexPartition{
		{scope: runIndexProjectPrefix + project, shard: shard, month: runIndexMonth(current.CreatedAt.UnixNano())},
		{scope: nonOwnerScope, shard: shard, month: runIndexMonth(current.CreatedAt.UnixNano())},
	}
	for _, partition := range wrong {
		if err := peer.query(ctx, "INSERT INTO "+peer.indexBuckets+" (scope,shard,month) VALUES (?,?,?)",
			partition.scope, partition.shard, partition.month).Consistency(gocql.LocalQuorum).Exec(); err != nil {
			t.Fatal(err)
		}
	}
	if err := peer.query(ctx, "INSERT INTO "+peer.index+" (scope,shard,month,created_at_ns,command_id) VALUES (?,?,?,?,?)",
		wrong[1].scope, wrong[1].shard, wrong[1].month, current.CreatedAt.UnixNano(), id).
		Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	// More than two query pages of stale timestamps precede the real
	// candidate in the same shard. None may consume a result position.
	for offset := int64(1); offset <= 70; offset++ {
		partition := wrong[0]
		ns := current.CreatedAt.UnixNano() + offset
		if err := peer.query(ctx, "INSERT INTO "+peer.index+" (scope,shard,month,created_at_ns,command_id) VALUES (?,?,?,?,?)",
			partition.scope, partition.shard, partition.month, ns, id).Consistency(gocql.LocalQuorum).Exec(); err != nil {
			t.Fatal(err)
		}
	}

	pair := []string{older.ID, secondOld.ID}
	slices.Sort(pair)
	expected := append([]string{current.ID}, pair...)
	list, err := peer.ListExecutionRunHeaders(ctx, []string{project}, 0)
	checkListRunIDs(t, list, err, expected...)
	if _, err := peer.SealRunDispatch(project, key); err != runstore.ErrRunDispatchSealed {
		t.Fatalf("staged candidate changed create/seal protocol: %v", err)
	}
	list, err = peer.ListExecutionRunHeaders(ctx, nil, 0)
	checkListRunIDs(t, list, err, expected...)
	list, err = first.ListExecutionRunHeaders(ctx, []string{"not-the-original-scope"}, 0)
	checkListRunIDs(t, list, err)

	metrics := &ExecutionRunHTTPRepo{RunsRepo: peer}
	for _, projects := range [][]string{nil, {project, project}} {
		rows, err := metrics.FixedWorkflowMetrics(ctx, projects, nil)
		if err != nil || len(rows) != 1 || rows[0].TotalRuns != 3 || len(rows[0].RecentRuns) != 3 ||
			rows[0].RecentRuns[0].ID != current.ID || rows[0].RecentRuns[1].ID != pair[1] || rows[0].RecentRuns[2].ID != pair[0] {
			t.Fatalf("metrics included stale candidates or lost history: %+v err=%v", rows, err)
		}
	}
	for _, projects := range [][]string{{}, {"not-the-original-scope"}} {
		if rows, err := metrics.FixedWorkflowMetrics(ctx, projects, nil); err != nil || len(rows) != 0 {
			t.Fatalf("scope %v: %+v err=%v", projects, rows, err)
		}
	}
	filtered, err := first.readRunIndexMonth(ctx, []*runIndexPartition{&wrong[0]}, 42, 1)
	checkListRunIDs(t, filtered, err, current.ID)
	if access, found, err := first.RunAccess(orphanID); err != nil || found || access.ID != "" {
		t.Fatalf("sealed candidate authorized a nonexistent run: found=%t err=%v", found, err)
	}
}

func seedDatedIndexFixture(t *testing.T, ctx context.Context, store *RunsRepo, project, key string,
	created time.Time,
) domain.Run {
	t.Helper()
	id, err := RunIDForDispatch(project, key)
	if err != nil {
		t.Fatal(err)
	}
	original, err := initialRun(id, project, scyllaRunFixture(project))
	if err != nil {
		t.Fatal(err)
	}
	original.CreatedAt, original.UpdatedAt = created, created
	body, err := encodeRunGraph(original)
	if err != nil {
		t.Fatal(err)
	}
	header, err := encodeRunHeader(original)
	if err != nil {
		t.Fatal(err)
	}
	address, _ := commandAddress(id)
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.stageRunIndex(ctx, runCommand{address: address, projectID: project, key: key, state: commandActive, run: original}); err != nil {
		t.Fatal(err)
	}
	stmt := "INSERT INTO " + store.table + " (command_id,project_id,dispatch_key,fingerprint,command_state,command_version," +
		"operation_id,run_status,lease_owner,lease_generation,lease_until_ms,run_payload,run_header) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) IF NOT EXISTS"
	ok, err := store.cas(ctx, stmt, address, project, key, strings.Repeat("b", 64), commandActive, int64(1),
		op, original.Status, "", int64(0), int64(0), body, header)
	if err != nil || !ok {
		t.Fatalf("create fixed-time test authority: applied=%t err=%v", ok, err)
	}
	return original
}

func TestScyllaExecutionRunIndexUpdatesOnlyWithGraphCAS(t *testing.T) {
	ctx, first, peer := testScyllaRunIndex(t)
	const project = "run-index-lifecycle"
	run, dispatch := saveIndexFixture(t, ctx, first, project, "lease-audit", "running", 9)
	queued, _ := saveIndexFixture(t, ctx, first, project, "not-yet-recoverable", "queued", 9)
	if run.AdmissionState != "" {
		t.Fatal("raw run fixture unexpectedly obtained scheduling admission")
	}
	audit, err := peer.ListRecoverableRunAudit(ctx)
	checkListRunIDs(t, audit, err, run.ID)
	if audit[0].AdmissionState != "" {
		t.Fatal("recovery audit fabricated execution admission for a legacy-style run")
	}
	addr, _ := commandAddress(run.ID)
	readRaw := func() (graph, header []byte, graphWrite, headerWrite int64) {
		t.Helper()
		if err := first.query(ctx, "SELECT run_payload,run_header,WRITETIME(run_payload),WRITETIME(run_header) FROM "+
			first.table+" WHERE command_id=?", addr).Consistency(gocql.LocalSerial).
			Scan(&graph, &header, &graphWrite, &headerWrite); err != nil {
			t.Fatal(err)
		}
		return
	}
	oldGraph, oldHeader, oldGraphWrite, oldHeaderWrite := readRaw()
	if len(oldHeader) >= len(oldGraph) || oldGraphWrite <= 0 || oldHeaderWrite <= 0 {
		t.Fatal("v8 initial command did not store a separate compact header with its graph")
	}

	if err := first.TryAcquireRunLease(run.ID, "worker-a", 0, 15*time.Second); err != nil {
		t.Fatal(err)
	}
	held, err := peer.RunHeader(run.ID)
	if err != nil || held.OwnerInstanceID != "worker-a" || held.Generation != 1 {
		t.Fatalf("header did not overlay current lease: %v", err)
	}
	if err := peer.RenewRunLease(run.ID, "worker-a", held.Generation, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	afterGraph, afterHeader, afterGraphWrite, afterHeaderWrite := readRaw()
	if afterGraphWrite != oldGraphWrite || afterHeaderWrite != oldHeaderWrite ||
		!bytes.Equal(oldGraph, afterGraph) || !bytes.Equal(oldHeader, afterHeader) {
		t.Fatal("lease-only writes rewrote run evidence or the compact header")
	}

	// Exact-key replay must still work even if the secondary writer cannot
	// reach its table. No candidate restaging belongs in the replay path.
	commandOnly := *peer
	commandOnly.index = "missing_run_index_for_replay"
	proposal := scyllaRunFixture(project)
	replayed, created, err := commandOnly.CreateDispatchedRunContext(ctx, proposal, dispatch)
	if err != nil || created || replayed.ID != run.ID {
		t.Fatalf("exact replay depended on a secondary projection write: %v", err)
	}

	progress, found := peer.RunState(run.ID)
	if !found {
		t.Fatal("leased graph is missing")
	}
	progress.Status, progress.Nodes["gate"].Status = "waiting", "waiting_approval"
	if err := first.PutRun(progress); err != nil {
		t.Fatal(err)
	}
	list, err := peer.ListExecutionRunHeaders(ctx, []string{project}, 0)
	checkListRunIDs(t, list, err, queued.ID, run.ID)
	if list[1].Revision != progress.Revision+1 || list[1].Status != "waiting" {
		t.Fatal("list failed to reflect the latest authoritative graph transition")
	}
	audit, err = peer.ListRecoverableRunAudit(ctx)
	checkListRunIDs(t, audit, err, run.ID)
	if audit[0].Status != "waiting" {
		t.Fatal("recovery audit did not reflect the latest committed state")
	}

	finished, found := peer.RunState(run.ID)
	if !found {
		t.Fatal("waiting authority disappeared")
	}
	finished.Status, finished.Nodes["gate"].Status = "succeeded", "succeeded"
	if err := first.PutRun(finished); err != nil {
		t.Fatal(err)
	}
	audit, err = peer.ListRecoverableRunAudit(ctx)
	checkListRunIDs(t, audit, err)
	if err := first.DeleteRun(run.ID); err != nil {
		t.Fatal(err)
	}
	// Pre-v8 tombstones have no header to backfill; simulate that physical
	// shape without touching the preserved run evidence.
	if err := first.query(ctx, "DELETE run_header FROM "+first.table+" WHERE command_id=?", addr).
		Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	if access, found, err := peer.RunAccess(run.ID); err != nil || found || access.ID != "" {
		t.Fatalf("legacy tombstone was visible or treated as corrupt header: found=%t err=%v", found, err)
	}
	if header, err := peer.RunHeader(run.ID); err != nil || header.ID != "" {
		t.Fatalf("legacy tombstone exposed a run header: %v", err)
	}
	list, err = peer.ListExecutionRunHeaders(ctx, []string{project}, 0)
	checkListRunIDs(t, list, err, queued.ID)
	if _, err := peer.RunForDispatch(project, dispatch.DispatchKey, dispatch.Fingerprint); err != runstore.ErrRunDispatchDeleted {
		t.Fatalf("suppressed list tombstone lost its exact command evidence: %v", err)
	}
}
