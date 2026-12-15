// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoWorkspaceCheckpointHandoffStreamAndRestore(t *testing.T) {
	ctx, store := testRepo(t, nil)
	const id, project = "workspace-stream", "workspace-project"
	run := fixtureRun(project, id)
	if _, created, err := store.createDispatchedRunWithPolicy(ctx, run, fixtureDispatch(project, id), fixturePolicy("platform", 4)); err != nil || !created {
		t.Fatalf("create workspace fixture: %v", err)
	}
	now := time.Now().UTC()
	first, previous, err := store.BeginWorkspaceUsePreemptingSave(id, now)
	if err != nil || first == "" || previous != "" {
		t.Fatalf("claim foreground workspace: %v", err)
	}
	save, err := store.HandoffWorkspaceUseToSave(id, first, now)
	if err != nil || save == "" || save == first {
		t.Fatalf("handoff workspace save: %v", err)
	}
	second, previous, err := store.BeginWorkspaceUsePreemptingSave(id, now)
	if err != nil || previous != save || second == first || second == "" {
		t.Fatalf("new foreground lease did not preempt old save: %v", err)
	}
	if err := store.SaveWorkspaceCheckpointStream(id, save, now, failIfWorkspaceRead{t}); !errors.Is(err, runstore.ErrWorkspaceInUse) {
		t.Fatalf("obsolete workspace token accepted for upload: %v", err)
	}
	if err := store.FinishWorkspaceUse(id, first, now, nil, "obsolete"); !errors.Is(err, runstore.ErrWorkspaceInUse) {
		t.Fatalf("obsolete foreground could end the replacement lease: %v", err)
	}
	body := bytes.Repeat([]byte("physical-checkpoint-chunk-fixture"), 600_000)
	if len(body) <= 16<<20 {
		t.Fatal("fixture must exceed the single-document limit")
	}
	if err := store.SaveWorkspaceCheckpointStream(id, second, now, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	meta, found := store.WorkspaceCheckpoint(id)
	digest := sha256.Sum256(body)
	if !found || meta.ArchiveID == "" || meta.ArchiveBytes != int64(len(body)) || meta.ArchiveChunks < 2 || meta.SHA256 != hex.EncodeToString(digest[:]) {
		t.Fatal("published checkpoint metadata did not describe its immutable body")
	}
	earlier, err := store.OpenWorkspaceCheckpointArchive(id)
	if err != nil {
		t.Fatal(err)
	}
	defer earlier.Close()
	prefix := make([]byte, 131)
	if _, err := io.ReadFull(earlier, prefix); err != nil {
		t.Fatal(err)
	}
	replacement := []byte("replacement checkpoint generation")
	if err := store.SaveWorkspaceCheckpointStream(id, second, now, bytes.NewReader(replacement)); err != nil {
		t.Fatal(err)
	}
	tail, err := io.ReadAll(earlier)
	if err != nil || !bytes.Equal(append(prefix, tail...), body) {
		t.Fatalf("replacement corrupted the already-open checkpoint: %v", err)
	}
	if err := store.SaveWorkspaceCheckpointStream(id, second, now, emptyWorkspaceReads{}); !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("an empty-read source did not abort staging: %v", err)
	}
	current, err := store.OpenWorkspaceCheckpointArchive(id)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(current)
	_ = current.Close()
	if err != nil || !bytes.Equal(got, replacement) {
		t.Fatalf("failed staging displaced the committed archive: %v", err)
	}
	if err := store.FinishWorkspaceUse(id, second, now, nil, ""); err != nil {
		t.Fatal(err)
	}

	run, found = store.RunState(id)
	if !found {
		t.Fatal("workspace run disappeared")
	}
	run.Status = "failed"
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	settled, found := store.RunState(id)
	if !found {
		t.Fatal("settled workspace run disappeared")
	}
	capture, err := store.BeginWorkspaceCheckpointSave(id, now)
	if err != nil {
		t.Fatal(err)
	}
	idle := settled.UpdatedAt.Add(2 * time.Hour)
	if claimed, err := store.ClaimCheckpointWorkspaceCleanup(id, capture, settled.Revision-1, idle); err != nil || claimed {
		t.Fatalf("stale run revision claimed checkpoint cleanup: %v", err)
	}
	if claimed, err := store.ClaimCheckpointWorkspaceCleanup(id, capture, settled.Revision, idle); err != nil || !claimed {
		t.Fatalf("settled checkpoint could not claim idle cleanup: %v", err)
	}
	if ids, _, err := store.LiveWorkspaceResources(ctx); err != nil || !slices.Contains(ids, id) {
		t.Fatalf("active archive lease did not protect a claimed workspace: %v", err)
	}
	if err := store.FinishWorkspaceCheckpointSave(id, capture, now, now, ""); err != nil {
		t.Fatal(err)
	}
	if ids, _, err := store.LiveWorkspaceResources(ctx); err != nil || slices.Contains(ids, id) {
		t.Fatalf("completed cleanup claim still kept the sandbox live: %v", err)
	}
	restore, err := store.BeginWorkspaceRestore(id, now)
	if err != nil || restore == "" {
		t.Fatalf("claim restore: %v", err)
	}
	if err := store.RestoreCheckpointWorkspaceBinding(id, capture, "obsolete-host", "/obsolete", now); !errors.Is(err, runstore.ErrWorkspaceInUse) {
		t.Fatalf("old save lease published a restored location: %v", err)
	}
	if err := store.RestoreCheckpointWorkspaceBinding(id, restore, "live-host", "/live-workspace", now); err != nil {
		t.Fatal(err)
	}
	if err := store.FinishWorkspaceRestore(id, restore, now, ""); err != nil {
		t.Fatal(err)
	}
	final, found := store.RunState(id)
	meta, live := store.WorkspaceCheckpoint(id)
	if !found || !live || final.WorkspaceHost != "live-host" || final.WorkspaceRoot != "/live-workspace" ||
		!final.WorkspaceCleanedAt.IsZero() || meta.RestoreStatus != "ready" || meta.LeaseToken != "" {
		t.Fatal("restore did not atomically publish the new binding and outcome")
	}
	inline, _, err := store.BeginWorkspaceUsePreemptingSave(id, now)
	if err != nil {
		t.Fatal(err)
	}
	inlineBody := []byte("legacy inline checkpoint")
	if err := store.FinishWorkspaceUse(id, inline, now, inlineBody, ""); err != nil {
		t.Fatal(err)
	}
	if meta, _ := store.WorkspaceCheckpoint(id); meta.LeaseToken != "" || meta.ArchiveBytes != int64(len(inlineBody)) {
		t.Fatal("inline checkpoint completion did not publish the archive and release its lease")
	}
}

func TestMongoWorkspaceMaintenanceFencesCleanupAndDeletion(t *testing.T) {
	ctx, store := testRepo(t, nil)
	const id, project = "workspace-cleanup", "workspace-project"
	run := fixtureRun(project, id)
	now := time.Now().UTC().Truncate(time.Millisecond)
	run.WorkspaceCleanupNotBefore = now.Add(time.Minute)
	run.SandboxID = "legacy-sandbox"
	if _, created, err := store.createDispatchedRunWithPolicy(ctx, run, fixtureDispatch(project, id), fixturePolicy("platform", 4)); err != nil || !created {
		t.Fatalf("create workspace fixture: %v", err)
	}
	if bound, err := store.BindRunWorkspace(id, run.OwnerInstanceID, run.Generation, "worker", "/scratch"); err != nil || !bound {
		t.Fatalf("bind held run workspace: %v", err)
	}
	run, _ = store.RunState(id)
	run.Status = "cancelled"
	run.Nodes["build"].Status = "running"
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	claimAt := now.Add(2 * time.Minute)
	if claimed, err := store.ClaimRunWorkspaceCleanup(id, claimAt); err != nil || claimed {
		t.Fatalf("cleaned a workspace with an active node: %v", err)
	}
	if err := store.DeleteRun(id); !errors.Is(err, runstore.ErrWorkspaceInUse) {
		t.Fatalf("deleted a terminal run whose graph still has an active node: %v", err)
	}
	run, _ = store.RunState(id)
	run.Nodes["build"].Status = "cancelled"
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	if claimed, err := store.ClaimRunWorkspaceCleanup(id, now); err != nil || claimed {
		t.Fatalf("ignored a persisted workspace cleanup hold: %v", err)
	}
	use, _, err := store.BeginWorkspaceUsePreemptingSave(id, now)
	if err != nil {
		t.Fatal(err)
	}
	if claimed, err := store.ClaimRunWorkspaceCleanup(id, claimAt); err != nil || claimed {
		t.Fatalf("cleanup proceeded under a foreground lease: %v", err)
	}
	if err := store.DeleteRun(id); !errors.Is(err, runstore.ErrWorkspaceInUse) {
		t.Fatalf("deleted a run with an unrelated live workspace lease: %v", err)
	}
	if released, err := store.ReleaseAbandonedWorkspaceUse(id, use, time.Now()); err != nil || released {
		t.Fatalf("fresh heartbeat was reaped: %v", err)
	}
	backdated := setFields(bson.D{{Key: "lease_renewed_at", Value: now.Add(-time.Minute)}})
	if _, err := store.db.Collection(workspaceCheckpoints).UpdateOne(ctx, idFilter(id), backdated); err != nil {
		t.Fatal(err)
	}
	if released, err := store.ReleaseAbandonedWorkspaceUse(id, use, time.Now()); err != nil || !released {
		t.Fatalf("silent foreground lease was not reaped: %v", err)
	}

	type claim struct {
		won bool
		err error
	}
	start, outcomes := make(chan struct{}), make(chan claim, 2)
	for range 2 {
		go func() {
			<-start
			won, err := store.ClaimRunWorkspaceCleanup(id, claimAt)
			outcomes <- claim{won, err}
		}()
	}
	close(start)
	first, second := <-outcomes, <-outcomes
	if first.err != nil || second.err != nil || first.won == second.won {
		t.Fatalf("cleanup claim was not exclusive: %+v %+v", first, second)
	}
	run, found := store.RunState(id)
	if !found || !run.WorkspaceCleanedAt.Equal(claimAt) || run.SandboxID != "" {
		t.Fatal("cleanup did not persist the marker and clear the old sandbox")
	}
	if err := store.ActivateRunWorkspace(id, run.OwnerInstanceID, run.Generation); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("settled ownership lease activated a cleaned workspace: %v", err)
	}
	if err := store.ResetSettledRunWorkspaceCleanup(id, claimAt.Add(-time.Second), now); err != nil {
		t.Fatal(err)
	}
	if current, _ := store.RunState(id); !current.WorkspaceCleanedAt.Equal(claimAt) {
		t.Fatal("stale cleanup reset cleared another claimant's marker")
	}
	if err := store.ResetSettledRunWorkspaceCleanup(id, claimAt, now); err != nil {
		t.Fatal(err)
	}
	if current, _ := store.RunState(id); !current.WorkspaceCleanedAt.IsZero() {
		t.Fatal("current cleanup reset did not clear its marker")
	}
	deletion, _, err := store.BeginWorkspaceUsePreemptingSave(id, now)
	if err != nil {
		t.Fatal(err)
	}
	current, _ := store.RunState(id)
	if err := store.ClaimWorkspaceDeletion(id, deletion, current.Revision, now); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteRun(id); err != nil {
		t.Fatal(err)
	}
	if _, found := store.WorkspaceCheckpoint(id); found {
		t.Fatal("run deletion left workspace lease metadata")
	}
}

func TestMongoWorkspaceConsumersExplicitUpgradeFromV11(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 11
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	history, err := readHistory(ctx, db, plans)
	if err != nil || len(history) != prior {
		t.Fatalf("read v11 audit history: %v", err)
	}
	store := &RunsRepo{db: db}
	ws := domain.Run{ID: "legacy-workspace-owner", Kind: domain.RunKindWorkspace, Status: "waiting",
		ExecutionContext: domain.TelemetryContext{ProjectID: "workspace-upgrade-project"}}
	consumer := domain.Run{ID: "legacy-workspace-consumer", Status: "waiting", AdmissionState: "held",
		ExecutionContext: domain.TelemetryContext{ProjectID: ws.ExecutionContext.ProjectID, WorkspaceRunID: ws.ID}}
	released := domain.Run{ID: "legacy-released-consumer", Status: "waiting", AdmissionState: "released",
		ExecutionContext: domain.TelemetryContext{ProjectID: ws.ExecutionContext.ProjectID, WorkspaceRunID: "different-owner"}}
	for _, run := range []domain.Run{ws, consumer, released} {
		if err := store.insertRun(ctx, run, ""); err != nil {
			t.Fatal(err)
		}
	}
	unset := bson.D{{Key: "$unset", Value: bson.D{{Key: "workspace_run_id", Value: ""}}}}
	if updated, err := db.Collection(runSnapshots).UpdateMany(ctx, bson.D{}, unset); err != nil || updated.ModifiedCount != 3 {
		t.Fatalf("create BSON snapshots without v12 projection: %v", err)
	}
	if found, err := store.HasWorkspaceSOPRuns(ws.ID, "waiting"); err != nil || found {
		t.Fatalf("v11 unexpectedly had the new physical workspace projection: %v", err)
	}
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	store, err = OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	upgraded, err := readHistory(ctx, db, plans)
	if err != nil || len(upgraded) != len(plans) || !slices.Equal(upgraded[:prior], history) || upgraded[prior].Version != 12 {
		t.Fatalf("workspace migration did not preserve the v11 ledger: %v", err)
	}
	if found, err := store.HasWorkspaceSOPRuns(ws.ID, "waiting"); err != nil || !found {
		t.Fatalf("the prior checkout consumer was lost during backfill: %v", err)
	}
	if found, err := store.HasWorkspaceSOPRuns(released.ExecutionContext.WorkspaceRunID, "waiting"); err != nil || found {
		t.Fatalf("released waiting run continued to hold the checkout: %v", err)
	}
	if found, err := store.HasWorkspaceSOPRuns(released.ExecutionContext.WorkspaceRunID); err != nil || !found {
		t.Fatalf("released run lost its physical checkout relation: %v", err)
	}
	if found, err := store.HasWorkspaceSOPRuns(""); err != nil || found {
		t.Fatalf("an empty workspace key matched unrelated runs: %v", err)
	}
}

type failIfWorkspaceRead struct{ t *testing.T }

func (f failIfWorkspaceRead) Read([]byte) (int, error) {
	f.t.Fatal("a stale workspace upload consumed its input")
	return 0, io.EOF
}

type emptyWorkspaceReads struct{}

func (emptyWorkspaceReads) Read([]byte) (int, error) { return 0, nil }

func TestMongoRestoredWorkspaceRetentionDoesNotDelayFirstTerminalCleanup(t *testing.T) {
	ctx, store := testRepo(t, nil)
	peer, err := OpenRunsRepo(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"async", "sync"} {
		t.Run(mode, func(t *testing.T) {
			const project = "workspace-retention-project"
			id := "workspace-retention-" + mode
			initial := fixtureRun(project, id)
			run, created, err := store.createDispatchedRunWithPolicy(ctx, initial, fixtureDispatch(project, id), fixturePolicy("platform", 4))
			if err != nil || !created {
				t.Fatalf("create workspace run: %t, %v", created, err)
			}
			run.Status = "succeeded"
			for _, node := range run.Nodes {
				node.Status = "succeeded"
			}
			if err := store.PutRun(run); err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC().Truncate(time.Millisecond)
			use, _, err := store.BeginWorkspaceUsePreemptingSave(id, now)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.MarkWorkspaceFollowUp(id, use, now); err != nil {
				t.Fatal(err)
			}
			if err := store.FinishWorkspaceUse(id, use, now, []byte("original terminal archive"), ""); err != nil {
				t.Fatal(err)
			}
			if claimed, err := peer.ClaimRunWorkspaceCleanup(id, now); err != nil || !claimed {
				t.Fatalf("an archive alone delayed original terminal cleanup: %t, %v", claimed, err)
			}
			var restore string
			if mode == "async" {
				restore, err = store.BeginWorkspaceRestore(id, now)
			} else {
				restore, _, err = store.BeginWorkspaceUsePreemptingSave(id, now)
			}
			if err != nil || restore == "" {
				t.Fatalf("claim restore: %v", err)
			}
			if err := store.MarkWorkspaceFollowUp(id, restore, now); err != nil {
				t.Fatal(err)
			}
			if err := store.RestoreCheckpointWorkspaceBinding(id, restore, "restore-host", "/restore-root", now); err != nil {
				t.Fatal(err)
			}
			if mode == "async" {
				err = store.FinishWorkspaceRestore(id, restore, now, "")
			} else {
				err = store.FinishWorkspaceUse(id, restore, now, nil, "")
			}
			if err != nil {
				t.Fatal(err)
			}
			checkpoint, found := peer.WorkspaceCheckpoint(id)
			if !found || checkpoint.RestoreStatus != "ready" || checkpoint.LeaseToken != "" || checkpoint.ArchiveID == "" {
				t.Fatal("restore did not publish its outcome and release its lease")
			}
			touch := checkpoint.LastUsedAt.Add(time.Minute)
			if err := store.TouchWorkspaceUse(id, touch); err != nil {
				t.Fatal(err)
			}
			if claimed, err := peer.ClaimRunWorkspaceCleanup(id, touch.Add(runstore.WorkspaceFollowUpIdleTTL-time.Second)); err != nil || claimed {
				t.Fatalf("restored workspace lost its idle period after renewed use: %t, %v", claimed, err)
			}
			eligible := touch.Add(runstore.WorkspaceFollowUpIdleTTL)
			if mode == "sync" {
				eligible = touch.Add(time.Second)
				if err := store.ReleaseWorkspace(id, eligible); err != nil {
					t.Fatal(err)
				}
			}
			if claimed, err := peer.ClaimRunWorkspaceCleanup(id, eligible); err != nil || !claimed {
				t.Fatalf("restored workspace did not become reclaimable: %t, %v", claimed, err)
			}
		})
	}
}
