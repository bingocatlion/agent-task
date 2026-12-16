// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

func TestScyllaExecutionNativeWorkspaceCheckpointRework(t *testing.T) {
	for _, stage := range []string{"saved", "saved-only", "expired", "failed"} {
		t.Run(stage, func(t *testing.T) {
			f := testFixedNativeWorkflowWithRework(t, "checkpoint-rework-"+stage, nil, "review", true)
			waiting, _, identity := finishApprovalScript(t, f)
			ticket := f.ticket(t, waiting, FixedAdmissionHeld)
			id := waiting.ID
			runs, peer := f.first.runs, f.peer.runs
			now := time.Now().UTC()
			if err := f.peer.runners.RunnerHeartbeatForSession(coordinatorRunner, f.hash, []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}, domain.RunnerVersionBoundScriptCancellation, true, now, now.Add(time.Minute)); err != nil {
				t.Fatal(err)
			}
			keyspace := strings.Trim(strings.TrimSuffix(peer.table, "."+runCommandTable), `"`)
			bodies, err := OpenCheckpointArchivesRepo(f.ctx, peer.session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			save := func(lease NativeWorkspaceCheckpointLease, body string) NativeWorkspaceCheckpointArchive {
				t.Helper()
				archive := NativeWorkspaceCheckpointArchive{ID: lease.ID, Size: int64(len(body)), SHA256: artifactDigest([]byte(body))}
				if err := bodies.StageCheckpointArchive(f.ctx, id, archive, strings.NewReader(body)); err != nil {
					t.Fatal(err)
				}
				if state, err := peer.FinishNativeWorkspaceCheckpoint(f.ctx, id, lease, &archive, nil); err != nil || state.Status != "saved" {
					t.Fatalf("save %v %v", state, err)
				}
				return archive
			}
			actor := FixedNativeApprovalActor{UserID: f.actor, Login: "fixed-admission-actor"}
			req := domain.RejectRequest{NodeID: "review", Reason: "retry", Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
			reject := func() (domain.Run, error) {
				return peer.RejectFixedNativeRun(f.ctx, id, coordinatorProject, req, actor, f.peerTasks, f.peerBlobs)
			}
			old, err := runs.BeginNativeWorkspaceCheckpoint(f.ctx, id, NativeWorkspaceCapture, f.firstTasks)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := reject(); !errors.Is(err, ErrNativeWorkspaceCheckpointInUse) {
				t.Fatalf("live capture permitted rejection %v", err)
			}
			const original = "immutable first workspace"
			var archive *NativeWorkspaceCheckpointArchive
			var failure error
			switch stage {
			case "saved", "saved-only":
				a := save(old, original)
				archive = &a
			case "expired":
				expireNativeCheckpointLeaseForTest(t, f, id)
				failure = errors.New("interrupted")
			case "failed":
				failure = errors.New("failed")
				if _, err := peer.FinishNativeWorkspaceCheckpoint(f.ctx, id, old, nil, failure); err != nil {
					t.Fatal(err)
				}
			}
			next, err := reject()
			if err != nil || next.ID != id || next.Status != "running" || f.ticket(t, next, FixedAdmissionHeld) != ticket {
				t.Fatalf("rejection changed run or ticket %v", err)
			}
			if _, err := reject(); !errors.Is(err, runstore.ErrRunDecisionStale) {
				t.Fatalf("replayed rejection %v", err)
			}
			stale := func() {
				t.Helper()
				if err := peer.AuthorizeNativeWorkspaceCheckpoint(f.ctx, id, old); !errors.Is(err, ErrNativeWorkspaceCheckpointLeaseLost) {
					t.Fatalf("old transfer authority %v", err)
				}
				if _, err := peer.RenewNativeWorkspaceCheckpoint(f.ctx, id, old); !errors.Is(err, ErrNativeWorkspaceCheckpointLeaseLost) {
					t.Fatalf("old renewal %v", err)
				}
				if _, err := runs.FinishNativeWorkspaceCheckpoint(f.ctx, id, old, archive, failure); !errors.Is(err, ErrNativeWorkspaceCheckpointLeaseLost) {
					t.Fatalf("old completion %v", err)
				}
			}
			stale()
			cmd, err := runs.readNativeCheckpointCommand(f.ctx, id)
			if err != nil || cmd.nativeCheckpoint != nil || cmd.nativeScript == nil || len(cmd.nativeScript.Reworks) != 1 {
				t.Fatalf("missing checkpoint history %v", err)
			}
			prior := cmd.nativeScript.Reworks[0]
			c := prior.Checkpoint
			if c == nil || c.ID != old.ID || c.Generation != old.Generation || c.TaskID != f.task.ID || c.Source != prior.Gate.Source || c.WorkspaceIdentity != identity || c.Abandoned != (stage == "expired") || c.DeadlineMS != 0 || !sameNativeCheckpointArchive(c.Archive, archive) {
				t.Fatal("inconsistent rejected checkpoint")
			}
			if archive == nil {
				if c.State != nativeCheckpointFailed {
					t.Fatal("capture not retired")
				}
				return
			}

			changed := *c
			prior.Checkpoint = &changed
			changed.Source.TaskVersion++
			if prior.validCheckpoint() {
				t.Fatal("changed capture source accepted")
			}
			changed = *c
			changed.TaskID = cmd.nativeScript.TaskID
			if prior.validCheckpoint() {
				t.Fatal("capture moved to successor")
			}
			changed = *c
			changed.WorkspaceIdentity = strings.Repeat("a", 64)
			if prior.validCheckpoint() {
				t.Fatal("changed workspace accepted")
			}
			lease, err := runs.TakeoverFixedWorkerLease(f.ctx, f.fence.FirstClaim, f.fence.Generation, "checkpoint-rework-worker", time.Minute, newFixedRunTestOp(t))
			if err != nil {
				t.Fatal(err)
			}
			script, ok, err := runs.ReadFixedNativeScript(f.ctx, id)
			if err != nil || !ok || script.NodeAttempt != 2 || script.Task.ID == f.task.ID || script.Task.RunnerID != coordinatorRunner || script.Task.ExpectedWorkspaceIdentity != identity {
				t.Fatalf("unbound successor %v", err)
			}
			f.fence, f.task = lease.Fence, script.Task
			again, _, _ := finishApprovalScriptAttempt(t, f, 2, "replacement output")
			if again.ID != id || again.Status != "waiting" || again.Nodes["review"].Attempt != 2 || f.ticket(t, again, FixedAdmissionHeld) != ticket {
				t.Fatal("successor changed run, ticket or gate")
			}
			state, ok, err := peer.ReadNativeWorkspaceCheckpoint(f.ctx, id)
			if err != nil || !ok || state.Status != "idle" || !state.CanCapture || state.Restorable || state.Archive != nil || state.SavedAt != nil {
				t.Fatalf("prior capture exposed %v %v", state, err)
			}
			var replacement NativeWorkspaceCheckpointArchive
			if stage == "saved" {
				fresh, err := runs.BeginNativeWorkspaceCheckpoint(f.ctx, id, NativeWorkspaceCapture, f.firstTasks)
				if err != nil || fresh.Generation != old.Generation+1 || fresh.ID == old.ID || fresh.WorkspaceIdentity != identity || fresh.RunnerID != old.RunnerID {
					t.Fatalf("successor capture %v", err)
				}
				stale()
				if _, err := peer.FinishNativeWorkspaceCheckpoint(f.ctx, id, fresh, archive, nil); !errors.Is(err, ErrNativeWorkspaceCheckpointConflict) {
					t.Fatalf("old archive rebound %v", err)
				}
				replacement = save(fresh, "second workspace")
			}
			decision := domain.HumanDecision{NodeID: "review", Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 2}}
			if approved, err := peer.ApproveFixedNativeRun(f.ctx, id, coordinatorProject, decision, actor, f.peerBlobs); err != nil || approved.Status != "succeeded" {
				t.Fatalf("second approval %v", err)
			}
			cleanupCheckpointFixture(t, f, id, identity)
			checkRetainedCheckpointArchive(t, f, keyspace, stage == "saved")
			if stage == "saved" {
				checkNativeCheckpointRestoreFence(t, f, id, replacement)
			} else if _, err := runs.BeginNativeWorkspaceCheckpoint(f.ctx, id, NativeWorkspaceRestore, nil); !errors.Is(err, ErrNativeWorkspaceCheckpointConflict) {
				t.Fatalf("rejected archive restored after release %v", err)
			}
			stale()
			cmd, err = runs.readNativeCheckpointCommand(f.ctx, id)
			if err != nil || cmd.nativeScript == nil || cmd.nativeScript.lastReworkCheckpoint() == nil || !sameNativeCheckpointWrite(*cmd.nativeScript.lastReworkCheckpoint(), *c) {
				t.Fatalf("lost first checkpoint after restore %v", err)
			}
			reader, err := bodies.OpenCheckpointArchive(f.ctx, id, *archive)
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(reader)
			closeErr := reader.Close()
			if err != nil || closeErr != nil || string(data) != original {
				t.Fatalf("original bytes lost %v %v", err, closeErr)
			}
		})
	}
}

func TestScyllaNativeReworkCheckpointWireAndReverse(t *testing.T) {
	legacy := fixedNativeScriptEvidence{TaskID: "second", RunnerID: "runner", Reworks: []fixedNativeReworkProof{{Script: fixedNativeScriptEvidence{TaskID: "first"}}}}
	plain, err := encodeFixedNativeScriptEvidence(legacy)
	original, _ := json.Marshal(legacy)
	if err != nil || string(plain) != string(original) {
		t.Fatal("legacy encoding changed")
	}
	if got, err := readFixedNativeScriptEvidence(plain); err != nil || got.TaskID != "second" {
		t.Fatalf("legacy read %v", err)
	}
	legacy.Reworks[0].Checkpoint = &nativeWorkspaceCheckpointEvidence{State: nativeCheckpointFailed}
	raw, err := encodeFixedNativeScriptEvidence(legacy)
	if err != nil {
		t.Fatal(err)
	}
	var old fixedNativeScriptEvidence
	if err := json.Unmarshal(raw, &old); err == nil && (old.RunnerID != "" || old.TaskID != "") {
		t.Fatal("legacy decoder could rewrite checkpoint history")
	}
	unwrapped, _ := json.Marshal(legacy)
	if _, err := readFixedNativeScriptEvidence(unwrapped); err == nil {
		t.Fatal("unversioned checkpoint history")
	}
	if _, err := readFixedNativeScriptEvidence([]byte(strings.Replace(string(raw), `"version":2`, `"version":3`, 1))); err == nil {
		t.Fatal("unknown evidence version")
	}
	if err := checkScyllaReverseRework(runCommand{nativeScript: &legacy}, raw, reverseCheckpointInventory{}); !errors.Is(err, errScyllaReverseCheckpointHistory) {
		t.Fatalf("lossy reverse export %v", err)
	}
	row := ScyllaMySQLReverseNativeRow{Columns: []string{`"native_script"`}, Cells: [][]byte{raw}}
	if _, err := readScyllaReconciliationRun(coordinatorProject, row, nil); !errors.Is(err, errScyllaReverseCheckpointHistory) {
		t.Fatalf("lossy reconciliation %v", err)
	}
}
