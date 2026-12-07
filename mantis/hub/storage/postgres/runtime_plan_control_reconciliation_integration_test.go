//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile/codec"
)

func verifyPostgresStageStartRecovery(t *testing.T, writer, peer *Schema, key storage.ProjectKey, owner string) {
	// given
	t.Helper()
	ctx := t.Context()
	const change = "start-stage-recovery"
	const checklist = "- [ ] 1.1 Retain the original stage\n"
	proof := storage.PlanStageFileProof{SHA256: credentialDigest(checklist), Size: len(checklist)}
	input := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: key.Project, Change: change},
		RequestID: "stage-request", FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof}}
	rejected := runnerCommitLoss{transactionStarter: writer.pool}
	_, err := writer.startRuntimePlanStageOn(ctx, rejected, key, owner, input)
	assertPlanControlClaimFault(t, err, "COMMIT_UNKNOWN")
	assertPostgresPlanControlRows(t, peer, key, `SELECT count(*) FROM mantis.plan_stages WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3`, change, 0)
	before := postgresPlanControlEventCount(t, peer, key, storage.PlanStageStartedEvent)
	var original storage.PlanStage
	lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		var err error
		original, err = peer.StartRuntimePlanStage(ctx, key, owner, input)
		if err != nil || original.StageID == "" {
			t.Fatalf("peer could not read the committed stage: %+v (%v)", original, err)
		}
		compile := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
			items, err := codec.Parse([]byte(in.Files["tasks.md"]), false)
			if err != nil || len(items) != 1 {
				t.Fatalf("wrong checklist: %v", err)
			}
			item := items[0]
			return storage.RuntimePlanImport{ProjectKey: key, Change: in.Change, Entries: []codec.Entry{item.Entry}},
				[]storage.ImportFile{{Path: "tasks.md", Document: "tasks.md", SHA256: proof.SHA256}},
				[]storage.ImportTaskDiff{{Key: item.Entry.Key, Line: item.Line, Title: item.Entry.Title}}, nil
		}
		bundle := storage.PlanBundleInput{Project: key.Project, Change: change, Files: map[string]string{"tasks.md": checklist}}
		preview, err := peer.PreviewRuntimePlanBundle(ctx, key, owner, bundle, compile)
		if err != nil {
			t.Fatal(err)
		}
		published, err := peer.ApplyRuntimePlanBundle(ctx, key, owner, storage.ApplyPlanBundleInput{Project: key.Project, Change: change,
			ImportID: preview.ImportID, ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}, compile)
		if err != nil || published.PlanVersion != 1 {
			t.Fatalf("peer did not advance the plan: %+v (%v)", published, err)
		}
	}}

	// when
	recovered, err := writer.startRuntimePlanStageOn(ctx, lost, key, owner, input)

	// then
	if err != nil || recovered != original || recovered.StageID == "" {
		t.Fatalf("lost stage creation reply did not restore the original stage: %+v (%v)", recovered, err)
	}
	assertPostgresPlanControlRows(t, peer, key, `SELECT count(*) FROM mantis.plan_stages WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3`, change, 1)
	if after := postgresPlanControlEventCount(t, peer, key, storage.PlanStageStartedEvent); after != before+1 {
		t.Fatalf("stage recovery produced %d events", after-before)
	}
	release := holdProjectDuringLeaseReadback(t, peer, key)
	defer release()
	replayCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	replayed, err := writer.StartRuntimePlanStage(replayCtx, key, owner, input)
	if err != nil || replayed != original {
		t.Fatalf("stage receipt was blocked by the project writer: %+v (%v)", replayed, err)
	}
	input.Bundle.Goal = "Changed goal"
	_, err = writer.StartRuntimePlanStage(replayCtx, key, owner, input)
	assertPlanControlClaimFault(t, err, "CONFLICT")
	t.Log("PostgreSQL recovered the original stage after a peer advanced the plan")
}

func verifyPostgresConflictReviewRecovery(t *testing.T, writer, peer *Schema, key storage.ProjectKey, owner string) {
	// given
	t.Helper()
	ctx := t.Context()
	const change = "review-conflict-recovery"
	conflict := storage.PlanImportConflict{ID: "original-conflict", Phase: "apply", SourceID: "preview", Code: "VERSION_CONFLICT", Message: "Inspect the current plan."}
	observe := func() {
		t.Helper()
		if err := peer.RecordRuntimePlanConflict(ctx, key, owner, change, conflict); err != nil {
			t.Fatal(err)
		}
	}
	pending := func(want int) {
		t.Helper()
		items, err := peer.ListRuntimePlanConflicts(ctx, key, owner, change)
		if err != nil || len(items) != want || (want == 1 && items[0].ID != conflict.ID) {
			t.Fatalf("expected %d pending conflicts: %+v (%v)", want, items, err)
		}
	}
	observe()
	input := storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Project: key.Project, Change: change},
		ID: conflict.ID, RequestID: "review-once"}
	before := postgresPlanControlEventCount(t, peer, key, storage.PlanConflictReviewEvent)
	rejected := runnerCommitLoss{transactionStarter: writer.pool}
	assertPlanControlClaimFault(t, writer.reviewRuntimePlanConflictOn(ctx, rejected, key, owner, input), "COMMIT_UNKNOWN")
	pending(1)
	lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		pending(0)
		observe()
		pending(1)
	}}

	// when
	err := writer.reviewRuntimePlanConflictOn(ctx, lost, key, owner, input)

	// then
	if err != nil {
		t.Fatalf("lost review reply did not restore the original acknowledgement: %v", err)
	}
	pending(1)
	if after := postgresPlanControlEventCount(t, peer, key, storage.PlanConflictReviewEvent); after != before+1 {
		t.Fatalf("review recovery produced %d events", after-before)
	}
	release := holdProjectDuringLeaseReadback(t, peer, key)
	defer release()
	replayCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := writer.ReviewRuntimePlanConflict(replayCtx, key, owner, input); err != nil {
		t.Fatalf("review receipt was blocked by the project writer: %v", err)
	}
	input.ID = "different-conflict"
	assertPlanControlClaimFault(t, writer.ReviewRuntimePlanConflict(replayCtx, key, owner, input), "CONFLICT")
	release()
	pending(1)
	if after := postgresPlanControlEventCount(t, peer, key, storage.PlanConflictReviewEvent); after != before+1 {
		t.Fatalf("review replay produced %d events", after-before)
	}
	t.Log("PostgreSQL acknowledged the original review and kept the recurring conflict pending")
}

func verifyPostgresConflictObservationRecovery(t *testing.T, writer, peer *Schema, key storage.ProjectKey, owner string) {
	t.Helper()
	ctx := t.Context()
	const change = "conflict-observation-recovery"
	conflict := storage.PlanImportConflict{ID: "recurring-conflict", Phase: "apply", SourceID: "preview", Code: "VERSION_CONFLICT", Message: "Inspect the current plan."}
	review := storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Project: key.Project, Change: change},
		ID: conflict.ID, RequestID: "review-observed-conflict"}
	before := postgresPlanControlEventCount(t, peer, key, storage.PlanConflictReviewEvent)
	readbackCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var release func()
	lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		if err := peer.ReviewRuntimePlanConflict(ctx, key, owner, review); err != nil {
			t.Fatal(err)
		}
		release = holdProjectDuringLeaseReadback(t, peer, key)
	}}
	if err := writer.recordRuntimePlanConflictOn(readbackCtx, lost, key, owner, change, conflict); err != nil {
		t.Fatalf("committed conflict observation was not confirmed after the peer reviewed it: %v", err)
	}
	release()
	pending, err := peer.ListRuntimePlanConflicts(ctx, key, owner, change)
	if err != nil || len(pending) != 0 || postgresPlanControlEventCount(t, peer, key, storage.PlanConflictReviewEvent) != before+1 {
		t.Fatalf("reconciliation reopened the reviewed conflict or reproduced its event: pending=%d (%v)", len(pending), err)
	}

	rolledBack := runnerCommitLoss{transactionStarter: writer.pool}
	err = writer.recordRuntimePlanConflictOn(ctx, rolledBack, key, owner, change, conflict)
	assertPlanControlClaimFault(t, err, "COMMIT_UNKNOWN")
	pending, err = peer.ListRuntimePlanConflicts(ctx, key, owner, change)
	if err != nil || len(pending) != 0 {
		t.Fatalf("a rolled-back observation reopened the original conflict: pending=%d (%v)", len(pending), err)
	}

	newer := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		if err := peer.RecordRuntimePlanConflict(ctx, key, owner, change, conflict); err != nil {
			t.Fatal(err)
		}
	}}
	err = writer.recordRuntimePlanConflictOn(ctx, newer, key, owner, change, conflict)
	assertPlanControlClaimFault(t, err, "COMMIT_UNKNOWN")
	if err := peer.ReviewRuntimePlanConflict(ctx, key, owner, review); err != nil {
		t.Fatal(err)
	}
	pending, err = peer.ListRuntimePlanConflicts(ctx, key, owner, change)
	if err != nil || len(pending) != 1 || pending[0].ID != conflict.ID || pending[0].Message != conflict.Message ||
		postgresPlanControlEventCount(t, peer, key, storage.PlanConflictReviewEvent) != before+1 {
		t.Fatalf("the original review or observation affected a newer observation: pending=%d (%v)", len(pending), err)
	}
	t.Log("PostgreSQL confirmed the original conflict under the project write lock and distinguished a rollback and a newer observation")
}

func postgresPlanControlEventCount(t *testing.T, peer *Schema, key storage.ProjectKey, kind string) int {
	t.Helper()
	var count int
	if err := peer.pool.QueryRow(t.Context(), `SELECT count(*) FROM mantis.project_events
		WHERE tenant_id=$1 AND project_id=$2 AND kind=$3`, key.Tenant, key.Project, kind).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func assertPostgresPlanControlRows(t *testing.T, peer *Schema, key storage.ProjectKey, query, change string, want int) {
	t.Helper()
	var count int
	if err := peer.pool.QueryRow(t.Context(), query, key.Tenant, key.Project, change).Scan(&count); err != nil || count != want {
		t.Fatalf("expected %d control rows: %d (%v)", want, count, err)
	}
}

func assertPlanControlClaimFault(t *testing.T, err error, code string) {
	t.Helper()
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != code {
		t.Fatalf("expected %s, got %v", code, err)
	}
}
