// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func verifyPostgresTaskReviewReadback(t *testing.T, writer, peer *Schema, key storage.ProjectKey, owner, builder, reviewer string) {
	t.Helper()
	store := &taskStore{pool: writer.pool}
	t.Run("rejection receipt survives a newer approval", func(t *testing.T) {
		ctx := t.Context()
		in := seedPostgresReviewReadback(t, writer, key, "review-replaced", reviewer)
		out, err := store.reviewOn(ctx, runnerCommitLoss{transactionStarter: writer.pool}, in)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if out.Task != nil || out.TaskID != "" {
			t.Fatalf("unconfirmed approval returned task state: %+v", out)
		}
		assertPostgresReviewState(t, peer, in, "review", 1, 0, 0, 0)
		in.Verdict, in.Note = "reject", "Rework the missing case"
		var original storage.TaskReviewResult
		got, err := store.reviewOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			var err error
			original, err = peer.TaskReviews().Review(ctx, in)
			if err != nil || original.Status != "todo" {
				t.Fatalf("peer could not read the original rejection: %+v (%v)", original, err)
			}
			resubmitPostgresReviewFixture(t, peer, key, in.TaskID, builder)
			next := in
			next.RequestID, next.Verdict, next.Note, next.Revision = "newer-review", "approve", "", 2
			if result, err := peer.TaskReviews().Review(ctx, next); err != nil || result.Status != "done" {
				t.Fatalf("peer could not approve the new revision: %+v (%v)", result, err)
			}
		}}, in)
		if err != nil || !reflect.DeepEqual(got, original) || got.Revision != 1 {
			t.Fatalf("lost review reply did not recover the original rejection: %+v (%v)", got, err)
		}
		assertPostgresReviewState(t, peer, in, "done", 2, 1, 1, 2)
		in.Verdict = "approve"
		_, err = peer.TaskReviews().Review(ctx, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReviewState(t, peer, in, "done", 2, 1, 1, 2)
	})

	t.Run("removed Reviewer cannot recover the approval", func(t *testing.T) {
		ctx := t.Context()
		in := seedPostgresReviewReadback(t, writer, key, "review-revoked", reviewer)
		setReviewer := func(ctx context.Context, enabled bool) error {
			_, err := peer.pool.Exec(ctx, `UPDATE mantis.project_grants SET reviewer=$3
				WHERE tenant_id=$1 AND project_id=$2 AND agent_id='reviewer'`, key.Tenant, key.Project, enabled)
			return err
		}
		t.Cleanup(func() {
			if err := setReviewer(context.WithoutCancel(ctx), true); err != nil {
				t.Error(err)
			}
		})
		out, err := store.reviewOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			if err := setReviewer(ctx, false); err != nil {
				t.Fatal(err)
			}
		}}, in)
		assertPostgresReviewFault(t, err, "FORBIDDEN")
		if out.Task != nil || out.TaskID != "" {
			t.Fatalf("the former Reviewer recovered restricted task data: %+v", out)
		}
		assertPostgresReviewState(t, peer, in, "done", 1, 1, 0, 1)
	})

	t.Run("cancelled caller can explicitly recover a committed approval", func(t *testing.T) {
		in := seedPostgresReviewReadback(t, writer, key, "review-cancelled", owner)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		out, err := store.reviewOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: cancel}, in)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if out.Task != nil || out.TaskID != "" {
			t.Fatalf("the cancelled request returned task data: %+v", out)
		}
		got, err := peer.TaskReviews().Review(t.Context(), in)
		if err != nil || got.Status != "done" || got.Revision != 1 || got.Task == nil {
			t.Fatalf("explicit review replay failed: %+v (%v)", got, err)
		}
		assertPostgresReviewState(t, peer, in, "done", 1, 1, 0, 1)
	})
}

func seedPostgresReviewReadback(t *testing.T, writer *Schema, key storage.ProjectKey, id, reviewer string) storage.TaskReview {
	t.Helper()
	if _, err := writer.pool.Exec(t.Context(), `INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,
		source,position,status,submission_revision,submitted_by)
		VALUES ($1,$2,$3,$3,'1','Review fixture','fixture','openspec',1,'review',1,'builder')`, key.Tenant, key.Project, id); err != nil {
		t.Fatal(err)
	}
	return storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: id, Credential: reviewer},
		Verdict: "approve", Revision: 1, RequestID: id}
}

func resubmitPostgresReviewFixture(t *testing.T, peer *Schema, key storage.ProjectKey, id, credential string) {
	t.Helper()
	ctx := t.Context()
	lease, err := peer.TaskClaims().Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: id, Credential: credential})
	if err != nil || lease == nil {
		t.Fatalf("peer could not claim the rework: %v", err)
	}
	if _, err := peer.TaskLeases().Handoff(ctx, storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{
		TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: id, Credential: credential}, ClaimToken: lease.Token,
		LeaseGeneration: lease.LeaseGeneration}, ToStatus: "review", Note: "Rework completed", RequestID: "submit-rework"}); err != nil {
		t.Fatal(err)
	}
}

func assertPostgresReviewState(t *testing.T, peer *Schema, in storage.TaskReview, status string, revision, approvals, rejections, outboxRevision int) {
	t.Helper()
	var current string
	var currentRevision, approve, reject, outbox int
	err := peer.pool.QueryRow(t.Context(), `SELECT status,submission_revision,
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND kind='review_approve'),
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND kind='review_reject'),
		COALESCE((SELECT submission_revision FROM mantis.writeback_outbox WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3),0)
		FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, in.Tenant, in.Project, in.TaskID).
		Scan(&current, &currentRevision, &approve, &reject, &outbox)
	if err != nil || current != status || currentRevision != revision || approve != approvals || reject != rejections || outbox != outboxRevision {
		t.Fatalf("unexpected review state: status=%s revision=%d approvals=%d rejections=%d writeback_revision=%d (%v)",
			current, currentRevision, approve, reject, outbox, err)
	}
}

func assertPostgresReviewFault(t *testing.T, err error, code string) {
	t.Helper()
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != code {
		t.Fatalf("wanted %s, got %v", code, err)
	}
}
