// SPDX-License-Identifier: GPL-3.0-only
//go:build mongodb_integration

package mongodb

import (
	"reflect"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func verifyMongoLeaseReviewReceipts(t *testing.T, writer, peer *Store) {
	t.Run("claim restores the still active original lease", func(t *testing.T) {
		key, rows, credential := mongoWorkerWriteFixture(t, writer, "claim-recover")
		before := mongoPlanControlCursor(t, peer, key)
		in := storage.TaskClaimCommand{ProjectKey: key, TaskID: rows[0].ID, Credential: credential, RequestID: "first-claim"}
		claim := recoverMongoWorkerResult(t, writer, peer, "claim", func(s *Store) (*storage.TaskLease, error) {
			return s.Claim(t.Context(), in)
		}, func(_ *storage.TaskLease) {
			if _, err := peer.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: key, TaskID: rows[1].ID, Credential: credential}); err != nil {
				t.Fatal(err)
			}
		})
		if claim == nil || claim.TaskID != rows[0].ID || claim.LeaseGeneration != 1 || claim.Token == "" {
			t.Fatal("the original claim was not recovered")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("claim recovery withholds the lease after reassignment", func(t *testing.T) {
		ctx := t.Context()
		key, rows, credential := mongoWorkerWriteFixture(t, writer, "claim-stale")
		before := mongoPlanControlCursor(t, peer, key)
		in := storage.TaskClaimCommand{ProjectKey: key, TaskID: rows[0].ID, Credential: credential, RequestID: "stale-claim"}
		var successor *storage.TaskLease
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			first, err := peer.Claim(ctx, in)
			if err != nil || first == nil {
				t.Fatalf("could not open the original lease: %v", err)
			}
			access := storage.TaskAccess{ProjectKey: key, TaskID: in.TaskID, Credential: credential}
			_, err = peer.ReleaseRuntimeTask(ctx, storage.RuntimeTaskRelease{ActiveTaskLease: storage.ActiveTaskLease{
				TaskAccess: access, ClaimToken: first.Token, LeaseGeneration: first.LeaseGeneration},
				Reason: "Release the original lease", RequestID: "release-claim", InputSHA256: digestCredential("release-claim")})
			if err != nil {
				t.Fatal(err)
			}
			next := in
			next.RequestID = "successor-claim"
			successor, err = peer.Claim(ctx, next)
			if err != nil || successor == nil || successor.LeaseGeneration <= first.LeaseGeneration {
				t.Fatalf("could not issue a successor lease: %v", err)
			}
		})
		defer stop()
		got, err := monitored.Claim(ctx, in)
		assertClaimFault(t, err, "LEASE_LOST")
		if got != nil || successor == nil {
			t.Fatal("recovery returned stale credentials or failed to advance the lease")
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 3)
	})
	t.Run("handoff preserves its submission after a peer decision", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "handoff-recover")
		before := mongoPlanControlCursor(t, peer, lease.ProjectKey)
		in := storage.TaskHandoff{ActiveTaskLease: lease, ToStatus: "review", Note: "Ready",
			RequestID: "original-handoff", Snapshot: &storage.TaskSnapshot{NextStep: "Confirm the implementation"}}
		reviewAccess := lease.TaskAccess
		reviewAccess.Credential = reconciliationOwner
		original := recoverMongoWorkerResult(t, writer, peer, "handoff", func(s *Store) (storage.TaskHandoffResult, error) {
			return s.Handoff(ctx, in)
		}, func(receipt storage.TaskHandoffResult) {
			_, err := peer.Review(ctx, storage.TaskReview{TaskAccess: reviewAccess, Verdict: "approve",
				Revision: receipt.SubmissionRevision, RequestID: "approve-handoff"})
			if err != nil {
				t.Fatal(err)
			}
		})
		current, err := peer.ReadRuntimeTask(ctx, reviewAccess)
		if err != nil || original.Status != "review" || original.Checkpoint == nil || original.Checkpoint.Version != 1 ||
			current.Status != "done" || current.Version <= original.Version {
			t.Fatalf("recovery changed the committed handoff or newer approval: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 2)
	})
	t.Run("handoff continuation recovers its separate claim", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "handoff-next")
		before := mongoPlanControlCursor(t, peer, lease.ProjectKey)
		in := storage.TaskHandoff{ActiveTaskLease: lease, ToStatus: "review", Note: "Ready",
			RequestID: "handoff-with-next", ClaimNext: true}
		var original storage.TaskHandoffResult
		monitored, stop := loseCommitReplyAfter(t, writer, 1, func() {
			var err error
			original, err = peer.Handoff(ctx, in)
			if err != nil || original.Next == nil || original.Next.TaskID == in.TaskID {
				t.Fatalf("peer could not recover the continuation: %v", err)
			}
		})
		defer stop()
		got, err := monitored.Handoff(ctx, in)
		if err != nil || got.Next == nil || !reflect.DeepEqual(got, original) {
			t.Fatalf("lost continuation reply did not recover the original next lease: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 2)
	})
	t.Run("batch review preserves a reworked later submission", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "review-recover")
		handoff := storage.TaskHandoff{ActiveTaskLease: lease, ToStatus: "review", Note: "First submission", RequestID: "first-submission"}
		first, err := writer.Handoff(ctx, handoff)
		if err != nil {
			t.Fatal(err)
		}
		before := mongoPlanControlCursor(t, peer, lease.ProjectKey)
		in := storage.TaskReview{TaskAccess: lease.TaskAccess, Revision: first.SubmissionRevision,
			Verdict: "reject", Note: "Rework the first submission", RequestID: "first-review"}
		in.Credential = reconciliationOwner
		var original storage.TaskReviewResult
		monitored, stop := loseCommitReplyAfter(t, writer, 1, func() {
			original, err = peer.Review(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			claim, err := peer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: lease.ProjectKey, TaskID: lease.TaskID, Credential: lease.Credential})
			if err != nil || claim == nil {
				t.Fatalf("could not claim the rejected submission: %v", err)
			}
			handoff.ClaimToken, handoff.LeaseGeneration = claim.Token, claim.LeaseGeneration
			handoff.Note, handoff.RequestID = "Second submission", "second-submission"
			if _, err := peer.Handoff(ctx, handoff); err != nil {
				t.Fatal(err)
			}
		})
		defer stop()
		results, err := monitored.ReviewBatch(ctx, storage.TaskReviewBatch{ProjectKey: in.ProjectKey, Credential: in.Credential,
			Items: []storage.TaskReviewItem{{TaskID: in.TaskID, Revision: in.Revision, Verdict: in.Verdict, Note: in.Note, RequestID: in.RequestID}}})
		if err != nil || len(results) != 1 {
			t.Fatalf("could not complete the original review batch: %v", err)
		}
		got := results[0].Decision
		if results[0].Error != nil || got == nil || !reflect.DeepEqual(*got, original) || got.Task == nil ||
			got.Revision != first.SubmissionRevision || got.Status != "todo" {
			t.Fatalf("lost review reply did not restore the original receipt: %v", results[0].Error)
		}
		current, err := peer.ReadRuntimeTask(ctx, in.TaskAccess)
		if err != nil || current.Status != "review" || current.Revision <= got.Revision {
			t.Fatalf("review recovery modified the later submission: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 3)
	})
}
