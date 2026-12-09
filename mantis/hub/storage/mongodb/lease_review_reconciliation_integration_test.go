// SPDX-License-Identifier: GPL-3.0-only
//go:build mongodb_integration

package mongodb

import (
	"context"
	"reflect"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func verifyMongoLeaseReviewReceipts(t *testing.T, writer, peer *Store) {
	t.Run("claim replays only the original result while project writes are locked", func(t *testing.T) {
		verifyMongoContendedClaimReceipts(t, writer, peer)
	})
	t.Run("handoff and review receipts survive project write locks", func(t *testing.T) {
		verifyMongoContendedHandoffAndReview(t, writer, peer)
	})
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

func verifyMongoContendedClaimReceipts(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	key, rows, credential := mongoWorkerWriteFixture(t, writer, "claim-contention")
	in := storage.TaskClaimCommand{ProjectKey: key, TaskID: rows[0].ID, Credential: credential, RequestID: "claim-original"}
	original, err := writer.Claim(ctx, in)
	if err != nil || original == nil {
		t.Fatalf("create the original lease: %v", err)
	}
	empty := storage.TaskClaimCommand{ProjectKey: key, Credential: credential, RequestID: "claim-empty", Labels: []string{"later-candidate"}}
	if got, err := writer.Claim(ctx, empty); err != nil || got != nil {
		t.Fatalf("record empty queue result: %v", err)
	}
	batch := reconciliationBatch(key, "create-candidate", reconciliationOwner, "Later task")
	batch.Drafts[0].Labels = append(batch.Drafts[0].Labels, "later-candidate")
	fingerprintReconciliationBatch(t, &batch)
	if _, err := peer.CreateRuntimeTasks(ctx, batch); err != nil {
		t.Fatal(err)
	}
	before := mongoPlanControlCursor(t, peer, key)
	t.Run("active lease and empty queue stay fixed", func(t *testing.T) {
		defer lockMongoProjectMutation(t, writer, key)()
		for _, scenario := range []struct {
			in   storage.TaskClaimCommand
			want *storage.TaskLease
		}{{in, original}, {empty, nil}} {
			limited, cancel := context.WithTimeout(ctx, time.Second)
			got, err := peer.Claim(limited, scenario.in)
			cancel()
			if err != nil || !reflect.DeepEqual(got, scenario.want) {
				t.Errorf("%s: original claim response was not recovered under lock: %v", scenario.in.RequestID, err)
			}
		}
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		changed := in
		changed.TaskID = rows[1].ID
		_, err := peer.Claim(limited, changed)
		assertClaimFault(t, err, "CONFLICT")
		changed.RequestID = "new-claim"
		got, err := peer.Claim(limited, changed)
		assertClaimFault(t, err, "STORAGE_UNAVAILABLE")
		if got != nil {
			t.Fatal("a new request acquired a lease while the project was locked")
		}
	})
	t.Run("batch recovers a committed claim while a new claim still waits", func(t *testing.T) {
		defer lockMongoProjectMutation(t, writer, key)()
		scope := keyForProject(key)
		batchPeer := &Store{db: peer.db, contentKeys: peer.contentKeys, instanceID: peer.instanceID,
			writeAdmission: peer.writeAdmission, bulkProjectEvents: peer.bulkProjectEvents}
		queue := &batchPeer.projectBatches
		// Start the worker after both callers have entered the queue.
		queue.pending = map[projectID][]*projectBatchCommand{scope: nil}
		type response struct {
			lease *storage.TaskLease
			err   error
		}
		oldResult, newResult := make(chan response, 1), make(chan response, 1)
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		fresh := in
		fresh.TaskID, fresh.RequestID = rows[1].ID, "batch-new-claim"
		go func() {
			lease, err := batchPeer.Claim(limited, in)
			oldResult <- response{lease, err}
		}()
		go func() {
			lease, err := batchPeer.Claim(limited, fresh)
			newResult <- response{lease, err}
		}()
		for {
			queue.mu.Lock()
			ready := len(queue.pending[scope]) == 2
			queue.mu.Unlock()
			if ready {
				break
			}
			select {
			case <-limited.Done():
				t.Fatal("both callers did not enter the batch")
			case <-time.After(time.Millisecond):
			}
		}
		go batchPeer.drainProjectBatches(scope)
		select {
		case got := <-oldResult:
			if got.err != nil || !reflect.DeepEqual(got.lease, original) {
				t.Fatalf("batch did not recover the old receipt independently: %v", got.err)
			}
		case <-limited.Done():
			t.Fatal("receipt lookup waited for a new claim to commit")
		}
		got := <-newResult
		assertClaimFault(t, got.err, "STORAGE_UNAVAILABLE")
		if got.lease != nil {
			t.Fatal("a new claim passed the held project lock")
		}
	})
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
	lease := storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: in.TaskID, Credential: credential},
		ClaimToken: original.Token, LeaseGeneration: original.LeaseGeneration}
	if _, err := peer.ReleaseRuntimeTask(ctx, storage.RuntimeTaskRelease{ActiveTaskLease: lease,
		Reason: "Release the original lease", RequestID: "claim-release", InputSHA256: digestCredential("claim-release")}); err != nil {
		t.Fatal(err)
	}
	next := in
	next.RequestID = "claim-successor"
	successor, err := peer.Claim(ctx, next)
	if err != nil || successor == nil || successor.LeaseGeneration <= original.LeaseGeneration {
		t.Fatalf("issue a successor lease: %v", err)
	}
	t.Run("a later lease generation invalidates the old receipt", func(t *testing.T) {
		defer lockMongoProjectMutation(t, writer, key)()
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		got, err := peer.Claim(limited, in)
		assertClaimFault(t, err, "LEASE_LOST")
		if got != nil {
			t.Fatal("replay returned the retired lease")
		}
		got, err = peer.Claim(limited, next)
		if err != nil || !reflect.DeepEqual(got, successor) {
			t.Fatalf("old replay changed the successor lease: %v", err)
		}
	})
	assertMongoWorkerEventDelta(t, peer, key, before, 2)
}

func lockMongoProjectMutation(t *testing.T, writer *Store, key storage.ProjectKey) func() {
	t.Helper()
	return lockMongoReceiptMutation(t, writer, func(tx context.Context) error {
		if err := writer.admitTenantWrite(tx, tenantWriteLane(keyForProject(key))); err != nil {
			return err
		}
		_, err := writer.loadLeaseProject(tx, key, false)
		return err
	})
}

func verifyMongoContendedHandoffAndReview(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	lease := mongoWorkerWriteLease(t, writer, "handoff-review-lock")
	key := lease.ProjectKey
	handoff := storage.TaskHandoff{ActiveTaskLease: lease, ToStatus: "review", ClaimNext: true, Note: "First revision",
		RequestID: "handoff-first", Snapshot: &storage.TaskSnapshot{NextStep: "Review the first change"}}
	first, err := writer.Handoff(ctx, handoff)
	if err != nil || first.Next == nil || first.Next.TaskID == lease.TaskID || first.Checkpoint == nil {
		t.Fatalf("seed handoff and continuation: %v", err)
	}
	review := storage.TaskReview{TaskAccess: lease.TaskAccess, Verdict: "reject", Note: "Rework this revision",
		Revision: first.SubmissionRevision, RequestID: "review-first"}
	review.Credential = reconciliationOwner
	rejected, err := peer.Review(ctx, review)
	if err != nil || rejected.Task == nil || rejected.Status != "todo" {
		t.Fatalf("seed original review: %v", err)
	}
	rework, err := writer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: lease.TaskID, Credential: lease.Credential, RequestID: "claim-rework"})
	if err != nil || rework == nil {
		t.Fatalf("claim the rework: %v", err)
	}
	second := handoff
	second.ClaimToken, second.LeaseGeneration, second.ClaimNext = rework.Token, rework.LeaseGeneration, false
	second.RequestID, second.Note = "handoff-second", "Second revision"
	reworked, err := writer.Handoff(ctx, second)
	if err != nil || reworked.SubmissionRevision <= first.SubmissionRevision {
		t.Fatalf("submit the later revision: %v", err)
	}
	approve := review
	approve.RequestID, approve.Revision, approve.Verdict = "review-second", reworked.SubmissionRevision, "approve"
	if _, err := peer.Review(ctx, approve); err != nil {
		t.Fatal(err)
	}
	before := mongoPlanControlCursor(t, peer, key)
	t.Run("handoff and continuation", func(t *testing.T) {
		defer lockMongoProjectMutation(t, writer, key)()
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		got, err := peer.Handoff(limited, handoff)
		if err != nil || !reflect.DeepEqual(got, first) {
			t.Fatalf("handoff replay under project lock: %v", err)
		}
		changed := handoff
		changed.Note = "Changed handoff note"
		_, err = peer.Handoff(limited, changed)
		assertClaimFault(t, err, "CONFLICT")
	})
	t.Run("single and batch review", func(t *testing.T) {
		defer lockMongoProjectMutation(t, writer, key)()
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		got, err := peer.Review(limited, review)
		if err != nil || !reflect.DeepEqual(got, rejected) {
			t.Errorf("review replay under project lock: %v", err)
		}
		limitedBatch, cancelBatch := context.WithTimeout(ctx, time.Second)
		defer cancelBatch()
		batch, err := peer.ReviewBatch(limitedBatch, storage.TaskReviewBatch{ProjectKey: key, Credential: review.Credential,
			Items: []storage.TaskReviewItem{{TaskID: review.TaskID, Verdict: review.Verdict, Revision: review.Revision,
				RequestID: review.RequestID, Note: review.Note}}})
		if err != nil || len(batch) != 1 || batch[0].Error != nil || batch[0].Decision == nil || !reflect.DeepEqual(*batch[0].Decision, rejected) {
			t.Fatalf("review batch did not recover the original item: %v", err)
		}
		review.Note = "Changed review note"
		_, err = peer.Review(limitedBatch, review)
		assertClaimFault(t, err, "CONFLICT")
	})
	current, err := peer.ReadRuntimeTask(ctx, review.TaskAccess)
	if err != nil || current.Status != "done" || current.Revision != reworked.SubmissionRevision {
		t.Fatalf("replay changed the later approval: %s (%v)", current.Status, err)
	}
	assertMongoWorkerEventDelta(t, peer, key, before, 0)
}
