// SPDX-License-Identifier: GPL-3.0-only
//go:build mongodb_integration

package mongodb

import (
	"context"
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"mantis.local/mantis/hub/storage"
)

func verifyMongoRecoveryReceiptReadback(t *testing.T, writer, peer *Store) {
	t.Run("ticket receipts are fenced during project write contention", func(t *testing.T) {
		verifyMongoContendedTicketReceipts(t, writer, peer)
	})
	t.Run("preparation recovers the original live ticket", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "ticket-prepare")
		in := storage.TaskRecoveryPreparation{TaskAccess: lease.TaskAccess, LeaseGeneration: lease.LeaseGeneration, RequestID: "prepare"}
		before := mongoPlanControlCursor(t, peer, lease.ProjectKey)
		ticket := recoverMongoWorkerResult(t, writer, peer, "ticket preparation", func(s *Store) (storage.TaskRecoveryTicket, error) {
			return s.PrepareResumeWithReceipt(ctx, in)
		}, func(_ storage.TaskRecoveryTicket) {
			saveRecoveryTestCheckpoint(t, peer, lease)
		})
		if ticket.Token == "" || ticket.ExpiresAt.IsZero() {
			t.Fatal("the original recovery ticket was not restored")
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 2)
	})
	t.Run("preparation withholds a replaced ticket", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "ticket-replaced")
		before := mongoPlanControlCursor(t, peer, lease.ProjectKey)
		in := storage.TaskRecoveryPreparation{TaskAccess: lease.TaskAccess, LeaseGeneration: lease.LeaseGeneration, RequestID: "prepare-first"}
		newRequest := in
		newRequest.RequestID = "prepare-replacement"
		var replacement storage.TaskRecoveryTicket
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			var err error
			replacement, err = peer.PrepareResumeWithReceipt(ctx, newRequest)
			if err != nil || replacement.Token == "" {
				t.Fatalf("could not prepare the successor ticket: %v", err)
			}
		})
		defer stop()
		got, err := monitored.PrepareResumeWithReceipt(ctx, in)
		assertClaimFault(t, err, "LEASE_LOST")
		if got.Token != "" {
			t.Fatal("preparation returned a replaced ticket")
		}
		active, err := peer.PrepareResumeWithReceipt(ctx, newRequest)
		if err != nil || active != replacement {
			t.Fatalf("recovery changed the successor ticket: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 2)
	})
	t.Run("redemption recovers the exact rotated lease", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "ticket-redeem")
		ticket, err := writer.PrepareResume(ctx, lease.TaskAccess, lease.LeaseGeneration)
		if err != nil {
			t.Fatal(err)
		}
		before := mongoPlanControlCursor(t, peer, lease.ProjectKey)
		out := recoverMongoWorkerResult(t, writer, peer, "ticket redemption", func(s *Store) (*storage.TaskLease, error) {
			return s.Resume(ctx, lease.TaskAccess, ticket.Token)
		}, func(rotated *storage.TaskLease) {
			if rotated == nil || rotated.LeaseGeneration != lease.LeaseGeneration+1 || rotated.Token == lease.ClaimToken {
				t.Fatal("redemption failed to rotate the original lease once")
			}
			next := lease
			next.ClaimToken, next.LeaseGeneration = rotated.Token, rotated.LeaseGeneration
			saveRecoveryTestCheckpoint(t, peer, next)
		})
		current, err := peer.ReadRuntimeTask(ctx, lease.TaskAccess)
		if err != nil || out.LeaseGeneration != current.Generation || current.Checkpoint == nil || current.Checkpoint.Version != 1 {
			t.Fatalf("recovery changed the current lease or newer checkpoint: %v", err)
		}
		_, err = peer.SaveRuntimeTaskCheckpoint(ctx, storage.RuntimeTaskCheckpoint{ActiveTaskLease: lease,
			Snapshot: storage.TaskSnapshot{NextStep: "Reject old lease"}, RequestID: "obsolete-checkpoint", InputSHA256: digestCredential("obsolete-checkpoint")})
		assertClaimFault(t, err, "LEASE_LOST")
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 2)
	})
	t.Run("redemption withholds the rotated lease after credential revocation", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "ticket-revoked")
		ticket, err := writer.PrepareResume(ctx, lease.TaskAccess, lease.LeaseGeneration)
		if err != nil {
			t.Fatal(err)
		}
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			rotated, err := peer.Resume(ctx, lease.TaskAccess, ticket.Token)
			if err != nil || rotated == nil {
				t.Fatalf("could not observe the original rotation: %v", err)
			}
			if err := peer.RevokeRuntimeAgent(ctx, lease.Tenant, reconciliationOwner, rotated.AgentID); err != nil {
				t.Fatal(err)
			}
		})
		defer stop()
		got, err := monitored.Resume(ctx, lease.TaskAccess, ticket.Token)
		assertClaimFault(t, err, "UNAUTHORIZED")
		if got != nil {
			t.Fatal("redemption returned a lease to a revoked Agent")
		}
	})
	t.Run("rejected commits leave issuance and redemption available for explicit retry", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "ticket-rejected")
		before := mongoPlanControlCursor(t, peer, lease.ProjectKey)
		in := storage.TaskRecoveryPreparation{TaskAccess: lease.TaskAccess, LeaseGeneration: lease.LeaseGeneration, RequestID: "rejected-issuance"}
		stop := rejectPlanControlCommit(t, writer)
		unconfirmed, err := writer.PrepareResumeWithReceipt(ctx, in)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if unconfirmed.Token != "" {
			t.Fatal("returned an uncommitted ticket")
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 0)

		ticket, err := peer.PrepareResumeWithReceipt(ctx, in)
		if err != nil || ticket.Token == "" {
			t.Fatalf("the original preparation request could not be retried: %v", err)
		}
		stop = rejectPlanControlCommit(t, writer)
		uncertain, err := writer.Resume(ctx, lease.TaskAccess, ticket.Token)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if uncertain != nil {
			t.Fatal("returned an uncommitted rotated lease")
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 1)
		rotated, err := peer.Resume(ctx, lease.TaskAccess, ticket.Token)
		if err != nil || rotated == nil || rotated.LeaseGeneration != lease.LeaseGeneration+1 {
			t.Fatalf("the explicit retry did not rotate exactly one generation: %v", err)
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 2)
	})
}

func verifyMongoContendedTicketReceipts(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	lease := mongoWorkerWriteLease(t, writer, "ticket-contention")
	key := lease.ProjectKey
	in := storage.TaskRecoveryPreparation{TaskAccess: lease.TaskAccess, LeaseGeneration: lease.LeaseGeneration, RequestID: "prepare-original"}
	first, err := writer.PrepareResumeWithReceipt(ctx, in)
	if err != nil || first.Token == "" {
		t.Fatalf("prepare original ticket: %v", err)
	}
	before := mongoPlanControlCursor(t, peer, key)
	t.Run("live ticket is returned without issuing a second ticket", func(t *testing.T) {
		defer lockMongoProjectMutation(t, writer, key)()
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		got, err := peer.PrepareResumeWithReceipt(limited, in)
		if err != nil || got != first {
			t.Fatalf("original ticket replay under write lock: %v", err)
		}
		changed := in
		changed.LeaseGeneration++
		_, err = peer.PrepareResumeWithReceipt(limited, changed)
		assertClaimFault(t, err, "CONFLICT")
		rotated, err := peer.Resume(limited, lease.TaskAccess, first.Token)
		assertClaimFault(t, err, "STORAGE_UNAVAILABLE")
		if rotated != nil {
			t.Fatal("unconsumed ticket started a new rotation while locked")
		}
	})
	assertMongoWorkerEventDelta(t, peer, key, before, 0)

	// Set only the fixture ticket's deadline to a time on the database clock in the past.
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "recovery.expires_at", Value: bson.D{{Key: "$subtract", Value: bson.A{"$$NOW", 1000}}}}}}}
	result, err := writer.db.Collection(taskCollection).UpdateByID(ctx, taskID{Scope: keyForProject(key), Task: lease.TaskID}, bson.A{update})
	if err != nil || result.MatchedCount != 1 {
		t.Fatalf("expire fixture ticket: %v", err)
	}
	t.Run("expired preparation does not disclose its ticket", func(t *testing.T) {
		defer lockMongoProjectMutation(t, writer, key)()
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		got, err := peer.PrepareResumeWithReceipt(limited, in)
		assertClaimFault(t, err, "LEASE_LOST")
		if got.Token != "" {
			t.Fatal("returned the expired ticket")
		}
	})

	newRequest := in
	newRequest.RequestID = "prepare-current"
	ticket, err := writer.PrepareResumeWithReceipt(ctx, newRequest)
	if err != nil || ticket.Token == "" || ticket.Token == first.Token {
		t.Fatalf("prepare a replacement ticket: %v", err)
	}
	rotated, err := peer.Resume(ctx, lease.TaskAccess, ticket.Token)
	if err != nil || rotated == nil || rotated.LeaseGeneration != lease.LeaseGeneration+1 {
		t.Fatalf("consume the replacement ticket: %v", err)
	}
	t.Run("redeemed ticket returns its lease but not a replacement preparation", func(t *testing.T) {
		defer lockMongoProjectMutation(t, writer, key)()
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		got, err := peer.Resume(limited, lease.TaskAccess, ticket.Token)
		if err != nil || !reflect.DeepEqual(got, rotated) {
			t.Fatalf("redemption replay under write lock did not match the original rotated lease: %v", err)
		}
		for _, retired := range []storage.TaskRecoveryPreparation{in, newRequest} {
			prepared, err := peer.PrepareResumeWithReceipt(limited, retired)
			assertClaimFault(t, err, "LEASE_LOST")
			if prepared.Token != "" {
				t.Fatal("preparation replay returned a replaced or consumed ticket")
			}
		}
	})
	assertMongoWorkerEventDelta(t, peer, key, before, 2)
}

func saveRecoveryTestCheckpoint(t *testing.T, store *Store, lease storage.ActiveTaskLease) {
	t.Helper()
	if _, err := store.SaveRuntimeTaskCheckpoint(t.Context(), storage.RuntimeTaskCheckpoint{ActiveTaskLease: lease,
		Snapshot: storage.TaskSnapshot{NextStep: "Preserve newer checkpoint"}, RequestID: "new-checkpoint", InputSHA256: digestCredential("new-checkpoint")}); err != nil {
		t.Fatal(err)
	}
}
