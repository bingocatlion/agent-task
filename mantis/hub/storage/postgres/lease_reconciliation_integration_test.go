// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

const leaseReadbackTenant = "lease-readback-fixture"
const leaseReadbackOwner = "postgres-lease-readback-fixture-owner"

// Replace the terminal COMMIT with a real ROLLBACK and drop its response
// to simulate an uncertain write that did not commit.
type taskCommitAborted struct{ pgx.Tx }

func (tx taskCommitAborted) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	last := batch.QueuedQueries[batch.Len()-1]
	if last.SQL != "commit" {
		return tx.Tx.SendBatch(ctx, batch)
	}
	last.SQL = "rollback"
	return taskRollbackReplyLoss{tx.Tx.SendBatch(ctx, batch)}
}

type taskRollbackReplyLoss struct{ pgx.BatchResults }

func (r taskRollbackReplyLoss) Exec() (pgconn.CommandTag, error) {
	tag, err := r.BatchResults.Exec()
	if err == nil && tag.String() == "ROLLBACK" {
		return pgconn.CommandTag{}, io.ErrUnexpectedEOF
	}
	return tag, err
}

func verifyPostgresLeaseReadback(t *testing.T, writer, peer *Schema) {
	t.Helper()
	if err := writer.BootstrapRuntimeOwner(t.Context(), leaseReadbackTenant, leaseReadbackOwner); err != nil {
		t.Fatal(err)
	}
	store := &taskStore{pool: writer.pool}
	t.Run("original claim is recovered after commit", func(t *testing.T) {
		ctx := t.Context()
		fixture := newPostgresLeaseReadback(t, writer, "claim-lost-reply", 1)
		in := fixture.claimInput(fixture.tasks[0], 0, "first-claim")
		out, err := store.claimOn(ctx, in, func(tx pgx.Tx) pgx.Tx { return taskCommitAborted{Tx: tx} })
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if out != nil {
			t.Fatal("rejected commit returned a lease")
		}
		fixture.assertEvents(t, peer, "task_claimed", 0)
		var original *storage.TaskLease
		var release func()
		readbackCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		got, err := store.claimOn(readbackCtx, in, func(tx pgx.Tx) pgx.Tx {
			return taskCommitReplyLoss{Tx: tx, afterCommit: func() {
				original = fixture.claim(t, peer, in)
				release = holdProjectDuringLeaseReadback(t, peer, fixture.key)
			}}
		})
		if err != nil || !reflect.DeepEqual(got, original) || got == nil || got.Attempt != 1 {
			t.Fatalf("original claim receipt could not be confirmed while a peer held the project write lock: %v", err)
		}
		release()
		in.Labels = []string{"different"}
		_, err = peer.TaskClaims().Claim(ctx, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
		fixture.assertEvents(t, peer, "task_claimed", 1)
	})

	t.Run("receipt constraint rolls back claim and event", func(t *testing.T) {
		ctx := t.Context()
		fixture := newPostgresLeaseReadback(t, writer, "claim-rejected-receipt", 1)
		in := fixture.claimInput(fixture.tasks[0], 0, "fixture-rejected-claim-receipt")
		if _, err := writer.pool.Exec(ctx, `ALTER TABLE mantis.command_receipts
			ADD CONSTRAINT fixture_reject_claim_receipt CHECK (request_id <> 'fixture-rejected-claim-receipt')`); err != nil {
			t.Fatal(err)
		}
		out, err := store.Claim(ctx, in)
		var database *pgconn.PgError
		if out != nil || !errors.As(err, &database) || database.ConstraintName != "fixture_reject_claim_receipt" {
			t.Fatalf("receipt insert did not reject the claim: %v", err)
		}
		fixture.assertEvents(t, peer, "task_claimed", 0)
		var status string
		var attempt, receipts int
		if err := peer.pool.QueryRow(ctx, `SELECT status, attempt,
			(SELECT count(*) FROM mantis.command_receipts WHERE (tenant_id, project_id, request_id) = ($1,$2,$4))
			FROM mantis.tasks WHERE (tenant_id, project_id, id) = ($1,$2,$3)`,
			fixture.key.Tenant, fixture.key.Project, in.TaskID, in.RequestID).Scan(&status, &attempt, &receipts); err != nil {
			t.Fatal(err)
		}
		if status != "todo" || attempt != 0 || receipts != 0 {
			t.Fatalf("rejected receipt left task status %s, attempt %d, receipts %d", status, attempt, receipts)
		}
		if _, err := writer.pool.Exec(ctx, "ALTER TABLE mantis.command_receipts DROP CONSTRAINT fixture_reject_claim_receipt"); err != nil {
			t.Fatal(err)
		}
		if got := fixture.claim(t, peer, in); got == nil || got.Attempt != 1 {
			t.Fatal("original claim could not be retried after its rollback")
		}
		fixture.assertEvents(t, peer, "task_claimed", 1)
	})

	t.Run("claim recovery refuses to return a superseded token", func(t *testing.T) {
		fixture := newPostgresLeaseReadback(t, writer, "claim-taken-over", 1)
		in := fixture.claimInput(fixture.tasks[0], 0, "first-claim")
		var successor *storage.TaskLease
		got, err := store.claimOn(t.Context(), in, func(tx pgx.Tx) pgx.Tx {
			return taskCommitReplyLoss{Tx: tx, afterCommit: func() {
				successor = fixture.takeOver(t, peer, in.TaskID)
			}}
		})
		assertPostgresReviewFault(t, err, "LEASE_LOST")
		if got != nil || successor == nil || successor.Attempt != 2 || successor.LeaseGeneration != 2 {
			t.Fatal("the superseded lease was exposed or the new lease was lost")
		}
		fixture.assertEvents(t, peer, "task_claimed", 2)
	})

	t.Run("explicit claim replay reads the receipt during a project write", func(t *testing.T) {
		fixture := newPostgresLeaseReadback(t, writer, "explicit-replay-held-project", 1)
		in := fixture.claimInput(fixture.tasks[0], 0, "same-claim")
		original := fixture.claim(t, writer, in)
		release := holdProjectDuringLeaseReadback(t, peer, fixture.key)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		repeated, err := store.Claim(ctx, in)
		if err != nil || !reflect.DeepEqual(repeated, original) {
			t.Fatalf("could not replay the committed claim while a peer held the project write lock: %v", err)
		}
		in.Labels = []string{"different"}
		_, err = store.Claim(ctx, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
		release()
		fixture.assertEvents(t, peer, "task_claimed", 1)
		fixture.takeOver(t, peer, in.TaskID)
		holdProjectDuringLeaseReadback(t, peer, fixture.key)
		in.Labels = nil
		repeated, err = store.Claim(ctx, in)
		assertPostgresReviewFault(t, err, "LEASE_LOST")
		if repeated != nil {
			t.Fatal("explicit replay exposed a superseded lease")
		}
		fixture.assertEvents(t, peer, "task_claimed", 2)
	})

	t.Run("empty claim receipt does not consume newly queued work", func(t *testing.T) {
		fixture := newPostgresLeaseReadback(t, writer, "claim-empty-reply", 0)
		in := fixture.claimInput("", 0, "empty-claim")
		readbackCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		out, err := store.claimOn(readbackCtx, in, func(tx pgx.Tx) pgx.Tx {
			return taskCommitReplyLoss{Tx: tx, afterCommit: func() {
				fixture.createTasks(t, peer, 1)
				holdProjectDuringLeaseReadback(t, peer, fixture.key)
			}}
		})
		if err != nil || out != nil {
			t.Fatalf("confirmed empty claim was not preserved: %v", err)
		}
		out, err = store.Claim(readbackCtx, in)
		if err != nil || out != nil {
			t.Fatalf("explicit replay of an empty claim did not preserve the original result: %v", err)
		}
		fixture.assertEvents(t, peer, "task_claimed", 0)
	})

	t.Run("handoff recovery preserves a peer approval and the original checkpoint", func(t *testing.T) {
		ctx := t.Context()
		fixture := newPostgresLeaseReadback(t, writer, "handoff-lost-reply", 1)
		in := fixture.handoff(t, writer, false)
		var original storage.TaskHandoffResult
		readbackCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		out, err := store.handoffOn(readbackCtx, func(ctx context.Context, in storage.TaskHandoff, digest, fingerprint string, snapshot []byte) (handoffConfirmation, error) {
			return withTaskActorBatch(ctx, writer.pool, in.ProjectKey, digest, func(tx pgx.Tx, agent string, expiry time.Time, _ string) (handoffConfirmation, error) {
				return commitHandoffBatch(ctx, taskCommitReplyLoss{Tx: tx, afterCommit: func() {
					var err error
					original, err = peer.TaskLeases().Handoff(ctx, in)
					if err != nil || original.Checkpoint == nil {
						t.Fatalf("peer could not read the committed handoff: %v", err)
					}
					_, err = peer.TaskReviews().Review(ctx, storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: fixture.key, TaskID: in.TaskID,
						Credential: leaseReadbackOwner}, Verdict: "approve", Revision: 1, RequestID: "approve-handoff"})
					if err != nil {
						t.Fatal(err)
					}
					holdProjectDuringLeaseReadback(t, peer, fixture.key)
				}}, in, agent, expiry, digest, fingerprint, snapshot)
			})
		}, writer.pool, in)
		if err != nil || !reflect.DeepEqual(out, original) || out.Status != "review" {
			t.Fatalf("original handoff could not be confirmed: %v", err)
		}
		current, err := peer.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: fixture.key, TaskID: in.TaskID, Credential: leaseReadbackOwner})
		if err != nil || current.Status != "done" {
			t.Fatalf("handoff recovery modified the later approval: %v", err)
		}
		fixture.assertEvents(t, peer, "task_handoff", 1)
		fixture.assertEvents(t, peer, "review_approve", 1)
	})

	t.Run("explicit handoff and settled continuations replay without a project write lock", func(t *testing.T) {
		for _, fixtureCase := range []struct {
			name  string
			tasks int
			next  bool
		}{
			{name: "handoff-only", tasks: 1},
			{name: "empty-queue", tasks: 1, next: true},
			{name: "issued-lease", tasks: 2, next: true},
		} {
			t.Run(fixtureCase.name, func(t *testing.T) {
				fixture := newPostgresLeaseReadback(t, writer, "handoff-locked-"+fixtureCase.name, fixtureCase.tasks)
				in := fixture.handoff(t, writer, fixtureCase.next)
				original, err := writer.TaskLeases().Handoff(t.Context(), in)
				if err != nil || original.Status != "review" || (original.Next != nil) != (fixtureCase.tasks == 2) {
					t.Fatalf("original handoff or continuation not committed: %v", err)
				}
				if fixtureCase.name == "empty-queue" {
					fixture.createTasks(t, peer, 1)
				}
				unlock := holdProjectDuringLeaseReadback(t, peer, fixture.key)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				replay, err := writer.TaskLeases().Handoff(ctx, in)
				if err != nil || !reflect.DeepEqual(replay, original) {
					t.Fatalf("committed handoff replay waited for the project lock or changed: %v", err)
				}
				altered := in
				altered.Note = "A different handoff note"
				_, err = writer.TaskLeases().Handoff(ctx, altered)
				assertPostgresReviewFault(t, err, "CONFLICT")
				unlock()
				if fixtureCase.tasks == 2 {
					fixture.takeOver(t, peer, original.Next.TaskID)
					unlock = holdProjectDuringLeaseReadback(t, peer, fixture.key)
					lost, err := writer.TaskLeases().Handoff(ctx, in)
					if err != nil || lost.TaskID != original.TaskID || !lost.NextLeaseLost || lost.Next != nil {
						t.Fatalf("locked replay exposed the superseded continuation: %v", err)
					}
					unlock()
				}
				fixture.assertEvents(t, peer, "task_handoff", 1)
			})
		}
	})

	t.Run("unconfirmed continuation requires an explicit retry", func(t *testing.T) {
		fixture := newPostgresLeaseReadback(t, writer, "handoff-next-rejected", 2)
		in := fixture.handoff(t, writer, true)
		out, err := store.handoffOn(t.Context(), store.writeHandoff, runnerCommitLoss{transactionStarter: writer.pool}, in)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if out.Next != nil {
			t.Fatal("unconfirmed continuation exposed a credential")
		}
		fixture.assertEvents(t, peer, "task_handoff", 1)
		fixture.assertEvents(t, peer, "task_claimed", 1)
		next, err := peer.TaskLeases().Handoff(t.Context(), in)
		if err != nil || next.Next == nil || next.Next.TaskID != fixture.tasks[1] || next.Next.Attempt != 1 {
			t.Fatalf("the explicit retry did not complete the pending continuation: %v", err)
		}
		fixture.assertEvents(t, peer, "task_claimed", 2)
	})

	t.Run("lost continuation response reports that the next lease was taken over", func(t *testing.T) {
		fixture := newPostgresLeaseReadback(t, writer, "handoff-next-taken", 2)
		in := fixture.handoff(t, writer, true)
		readbackCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		out, err := store.handoffOn(readbackCtx, store.writeHandoff, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			fixture.takeOver(t, peer, fixture.tasks[1])
			holdProjectDuringLeaseReadback(t, peer, fixture.key)
		}}, in)
		if err != nil || !out.NextLeaseLost || out.Next != nil || out.Status != "review" || out.TaskID != in.TaskID {
			t.Fatalf("superseded continuation lost the original handoff or exposed a token: %v", err)
		}
		fixture.assertEvents(t, peer, "task_handoff", 1)
		fixture.assertEvents(t, peer, "task_claimed", 3)
	})

	t.Run("issued ticket is recovered exactly once", func(t *testing.T) {
		ctx := t.Context()
		fixture := newPostgresLeaseReadback(t, writer, "resume-lost-reply", 1)
		lease := fixture.claim(t, writer, fixture.claimInput(fixture.tasks[0], 0, "first-claim"))
		input := storage.TaskRecoveryPreparation{TaskAccess: storage.TaskAccess{ProjectKey: fixture.key, TaskID: lease.TaskID,
			Credential: fixture.workers[0]}, LeaseGeneration: lease.LeaseGeneration, RequestID: "prepare-token"}
		var original storage.TaskRecoveryTicket
		readbackCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		ticket, err := store.prepareResumeOn(readbackCtx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			var err error
			original, err = peer.TaskLeases().PrepareResumeWithReceipt(ctx, input)
			if err != nil || original.Token == "" {
				t.Fatalf("peer could not read the committed ticket: %v", err)
			}
			holdProjectDuringLeaseReadback(t, peer, fixture.key)
		}}, input)
		if err != nil || !reflect.DeepEqual(ticket, original) {
			t.Fatalf("original recovery ticket was not restored: %v", err)
		}
		fixture.assertEvents(t, peer, storage.TaskRecoveryPreparedEvent, 1)
	})

	t.Run("ticket exchange restores the single committed rotation", func(t *testing.T) {
		ctx := t.Context()
		fixture := newPostgresLeaseReadback(t, writer, "exchange-lost-reply", 1)
		lease := fixture.claim(t, writer, fixture.claimInput(fixture.tasks[0], 0, "first-claim"))
		input := storage.TaskRecoveryPreparation{TaskAccess: storage.TaskAccess{ProjectKey: fixture.key, TaskID: lease.TaskID,
			Credential: fixture.workers[0]}, LeaseGeneration: lease.LeaseGeneration, RequestID: "prepare-token"}
		ticket, err := writer.TaskLeases().PrepareResumeWithReceipt(ctx, input)
		if err != nil || ticket.Token == "" {
			t.Fatalf("setup could not issue the ticket: %v", err)
		}
		var rotated *storage.TaskLease
		var release func()
		readbackCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		out, err := store.resumeOn(readbackCtx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			var err error
			rotated, err = peer.TaskLeases().Resume(ctx, input.TaskAccess, ticket.Token)
			if err != nil || rotated == nil || rotated.LeaseGeneration != lease.LeaseGeneration+1 {
				t.Fatalf("peer could not read the rotated lease: %v", err)
			}
			release = holdProjectDuringLeaseReadback(t, peer, fixture.key)
		}}, input.TaskAccess, ticket.Token)
		if err != nil || !reflect.DeepEqual(out, rotated) {
			t.Fatalf("lost exchange response did not return the original rotation: %v", err)
		}
		release()
		_, err = peer.TaskLeases().PrepareResumeWithReceipt(ctx, input)
		assertPostgresReviewFault(t, err, "LEASE_LOST")
		fixture.assertEvents(t, peer, storage.TaskRecoveryPreparedEvent, 1)
		fixture.assertEvents(t, peer, "task_resumed", 1)
	})
}

func holdProjectDuringLeaseReadback(t *testing.T, peer *Schema, key storage.ProjectKey) func() {
	t.Helper()
	tx, err := peer.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	release := func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = tx.Rollback(ctx)
	}
	t.Cleanup(release)
	if _, _, err := lockTaskProject(t.Context(), tx, key); err != nil {
		t.Fatal(err)
	}
	return release
}

type postgresLeaseReadback struct {
	key     storage.ProjectKey
	workers [2]string
	tasks   []string
}

func newPostgresLeaseReadback(t *testing.T, s *Schema, project string, tasks int) postgresLeaseReadback {
	t.Helper()
	ctx := t.Context()
	fixture := postgresLeaseReadback{key: storage.ProjectKey{Tenant: leaseReadbackTenant, Project: project}}
	if _, err := s.CreateRuntimeProject(ctx, fixture.key, leaseReadbackOwner, "done"); err != nil {
		t.Fatal(err)
	}
	for i, suffix := range []string{"-a", "-b"} {
		id := project + suffix
		fixture.workers[i] = "postgres-lease-readback-" + id
		if _, _, err := s.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: fixture.key, ID: id, Name: id, Scope: "write",
			OwnerCredential: leaseReadbackOwner, Credential: fixture.workers[i]}); err != nil {
			t.Fatal(err)
		}
	}
	if tasks != 0 {
		fixture.tasks = fixture.createTasks(t, s, tasks)
	}
	return fixture
}

func (f postgresLeaseReadback) createTasks(t *testing.T, s *Schema, count int) []string {
	t.Helper()
	drafts := []storage.RuntimeTaskDraft{{Ref: "first", Title: "First task"}, {Ref: "second", Title: "Continuation"}}
	rows, err := s.CreateRuntimeTasks(t.Context(), storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: f.key, Credential: leaseReadbackOwner},
		RequestID: "seed", InputSHA256: credentialDigest(f.key.Project), Drafts: drafts[:count]})
	if err != nil || len(rows) != count {
		t.Fatalf("could not create lease fixture tasks: %v", err)
	}
	ids := make([]string, 0, count)
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	return ids
}

func (f postgresLeaseReadback) claimInput(task string, worker int, request string) storage.TaskClaimCommand {
	return storage.TaskClaimCommand{ProjectKey: f.key, TaskID: task, Credential: f.workers[worker], RequestID: request}
}

func (f postgresLeaseReadback) claim(t *testing.T, s *Schema, in storage.TaskClaimCommand) *storage.TaskLease {
	t.Helper()
	lease, err := s.TaskClaims().Claim(t.Context(), in)
	if err != nil || lease == nil {
		t.Fatalf("could not find the fixture lease: %v", err)
	}
	return lease
}

func (f postgresLeaseReadback) takeOver(t *testing.T, s *Schema, task string) *storage.TaskLease {
	t.Helper()
	if _, err := s.pool.Exec(t.Context(), `UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second'
		WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, f.key.Tenant, f.key.Project, task); err != nil {
		t.Fatal(err)
	}
	return f.claim(t, s, f.claimInput(task, 1, "take-over"))
}

func (f postgresLeaseReadback) handoff(t *testing.T, s *Schema, next bool) storage.TaskHandoff {
	t.Helper()
	lease := f.claim(t, s, f.claimInput(f.tasks[0], 0, "first-claim"))
	return storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: f.key, TaskID: lease.TaskID,
		Credential: f.workers[0]}, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration}, ClaimNext: next,
		ToStatus: "review", Note: "Work completed", RequestID: "submit", Snapshot: &storage.TaskSnapshot{NextStep: "Review the evidence"}}
}

func (f postgresLeaseReadback) assertEvents(t *testing.T, s *Schema, kind string, want int) {
	t.Helper()
	var events int
	if err := s.pool.QueryRow(t.Context(), `SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND kind=$3`,
		f.key.Tenant, f.key.Project, kind).Scan(&events); err != nil || events != want {
		t.Fatalf("expected %d %s events, got %d (%v)", want, kind, events, err)
	}
}
