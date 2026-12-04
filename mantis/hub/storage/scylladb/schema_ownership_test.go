// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMigrationOwnershipReconcilesUnknownLWTReplies(t *testing.T) {
	now := time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC)
	owner := migrationOwner{instance: "fixture", batch: "batch-a"}
	running := storage.MigrationAttempt{Version: 4, InstanceID: owner.instance, BatchID: owner.batch,
		State: migrationRunning, StartedAt: now.Format(time.RFC3339Nano)}
	completed := running
	completed.State, completed.FinishedAt = appliedState, running.StartedAt
	peer := running
	peer.InstanceID, peer.BatchID = "other", "batch-b"
	active := migrationOwnership{revision: 1, leaseUntil: now.Add(5 * time.Second), attempts: []storage.MigrationAttempt{running}}
	finished := migrationOwnership{revision: 2, attempts: []storage.MigrationAttempt{completed}}
	claim := func(log migrationLeaseCoordinator, ctx context.Context) (migrationClaim, error) {
		return log.claimMigration(ctx, 4, "fixture-digest", owner)
	}
	for _, test := range []struct {
		name  string
		state migrationOwnership
		want  migrationClaim
	}{
		{"original claim confirmed", active, migrationAcquired},
		{"another claimant won", migrationOwnership{attempts: []storage.MigrationAttempt{peer}}, migrationBusy},
		{"a peer completed the stage", finished, migrationComplete},
		{"claim is unconfirmed", migrationOwnership{}, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := &uncertainMigrationWrite{now: now, observed: []migrationOwnership{{}, test.state}}
			got, err := claim(migrationLeaseCoordinator{db: fixture}, t.Context())
			if got != test.want || (err == nil) != (test.want != 0) {
				t.Fatalf("claim: %v, %v", got, err)
			}
		})
	}
	t.Run("serial reconciliation unavailable", func(t *testing.T) {
		fixture := &uncertainMigrationWrite{now: now, observed: []migrationOwnership{{}}}
		if _, err := claim(migrationLeaseCoordinator{db: fixture}, t.Context()); err == nil {
			t.Fatal("unconfirmed claim was accepted")
		}
	})
	t.Run("completion committed", func(t *testing.T) {
		fixture := &uncertainMigrationWrite{now: now, observed: []migrationOwnership{active, finished}}
		if err := (migrationLeaseCoordinator{db: fixture}).finishMigration(t.Context(), 4, "fixture-digest", owner, appliedState); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("renewal committed", func(t *testing.T) {
		renewed := active
		renewed.leaseUntil = now.Add(migrationLeaseDuration)
		fixture := &uncertainMigrationWrite{now: now, observed: []migrationOwnership{active, renewed}}
		if err := (migrationLeaseCoordinator{db: fixture}).renewMigration(t.Context(), 4, "fixture-digest", owner); err != nil {
			t.Fatal(err)
		}
	})
}

// The storage double loses a reply and returns the observed result of the subsequent serial read.
type uncertainMigrationWrite struct {
	now      time.Time
	observed []migrationOwnership
}

func (db *uncertainMigrationWrite) readMigrationOwnership(context.Context, int, string) (migrationOwnership, error) {
	if len(db.observed) == 0 {
		return migrationOwnership{}, errors.New("serial read unavailable")
	}
	state := db.observed[0]
	db.observed = db.observed[1:]
	state.attempts = slices.Clone(state.attempts)
	return state, nil
}

func (db *uncertainMigrationWrite) leaseTime(context.Context) (time.Time, error) { return db.now, nil }

func (*uncertainMigrationWrite) writeMigrationOwnership(context.Context, int, string, int64, time.Time, []storage.MigrationAttempt, bool, bool) error {
	return errors.New("LWT reply lost")
}

func TestMigrationOwnershipAuditRejectsCorruptAttempts(t *testing.T) {
	start := "2026-12-03T01:00:00Z"
	end := "2026-12-03T01:00:01Z"
	valid := storage.MigrationAttempt{Version: 4, InstanceID: "fixture", BatchID: "attempt-a", State: appliedState, StartedAt: start, FinishedAt: end}
	for _, test := range []struct {
		name   string
		change func(*migrationOwnership)
	}{
		{"no attempts", func(state *migrationOwnership) { state.attempts = nil }},
		{"incorrect version", func(state *migrationOwnership) { state.attempts[0].Version = 3 }},
		{"invalid start", func(state *migrationOwnership) { state.attempts[0].StartedAt = "" }},
		{"invalid state", func(state *migrationOwnership) { state.attempts[0].State = "draft" }},
		{"applied attempt still leased", func(state *migrationOwnership) { state.leaseUntil = time.Now() }},
		{"early finish", func(state *migrationOwnership) {
			state.attempts[0].StartedAt, state.attempts[0].FinishedAt = end, start
		}},
		{"two terminal attempts", func(state *migrationOwnership) {
			state.attempts = append(state.attempts, valid)
			state.attempts[1].BatchID = "attempt-b"
		}},
		{"running without a lease", func(state *migrationOwnership) {
			state.attempts[0].State, state.attempts[0].FinishedAt = migrationRunning, ""
		}},
		{"duplicate batch", func(state *migrationOwnership) {
			state.attempts[0].State = migrationFailed
			state.attempts = append(state.attempts, valid)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			state := migrationOwnership{attempts: []storage.MigrationAttempt{valid}}
			if !state.valid(4) {
				t.Fatal("valid completed attempt was rejected")
			}
			test.change(&state)
			if state.valid(4) {
				t.Fatal("damaged audit state was accepted")
			}
		})
	}
}
