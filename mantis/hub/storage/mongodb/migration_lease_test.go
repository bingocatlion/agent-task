// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoMigrationLeaseAuditRejectsInconsistentAttemptHistory(t *testing.T) {
	start := time.Unix(1000, 0).UTC()
	end := start.Add(time.Second)
	running := ledgerAttempt{Owner: "instance", Batch: "attempt-id", State: migrationRunning, StartedAt: start}
	failed := running
	failed.State, failed.FinishedAt = migrationFailed, &end
	applied := running
	applied.State, applied.FinishedAt = appliedState, &end
	lock := &catalogLeaseState{Owner: running.Owner, Batch: running.Batch, Until: end}
	for _, tc := range []struct {
		name string
		row  ledgerRecord
	}{
		{"orphan lock", ledgerRecord{State: preparedState, Lease: lock}},
		{"running attempt without a lease", ledgerRecord{State: preparedState, Attempts: []ledgerAttempt{running}}},
		{"running attempt before another record", ledgerRecord{State: preparedState, Lease: lock, Attempts: []ledgerAttempt{running, failed}}},
		{"duplicate attempt identity", ledgerRecord{State: preparedState, Attempts: []ledgerAttempt{failed, failed}}},
		{"finished attempt with a remaining lock", ledgerRecord{State: preparedState, Lease: lock, Attempts: []ledgerAttempt{failed}}},
		{"applied without matching ledger confirmation", ledgerRecord{State: preparedState, Attempts: []ledgerAttempt{applied}}},
		{"successful ledger without a successful last attempt", ledgerRecord{State: appliedState, AppliedAt: &end, Attempts: []ledgerAttempt{failed}}},
		{"invalid state", ledgerRecord{State: preparedState, Attempts: []ledgerAttempt{{Owner: running.Owner, Batch: running.Batch, StartedAt: start, State: "unknown"}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := inspectCatalogAttempts(tc.row); err == nil {
				t.Fatal("invalid attempt history was accepted")
			}
		})
	}
}

func TestMongoMigrationLeasePropagatesWriteFailures(t *testing.T) {
	lease := newCatalogLease(migrationCatalog{Version: 1, Digest: "fixture"}, "fixture-instance")
	rejected := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 13}, {Key: "errmsg", Value: "fixture authorization failure"}}
	for _, tc := range []struct {
		name string
		call func(*Store) error
	}{
		{"claim", func(s *Store) error {
			_, err := s.claimCatalogLease(t.Context(), lease, catalogLeaseDuration)
			return err
		}},
		{"renewal", func(s *Store) error { return s.renewCatalogLease(t.Context(), lease, catalogLeaseDuration) }},
		{"completion", func(s *Store) error {
			_, err := s.closeCatalogLease(t.Context(), lease, appliedState)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, seen := mockTaskStore(t, rejected)
			if err := tc.call(store); err == nil || len(*seen) != 1 {
				t.Fatalf("lease write failure was ignored: %v, commands %d", err, len(*seen))
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := waitForCatalogLease(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled lease wait returned %v", err)
	}
}
