// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

const (
	catalogLeaseDuration = 30 * time.Second
	catalogRenewInterval = 5 * time.Second
	catalogLeasePoll     = 150 * time.Millisecond
	migrationRunning     = "running"
	migrationFailed      = "failed"
	migrationInterrupted = "interrupted"
)

type catalogLeaseState struct {
	Owner string    `bson:"owner"`
	Batch string    `bson:"batch"`
	Until time.Time `bson:"until"`
}

type ledgerAttempt struct {
	Owner      string     `bson:"owner"`
	Batch      string     `bson:"batch"`
	State      string     `bson:"state"`
	StartedAt  time.Time  `bson:"started_at"`
	FinishedAt *time.Time `bson:"finished_at,omitempty"`
}

type catalogLease struct {
	version int
	digest  string
	owner   string
	batch   string
}

func inspectCatalogAttempts(row ledgerRecord) ([]storage.MigrationAttempt, error) {
	if len(row.Attempts) == 0 {
		if row.Lease != nil {
			return nil, errors.New("MongoDB migration lease is missing its attempt audit record")
		}
		return nil, nil
	}
	errorAudit := errors.New("MongoDB migration attempt audit is inconsistent with the ledger")
	attempts := make([]storage.MigrationAttempt, 0, len(row.Attempts))
	seen := make(map[string]bool, len(row.Attempts))
	for i, entry := range row.Attempts {
		if !identifier.MatchString(entry.Owner) || !identifier.MatchString(entry.Batch) || entry.StartedAt.IsZero() || seen[entry.Batch] {
			return nil, errorAudit
		}
		seen[entry.Batch] = true
		record := storage.MigrationAttempt{Version: row.Version, InstanceID: entry.Owner, BatchID: entry.Batch,
			State: entry.State, StartedAt: entry.StartedAt.UTC().Format(time.RFC3339Nano)}
		isLast := i == len(row.Attempts)-1
		switch entry.State {
		case migrationRunning:
			lease := row.Lease
			if !isLast || row.State != preparedState || entry.FinishedAt != nil || lease == nil ||
				lease.Owner != entry.Owner || lease.Batch != entry.Batch || lease.Until.IsZero() {
				return nil, errorAudit
			}
			record.LeaseUntil = lease.Until.UTC().Format(time.RFC3339Nano)
		case appliedState, migrationFailed, migrationInterrupted:
			if entry.FinishedAt == nil || entry.FinishedAt.IsZero() || (isLast && row.Lease != nil) {
				return nil, errorAudit
			}
			if entry.State == appliedState && (!isLast || row.State != appliedState || row.AppliedAt == nil || !entry.FinishedAt.Equal(*row.AppliedAt)) {
				return nil, errorAudit
			}
			record.FinishedAt = entry.FinishedAt.UTC().Format(time.RFC3339Nano)
		default:
			return nil, errorAudit
		}
		attempts = append(attempts, record)
	}
	if row.State == appliedState && attempts[len(attempts)-1].State != appliedState {
		return nil, errorAudit
	}
	return attempts, nil
}

func (s *Store) migrationInstanceID() string {
	if s.instanceID != "" {
		return s.instanceID
	}
	return "mongo-" + strings.ToLower(rand.Text())
}

func newCatalogLease(plan migrationCatalog, owner string) catalogLease {
	return catalogLease{version: plan.Version, digest: plan.Digest, owner: owner, batch: strings.ToLower(rand.Text())}
}

func (lease catalogLease) prepared() bson.D {
	return bson.D{{Key: "_id", Value: lease.version}, {Key: "sha256", Value: lease.digest}, {Key: "state", Value: preparedState}}
}

func (lease catalogLease) active() bson.D {
	return append(lease.prepared(), bson.E{Key: "migration_lock.owner", Value: lease.owner},
		bson.E{Key: "migration_lock.batch", Value: lease.batch},
		bson.E{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$migration_lock.until", "$$NOW"}}}})
}

func catalogLeaseDeadline(duration time.Duration) bson.D {
	return bson.D{{Key: "$add", Value: bson.A{"$$NOW", duration.Milliseconds()}}}
}

func (s *Store) claimCatalogLease(ctx context.Context, lease catalogLease, duration time.Duration) (bool, error) {
	expiry := bson.D{{Key: "$ifNull", Value: bson.A{"$migration_lock.until", time.Unix(0, 0).UTC()}}}
	filter := append(lease.prepared(), bson.E{Key: "$expr", Value: bson.D{{Key: "$lte", Value: bson.A{expiry, "$$NOW"}}}})
	active := bson.D{{Key: "owner", Value: lease.owner}, {Key: "batch", Value: lease.batch}, {Key: "until", Value: catalogLeaseDeadline(duration)}}
	started := bson.D{{Key: "owner", Value: lease.owner}, {Key: "batch", Value: lease.batch},
		{Key: "state", Value: migrationRunning}, {Key: "started_at", Value: "$$NOW"}}
	attempts := bson.D{{Key: "$concatArrays", Value: bson.A{finishCatalogAttempt(migrationInterrupted), bson.A{started}}}}
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{
		{Key: "migration_lock", Value: active}, {Key: "migration_attempts", Value: attempts},
	}}}}
	err := s.db.Collection(ledgerCollection).FindOneAndUpdate(ctx, filter, update).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, probeError(ctx, "could not acquire the MongoDB migration lease")
	}
	return true, nil
}

// finishCatalogAttempt only updates the running entry. Previously finished
// attempts remain part of the migration receipt.
func finishCatalogAttempt(state string) bson.D {
	match := bson.D{{Key: "$eq", Value: bson.A{"$$attempt.state", migrationRunning}}}
	finish := bson.D{{Key: "$mergeObjects", Value: bson.A{"$$attempt", bson.D{
		{Key: "state", Value: state}, {Key: "finished_at", Value: "$$NOW"},
	}}}}
	return bson.D{{Key: "$map", Value: bson.D{
		{Key: "input", Value: bson.D{{Key: "$ifNull", Value: bson.A{"$migration_attempts", bson.A{}}}}},
		{Key: "as", Value: "attempt"},
		{Key: "in", Value: bson.D{{Key: "$cond", Value: bson.A{match, finish, "$$attempt"}}}},
	}}}
}

func (s *Store) renewCatalogLease(ctx context.Context, lease catalogLease, duration time.Duration) error {
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "migration_lock.until", Value: catalogLeaseDeadline(duration)}}}}}
	result, err := s.db.Collection(ledgerCollection).UpdateOne(ctx, lease.active(), update)
	if err != nil {
		return probeError(ctx, "could not renew the MongoDB migration lease")
	}
	if result.MatchedCount != 1 {
		return errors.New("MongoDB migration lease is no longer owned by this attempt")
	}
	return nil
}

func (s *Store) closeCatalogLease(ctx context.Context, lease catalogLease, outcome string) (bool, error) {
	set := bson.D{{Key: "migration_attempts", Value: finishCatalogAttempt(outcome)}}
	if outcome == appliedState {
		set = append(set, bson.E{Key: "state", Value: appliedState}, bson.E{Key: "applied_at", Value: "$$NOW"})
	}
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: set}}, bson.D{{Key: "$unset", Value: "migration_lock"}}}
	result, err := s.db.Collection(ledgerCollection).UpdateOne(ctx, lease.active(), update)
	if err != nil {
		return false, probeError(ctx, "could not record the MongoDB catalog migration outcome; audit before retrying")
	}
	return result.MatchedCount == 1, nil
}

func (s *Store) finishOwnedCatalog(ctx context.Context, plans []migrationCatalog, plan migrationCatalog, lease catalogLease) (storage.MigrationStatus, error) {
	if err := s.withCatalogLease(ctx, lease, catalogLeaseDuration, catalogRenewInterval, func(ddlCtx context.Context) error {
		return s.checkCatalog(ddlCtx, plan, true)
	}); err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_, outcomeErr := s.closeCatalogLease(cleanup, lease, migrationFailed)
		return storage.MigrationStatus{}, errors.Join(err, outcomeErr)
	}
	sealed, err := s.closeCatalogLease(ctx, lease, appliedState)
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	status, err := s.auditCatalog(ctx, plans)
	if err != nil {
		return status, err
	}
	if status.Version < plan.Version {
		return storage.MigrationStatus{}, errors.New("MongoDB migration lease expired before confirmation. Retry the upgrade")
	}
	if sealed {
		status.Recorded = []storage.MigrationRecord{status.History[plan.Version-1]}
	}
	return status, nil
}

func (s *Store) withCatalogLease(ctx context.Context, lease catalogLease, duration, renewEvery time.Duration, run func(context.Context) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		tick := time.NewTicker(renewEvery)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if err := s.renewCatalogLease(ctx, lease, duration); err != nil {
					cancel(err)
					return
				}
			}
		}
	}()
	err := run(ctx)
	cause := context.Cause(ctx)
	cancel(nil)
	<-stopped
	return errors.Join(err, cause)
}

func waitForCatalogLease(ctx context.Context) error {
	timer := time.NewTimer(catalogLeasePoll)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
