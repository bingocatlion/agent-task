// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const preparedState = "prepared"
const appliedState = "applied"

type ledgerRecord struct {
	Version    int                `bson:"_id"`
	SHA256     string             `bson:"sha256"`
	State      string             `bson:"state"`
	PreparedAt time.Time          `bson:"prepared_at"`
	AppliedAt  *time.Time         `bson:"applied_at,omitempty"`
	Lease      *catalogLeaseState `bson:"migration_lock,omitempty"`
	Attempts   []ledgerAttempt    `bson:"migration_attempts,omitempty"`
}

var _ storage.SchemaOps = (*Store)(nil)

// inspectLedger verifies a contiguous sequence with at most one prepared version.
func inspectLedger(rows []ledgerRecord, plans []migrationCatalog) (storage.MigrationStatus, error) {
	status := storage.MigrationStatus{TargetVersion: len(plans), History: []storage.MigrationRecord{}}
	if len(rows) != 0 && rows[0].Version == 1 && rows[0].State == mongoRestoreState {
		return storage.MigrationStatus{}, errors.New("MongoDB restore is in progress. Resume the original backup before starting the Hub")
	}
	if len(rows) > len(plans) {
		return storage.MigrationStatus{}, errors.New("MongoDB migration ledger contains an unsupported version")
	}
	for i, plan := range plans {
		record := storage.MigrationRecord{Version: plan.Version, Filename: plan.Filename, SHA256: plan.Digest, Origin: "mongodb-catalog", State: "pending"}
		if i >= len(rows) {
			status.Pending = append(status.Pending, record)
			continue
		}
		row := rows[i]
		if row.Version != plan.Version || row.SHA256 != plan.Digest || row.PreparedAt.IsZero() {
			return storage.MigrationStatus{}, errors.New("MongoDB migration ledger does not match the embedded manifest sequence")
		}
		record.State = row.State
		attempts, err := inspectCatalogAttempts(row)
		if err != nil {
			return storage.MigrationStatus{}, err
		}
		if len(attempts) != 0 {
			last := attempts[len(attempts)-1]
			record.InstanceID, record.BatchID = last.InstanceID, last.BatchID
			status.Attempts = append(status.Attempts, attempts...)
		}
		switch {
		case row.State == preparedState && row.AppliedAt == nil && i == len(rows)-1:
			record.RecordedAt = row.PreparedAt.UTC().Format(time.RFC3339Nano)
			status.Pending = append(status.Pending, record)
		case row.State == appliedState && row.AppliedAt != nil && !row.AppliedAt.IsZero():
			record.RecordedAt = row.AppliedAt.UTC().Format(time.RFC3339Nano)
			status.Version = plan.Version
			status.History = append(status.History, record)
		default:
			return storage.MigrationStatus{}, errors.New("MongoDB migration ledger contains an invalid state")
		}
	}
	return status, nil
}

// readMigrationStatus is read-only, including when the database is empty.
func (s *Store) readMigrationStatus(ctx context.Context, plans []migrationCatalog) (storage.MigrationStatus, error) {
	spec, err := s.collectionSpec(ctx, ledgerCollection)
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	if spec == nil {
		return inspectLedger(nil, plans)
	}
	if !collectionShape(spec) || !validatorMatches(spec, plans[0].Ledger.validator()) {
		return storage.MigrationStatus{}, errors.New("MongoDB migration ledger collection does not match its manifest")
	}
	cursor, err := s.db.Collection(ledgerCollection).Find(ctx, bson.D{},
		options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(len(plans)+1)))
	if err != nil {
		return storage.MigrationStatus{}, probeError(ctx, "could not read the MongoDB migration ledger")
	}
	var records []ledgerRecord
	if err = cursor.All(ctx, &records); err != nil {
		return storage.MigrationStatus{}, probeError(ctx, "could not decode the MongoDB migration ledger")
	}
	return inspectLedger(records, plans)
}

// Audit checks the ledger and every applied catalog component without writes.
func (s *Store) Audit(ctx context.Context) (storage.MigrationStatus, error) {
	plans, err := readCatalogs()
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	return s.auditCatalog(ctx, plans)
}

func (s *Store) auditCatalog(ctx context.Context, plans []migrationCatalog) (storage.MigrationStatus, error) {
	status, err := s.readMigrationStatus(ctx, plans)
	if err != nil {
		return status, err
	}
	for _, plan := range plans[:status.Version] {
		if err := s.checkCatalog(ctx, plan, false); err != nil {
			return storage.MigrationStatus{}, err
		}
	}
	return status, nil
}

// Migrate prepares and seals each additive catalog in order with majority writes.
func (s *Store) Migrate(ctx context.Context) (storage.MigrationStatus, error) {
	plans, err := readCatalogs()
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	return s.migrateCatalogs(ctx, plans)
}

// migrateCatalogs audits installed versions before advancing the ledger.
func (s *Store) migrateCatalogs(ctx context.Context, plans []migrationCatalog) (storage.MigrationStatus, error) {
	status, err := s.auditCatalog(ctx, plans)
	if err != nil || status.Version == len(plans) {
		return status, err
	}
	if status.Version == 0 {
		if err := s.ensureCollection(ctx, plans[0].Ledger, true); err != nil {
			return storage.MigrationStatus{}, err
		}
	}
	var recorded []storage.MigrationRecord
	owner := s.migrationInstanceID()
	for status.Version < len(plans) {
		plan := plans[status.Version]
		status, err = s.applyCatalog(ctx, plans, plan, owner)
		if err != nil {
			return storage.MigrationStatus{}, err
		}
		recorded = append(recorded, status.Recorded...)
	}
	status.Recorded = recorded
	return status, nil
}

// applyCatalog resumes idempotent DDL at the first unapplied migration and verifies the seal.
func (s *Store) applyCatalog(ctx context.Context, plans []migrationCatalog, plan migrationCatalog, owner string) (storage.MigrationStatus, error) {
	ledger := s.db.Collection(ledgerCollection)
	id := bson.D{{Key: "_id", Value: plan.Version}}
	_, err := ledger.UpdateOne(ctx, id, bson.D{{Key: "$setOnInsert", Value: bson.D{
		{Key: "sha256", Value: plan.Digest}, {Key: "state", Value: preparedState}, {Key: "prepared_at", Value: time.Now().UTC()},
	}}}, options.UpdateOne().SetUpsert(true))
	if err != nil && !mongo.IsDuplicateKeyError(err) {
		return storage.MigrationStatus{}, probeError(ctx, "could not prepare the MongoDB migration ledger")
	}
	lease := newCatalogLease(plan, owner)
	for {
		status, err := s.readMigrationStatus(ctx, plans)
		if err != nil {
			return status, err
		}
		if status.Version >= plan.Version {
			return s.auditCatalog(ctx, plans)
		}
		if status.Version != plan.Version-1 || len(status.Pending) == 0 || status.Pending[0].State != preparedState {
			return storage.MigrationStatus{}, errors.New("MongoDB migration preparation could not be confirmed")
		}
		claimed, err := s.claimCatalogLease(ctx, lease, catalogLeaseDuration)
		if err != nil {
			return storage.MigrationStatus{}, err
		}
		if claimed {
			return s.finishOwnedCatalog(ctx, plans, plan, lease)
		}
		if err := waitForCatalogLease(ctx); err != nil {
			return storage.MigrationStatus{}, err
		}
	}
}

func (s *Store) checkCatalog(ctx context.Context, plan migrationCatalog, apply bool) error {
	for _, def := range plan.Collections {
		if err := s.ensureCollection(ctx, def, apply); err != nil {
			return err
		}
	}
	for _, def := range plan.Indexes {
		if err := s.ensureIndex(ctx, def, apply); err != nil {
			return err
		}
	}
	return nil
}

// Identity exposes the MongoDB server version and verified catalog status.
func (s *Store) Identity(ctx context.Context) (storage.Identity, error) {
	status, err := s.Audit(ctx)
	if err != nil {
		return storage.Identity{}, err
	}
	var info struct{ Version string }
	if err := s.db.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&info); err != nil || info.Version == "" {
		return storage.Identity{}, probeError(ctx, "could not read the MongoDB server version")
	}
	return storage.Identity{Engine: "mongodb", EngineVersion: info.Version, SchemaVersion: status.Version, TargetVersion: status.TargetVersion}, nil
}
