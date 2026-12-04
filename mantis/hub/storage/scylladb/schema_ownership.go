// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gocql/gocql"
	"mantis.local/mantis/hub/storage"
)

const (
	ownedCatalogVersion    = 4
	migrationLeaseDuration = time.Minute
	migrationRunning       = "running"
	migrationInterrupted   = "interrupted"
	migrationFailed        = "failed"
)

var errMigrationOwnership = errors.New("ScyllaDB migration write ownership could not be confirmed")

type migrationOwnershipStorage interface {
	readMigrationOwnership(context.Context, int, string) (migrationOwnership, error)
	writeMigrationOwnership(context.Context, int, string, int64, time.Time, []storage.MigrationAttempt, bool, bool) error
	leaseTime(context.Context) (time.Time, error)
}

type migrationLeaseCoordinator struct{ db migrationOwnershipStorage }

type migrationOwner struct{ instance, batch string }

type migrationClaim uint8

const (
	migrationAcquired migrationClaim = iota + 1
	migrationBusy
	migrationComplete
)

type migrationOwnership struct {
	revision   int64
	leaseUntil time.Time
	attempts   []storage.MigrationAttempt
}

func (state migrationOwnership) latest() storage.MigrationAttempt {
	if len(state.attempts) == 0 {
		return storage.MigrationAttempt{}
	}
	return state.attempts[len(state.attempts)-1]
}

func (owner migrationOwner) matches(attempt storage.MigrationAttempt) bool {
	return owner.instance == attempt.InstanceID && owner.batch == attempt.BatchID
}

func (db *cqlCatalog) readMigrationOwnership(ctx context.Context, version int, digest string) (migrationOwnership, error) {
	var state migrationOwnership
	var storedDigest string
	var raw []byte
	statement := "SELECT sha256, revision, lease_until, attempts FROM " + db.keyspace() + ".schema_migration_ownership WHERE version = ?"
	err := db.session.QueryWithContext(ctx, statement, version).Consistency(gocql.LocalSerial).
		Scan(&storedDigest, &state.revision, &state.leaseUntil, &raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return state, nil
	}
	if err != nil {
		return state, probeError(ctx, "could not read the ScyllaDB migration ownership ledger")
	}
	if storedDigest != digest || state.revision < 1 || json.Unmarshal(raw, &state.attempts) != nil || !state.valid(version) {
		return migrationOwnership{}, errors.New("ScyllaDB migration ownership differs from its catalog")
	}
	return state, nil
}

func (state migrationOwnership) valid(version int) bool {
	if len(state.attempts) == 0 {
		return false
	}
	seen := make(map[string]bool, len(state.attempts))
	for index, attempt := range state.attempts {
		started, err := time.Parse(time.RFC3339Nano, attempt.StartedAt)
		if err != nil || attempt.Version != version || !storage.ValidRuntimeIdentifier(attempt.InstanceID) ||
			!storage.ValidRuntimeIdentifier(attempt.BatchID) || seen[attempt.BatchID] || attempt.LeaseUntil != "" {
			return false
		}
		seen[attempt.BatchID] = true
		last := index == len(state.attempts)-1
		switch attempt.State {
		case migrationRunning:
			if !last || !state.leaseUntil.After(started) || attempt.FinishedAt != "" {
				return false
			}
		case appliedState, migrationFailed, migrationInterrupted:
			finished, err := time.Parse(time.RFC3339Nano, attempt.FinishedAt)
			if err != nil || finished.Before(started) || (attempt.State == appliedState && !last) ||
				(last && !state.leaseUntil.IsZero()) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// claimMigration publishes the interrupted outcome and successor attempt with one LWT.
func (control migrationLeaseCoordinator) claimMigration(ctx context.Context, version int, digest string, owner migrationOwner) (migrationClaim, error) {
	current, err := control.db.readMigrationOwnership(ctx, version, digest)
	if err != nil {
		return 0, err
	}
	latest := current.latest()
	if latest.State == appliedState {
		return migrationComplete, nil
	}
	now, err := control.db.leaseTime(ctx)
	if err != nil {
		return 0, err
	}
	if latest.State == migrationRunning && current.leaseUntil.After(now) {
		if owner.matches(latest) {
			return migrationAcquired, nil
		}
		return migrationBusy, nil
	}
	for _, entry := range current.attempts {
		if owner.matches(entry) {
			return 0, errMigrationOwnership
		}
	}
	at := now.Format(time.RFC3339Nano)
	if latest.State == migrationRunning {
		current.attempts[len(current.attempts)-1].State = migrationInterrupted
		current.attempts[len(current.attempts)-1].FinishedAt = at
	}
	attempts := append(current.attempts, storage.MigrationAttempt{Version: version, InstanceID: owner.instance,
		BatchID: owner.batch, State: migrationRunning, StartedAt: at})
	deadline := now.Add(migrationLeaseDuration)
	err = control.db.writeMigrationOwnership(ctx, version, digest, current.revision, deadline, attempts, latest.State == migrationRunning, false)
	if err == nil {
		return migrationAcquired, nil
	}
	// A lost LWT reply is reconciled through the serial read, never from the client error.
	observed, readErr := control.db.readMigrationOwnership(ctx, version, digest)
	last := observed.latest()
	if readErr != nil {
		return 0, errors.Join(err, readErr)
	}
	if last.State == appliedState {
		return migrationComplete, nil
	}
	if last.State == migrationRunning {
		if owner.matches(last) {
			return migrationAcquired, nil
		}
		return migrationBusy, nil
	}
	return 0, err
}

func (control migrationLeaseCoordinator) finishMigration(ctx context.Context, version int, digest string, owner migrationOwner, result string) error {
	state, err := control.db.readMigrationOwnership(ctx, version, digest)
	if err != nil {
		return err
	}
	attempt := state.latest()
	if !owner.matches(attempt) {
		return errMigrationOwnership
	}
	if attempt.State == result {
		return nil
	}
	if attempt.State != migrationRunning || (result != appliedState && result != migrationFailed) {
		return errMigrationOwnership
	}
	now, err := control.db.leaseTime(ctx)
	if err != nil {
		return err
	}
	state.attempts[len(state.attempts)-1].State = result
	state.attempts[len(state.attempts)-1].FinishedAt = now.Format(time.RFC3339Nano)
	err = control.db.writeMigrationOwnership(ctx, version, digest, state.revision, time.Time{}, state.attempts, false, true)
	if err == nil {
		return nil
	}
	observed, readErr := control.db.readMigrationOwnership(ctx, version, digest)
	if readErr == nil && owner.matches(observed.latest()) && observed.latest().State == result {
		return nil
	}
	return errors.Join(err, readErr)
}

func (control migrationLeaseCoordinator) renewMigration(ctx context.Context, version int, digest string, owner migrationOwner) error {
	state, err := control.db.readMigrationOwnership(ctx, version, digest)
	if err != nil {
		return err
	}
	if !owner.matches(state.latest()) || state.latest().State != migrationRunning {
		return errMigrationOwnership
	}
	now, err := control.db.leaseTime(ctx)
	if err != nil {
		return err
	}
	deadline := now.Add(migrationLeaseDuration)
	err = control.db.writeMigrationOwnership(ctx, version, digest, state.revision, deadline, state.attempts, false, true)
	if err == nil {
		return nil
	}
	observed, readErr := control.db.readMigrationOwnership(ctx, version, digest)
	if readErr == nil && owner.matches(observed.latest()) && observed.latest().State == migrationRunning &&
		!observed.leaseUntil.Before(deadline) {
		return nil
	}
	return errors.Join(err, readErr)
}

func (db *cqlCatalog) writeMigrationOwnership(ctx context.Context, version int, digest string, revision int64,
	deadline time.Time, attempts []storage.MigrationAttempt, requireExpired, requireLive bool) error {
	if !(migrationOwnership{leaseUntil: deadline, attempts: attempts}).valid(version) {
		return errMigrationOwnership
	}
	raw, err := json.Marshal(attempts)
	if err != nil {
		return err
	}
	var leaseUntil any
	if !deadline.IsZero() {
		leaseUntil = deadline
	}
	table := db.keyspace() + ".schema_migration_ownership"
	var applied bool
	if revision == 0 {
		applied, err = db.executeCAS(ctx, "INSERT INTO "+table+
			" (version, sha256, revision, lease_until, attempts) VALUES (?, ?, 1, ?, ?) IF NOT EXISTS",
			version, digest, leaseUntil, raw)
	} else {
		condition := " IF revision = ? AND sha256 = ?"
		if requireExpired {
			condition += " AND lease_until <= currentTimestamp()"
		}
		if requireLive {
			condition += " AND lease_until > currentTimestamp()"
		}
		applied, err = db.executeCAS(ctx, "UPDATE "+table+
			" SET revision = ?, lease_until = ?, attempts = ? WHERE version = ?"+condition,
			revision+1, leaseUntil, raw, version, revision, digest)
	}
	if err != nil || !applied {
		return probeError(ctx, errMigrationOwnership.Error())
	}
	return nil
}

func (s *Schema) waitForMigration(ctx context.Context, pending storage.MigrationRecord, owner migrationOwner) (migrationClaim, error) {
	if s.ownership == nil {
		return migrationAcquired, nil
	}
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		claim, err := s.ownership.claimMigration(ctx, pending.Version, pending.SHA256, owner)
		if err != nil || claim != migrationBusy {
			return claim, err
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ticker.C:
		}
	}
}

// auditMigrationOwnership keeps the legacy CQL ledger immutable and adds native attempt evidence.
func (s *Schema) auditMigrationOwnership(ctx context.Context, status storage.MigrationStatus) (storage.MigrationStatus, error) {
	if s.ownership == nil {
		return status, nil
	}
	present, err := s.checkTable(ctx, ownershipCatalogTable)
	if err != nil || !present {
		return status, err
	}
	for index, migration := range s.migrationPlan() {
		version := index + 1
		state, err := s.ownership.db.readMigrationOwnership(ctx, version, migration.digest())
		if err != nil {
			return storage.MigrationStatus{}, err
		}
		latest := state.latest()
		if version >= ownedCatalogVersion && version <= status.Version && latest.State != appliedState {
			return storage.MigrationStatus{}, fmt.Errorf("ScyllaDB CQL %03d has no completed migration ownership record", version)
		}
		if version <= status.Version && latest.State == appliedState {
			status.History[index].InstanceID = latest.InstanceID
			status.History[index].BatchID = latest.BatchID
		}
		if latest.State == migrationRunning {
			state.attempts[len(state.attempts)-1].LeaseUntil = state.leaseUntil.UTC().Format(time.RFC3339Nano)
		}
		status.Attempts = append(status.Attempts, state.attempts...)
	}
	for i, item := range status.Recorded {
		status.Recorded[i] = status.History[item.Version-1]
	}
	return status, nil
}

func (s *Schema) prepareMigrationOwnership(ctx context.Context) error {
	if s.ownership == nil {
		return nil
	}
	return s.applyAndCheckTable(ctx, ownershipCatalogTable, catalogTable{}, strings.TrimSuffix(strings.TrimSpace(ownershipDDL), ";"))
}

func (s *Schema) failMigration(ctx context.Context, pending storage.MigrationRecord, owner migrationOwner, cause error) error {
	if s.ownership == nil {
		return cause
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return errors.Join(cause, s.ownership.finishMigration(cleanup, pending.Version, pending.SHA256, owner, migrationFailed))
}
