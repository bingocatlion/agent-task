// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/gocql/gocql"
)

const (
	repositoryHeadRecord  = "head"
	repositoryHeadActive  = "active"
	repositoryHeadDeleted = "deleted"
)

var ErrRepositoryDirectoryCommitUnknown = errors.New("ScyllaDB execution repository directory mutation could not be confirmed")

type repositoryDirectoryRow struct {
	id        string
	recordID  string
	projectID string
	scope     gocql.UUID
	version   int64
	op        gocql.UUID
	moveID    string
	phase     string
	payload   []byte
}

func (r *RepositoriesRepo) readRepositoryDirectory(ctx context.Context, id, recordID string) (repositoryDirectoryRow, bool, error) {
	if !validProjectID(id) || !validProjectID(recordID) {
		return repositoryDirectoryRow{}, false, nil
	}
	row := repositoryDirectoryRow{id: id, recordID: recordID}
	query := "SELECT project_id, scope_id, row_version, operation_id, move_id, phase, payload FROM " + r.directory +
		" WHERE repository_id = ? AND record_id = ?"
	err := r.session.QueryWithContext(ctx, query, id, recordID).Consistency(gocql.LocalSerial).
		Scan(&row.projectID, &row.scope, &row.version, &row.op, &row.moveID, &row.phase, &row.payload)
	if errors.Is(err, gocql.ErrNotFound) {
		return row, false, nil
	}
	if err != nil {
		return repositoryDirectoryRow{}, false, catalogFailure(ctx, "could not read the ScyllaDB execution repository directory")
	}
	if err := row.check(); err != nil {
		return repositoryDirectoryRow{}, false, err
	}
	return row, true, nil
}

func (row repositoryDirectoryRow) check() error {
	if !validProjectID(row.id) || !validProjectID(row.recordID) || !validProjectID(row.projectID) || row.version <= 0 ||
		row.scope == (gocql.UUID{}) || row.op == (gocql.UUID{}) || !validProjectID(row.phase) ||
		row.moveID != "" && (!validProjectID(row.moveID) || row.moveID == repositoryHeadRecord) ||
		len(row.payload) > maxRepositoryCatalogPayload {
		return errors.New("inconsistent ScyllaDB execution repository directory")
	}
	return nil
}

func (r *RepositoriesRepo) currentRepositoryDirectory(ctx context.Context, id string) (repositoryDirectoryRow, bool, error) {
	return r.readRepositoryDirectory(ctx, id, repositoryHeadRecord)
}

func (r *RepositoriesRepo) writeRepositoryDirectory(ctx context.Context, current, next repositoryDirectoryRow) (bool, error) {
	if err := next.check(); err != nil {
		return false, err
	}
	if current.version == math.MaxInt64 || next.version != current.version+1 ||
		current.version != 0 && (current.id != next.id || current.recordID != next.recordID || current.op == next.op) {
		return false, errors.New("invalid ScyllaDB execution repository directory transition")
	}
	var stmt string
	var args []any
	if current.version == 0 {
		stmt = "INSERT INTO " + r.directory + " (repository_id,record_id,project_id,scope_id,row_version,operation_id,move_id,phase,payload)" +
			" VALUES (?,?,?,?,?,?,?,?,?) IF NOT EXISTS"
		args = []any{next.id, next.recordID, next.projectID, next.scope, next.version, next.op, next.moveID, next.phase, next.payload}
	} else {
		stmt = "UPDATE " + r.directory + " SET project_id=?,scope_id=?,row_version=?,operation_id=?,move_id=?,phase=?,payload=?" +
			" WHERE repository_id=? AND record_id=? IF row_version=? AND operation_id=?"
		args = []any{next.projectID, next.scope, next.version, next.op, next.moveID, next.phase, next.payload,
			next.id, next.recordID, current.version, current.op}
	}
	applied, err := r.session.QueryWithContext(ctx, stmt, args...).Consistency(gocql.LocalQuorum).
		SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).MapScanCAS(make(map[string]any))
	if err == nil {
		return applied, nil
	}
	verify, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	stored, found, readErr := r.readRepositoryDirectory(verify, next.id, next.recordID)
	if readErr == nil && found && stored.version == next.version && stored.op == next.op {
		return true, nil
	}
	return false, ErrRepositoryDirectoryCommitUnknown
}

func advanceRepositoryDirectory(current repositoryDirectoryRow) (repositoryDirectoryRow, error) {
	if current.version == math.MaxInt64 {
		return repositoryDirectoryRow{}, errors.New("ScyllaDB execution repository directory version is exhausted")
	}
	next := current
	var err error
	next.version++
	next.op, err = gocql.RandomUUID()
	return next, err
}

func (r *RepositoriesRepo) reserveNewRepositoryDirectory(ctx context.Context, current repositoryDirectoryRow, id, projectID string) (bool, error) {
	next, err := advanceRepositoryDirectory(current)
	if err != nil {
		return false, err
	}
	next.scope, err = gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	next.id, next.recordID, next.projectID, next.phase = id, repositoryHeadRecord, projectID, repositoryHeadActive
	next.moveID, next.payload = "", nil
	return r.writeRepositoryDirectory(ctx, current, next)
}

func (r *RepositoriesRepo) markRepositoryDirectoryDeleted(ctx context.Context, current repositoryDirectoryRow) (bool, error) {
	next, err := advanceRepositoryDirectory(current)
	if err != nil {
		return false, err
	}
	next.phase, next.moveID, next.payload = repositoryHeadDeleted, "", nil
	return r.writeRepositoryDirectory(ctx, current, next)
}
