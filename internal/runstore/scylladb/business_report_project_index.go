// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"

	"github.com/gocql/gocql"
)

const (
	businessReportProjectBuckets   = 32
	businessReportProjectLedger    = 0
	businessReportProjectCandidate = 1
	businessReportProjectCountKey  = "coverage"
)

// businessReportProjectIndex is an append-only candidate directory. Each
// bucket's count and a newly claimed project ID share one conditional write.
// The count proves when an empty page represents an empty bucket instead of
// lost candidate data. Candidates are never a source of project authority.
type businessReportProjectIndex struct {
	session *gocql.Session
	table   string
}

func newBusinessReportProjectIndex(session *gocql.Session, keyspace string) *businessReportProjectIndex {
	return &businessReportProjectIndex{session: session, table: qualifiedTable(keyspace, businessReportProjectTable)}
}

func businessReportProjectBucket(id string) int {
	return int(sha256.Sum256([]byte(id))[0]) % businessReportProjectBuckets
}

func (r *businessReportProjectIndex) initializeBucket(ctx context.Context, bucket int) error {
	query := "INSERT INTO " + r.table + " (bucket,entry_kind,project_id,entry_count) VALUES (?,?,?,0) IF NOT EXISTS"
	applied, err := assignmentCAS(r.session, ctx, query, bucket, businessReportProjectLedger, businessReportProjectCountKey)
	if err == nil && applied {
		return nil
	}
	if _, readErr := r.count(ctx, bucket); readErr != nil {
		return errors.Join(errBusinessReportProjectCatalog, err, readErr)
	}
	return nil
}

func (r *businessReportProjectIndex) count(ctx context.Context, bucket int) (int64, error) {
	var count *int64
	query := "SELECT entry_count FROM " + r.table + " WHERE bucket=? AND entry_kind=? AND project_id=?"
	if err := assignmentRead(r.session, ctx, query, bucket, businessReportProjectLedger, businessReportProjectCountKey).Scan(&count); err != nil {
		return 0, errors.Join(errBusinessReportProjectCatalog, err)
	}
	if count == nil || *count < 0 {
		return 0, errBusinessReportProjectCatalog
	}
	return *count, nil
}

func (r *businessReportProjectIndex) contains(ctx context.Context, bucket int, id string) (bool, error) {
	var candidate string
	query := "SELECT project_id FROM " + r.table + " WHERE bucket=? AND entry_kind=? AND project_id=?"
	err := assignmentRead(r.session, ctx, query, bucket, businessReportProjectCandidate, id).Scan(&candidate)
	if errors.Is(err, gocql.ErrNotFound) {
		return false, nil
	}
	if err != nil || candidate != id {
		return false, errors.Join(errBusinessReportProjectCatalog, err)
	}
	return true, nil
}

// prepareCandidate must finish before the corresponding authority row can
// first be published. A losing authority CAS leaves a safe extra candidate.
func (r *businessReportProjectIndex) prepareCandidate(ctx context.Context, id string) error {
	if !validProjectID(id) {
		return errBusinessReportProjectCatalog
	}
	bucket := businessReportProjectBucket(id)
	for range maxProjectCASAttempts {
		count, err := r.count(ctx, bucket)
		if err != nil {
			return err
		}
		if count == math.MaxInt64 {
			return errBusinessReportProjectCatalog
		}
		found, err := r.contains(ctx, bucket, id)
		if err != nil || found {
			return err
		}
		batch := newBusinessCatalogBatch(r.session, ctx)
		batch.Query("UPDATE "+r.table+" SET entry_count=? WHERE bucket=? AND entry_kind=? AND project_id=? IF entry_count=?",
			count+1, bucket, businessReportProjectLedger, businessReportProjectCountKey, count)
		batch.Query("INSERT INTO "+r.table+" (bucket,entry_kind,project_id) VALUES (?,?,?) IF NOT EXISTS",
			bucket, businessReportProjectCandidate, id)
		applied, err := applyBusinessCatalogBatch(r.session, batch)
		if applied && err == nil {
			return nil
		}
		if err != nil {
			found, readErr := r.contains(ctx, bucket, id)
			if readErr == nil && found {
				return nil
			}
			return errors.Join(errBusinessReportProjectCatalog, err, readErr)
		}
	}
	return errBusinessReportProjectCatalog
}

func (r *businessReportProjectIndex) walkBucket(ctx context.Context, bucket int, visit func(string)) error {
	count, err := r.count(ctx, bucket)
	if err != nil {
		return err
	}
	query := "SELECT project_id FROM " + r.table + " WHERE bucket=? AND entry_kind=?"
	rows := r.session.QueryWithContext(ctx, query, bucket, businessReportProjectCandidate).Consistency(gocql.LocalQuorum).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(projectPageSize).Iter()
	var seen int64
	var previous, id string
	for rows.Scan(&id) {
		seen++
		if seen > count || !validProjectID(id) || id <= previous || businessReportProjectBucket(id) != bucket {
			return errors.Join(errBusinessReportProjectCatalog, rows.Close())
		}
		previous = id
		visit(id)
	}
	if err := rows.Close(); err != nil {
		return errors.Join(errBusinessReportProjectCatalog, err)
	}
	if seen != count {
		return errBusinessReportProjectCatalog
	}
	return nil
}
