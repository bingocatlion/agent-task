// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/gocql/gocql"
)

// A counted bucket has one immutable scope and append-only candidate IDs.
// The count and each new candidate are written in the same Paxos operation.
type businessReportCandidateBucket struct {
	session                    *gocql.Session
	table, partition, idColumn string
	key                        any
	validID                    func(string) bool
	unavailable                error
}

func (r businessReportCandidateBucket) initialize(ctx context.Context) error {
	query := "INSERT INTO " + r.table + " (" + r.partition + ",entry_kind," + r.idColumn + ",entry_count) VALUES (?,?,?,0) IF NOT EXISTS"
	applied, err := assignmentCAS(r.session, ctx, query, r.key, businessReportProjectLedger, businessReportProjectCountKey)
	if err == nil && applied {
		return nil
	}
	if _, readErr := r.count(ctx); readErr != nil {
		return errors.Join(r.unavailable, err, readErr)
	}
	return nil
}

func (r businessReportCandidateBucket) count(ctx context.Context) (int64, error) {
	var count *int64
	query := "SELECT entry_count FROM " + r.table + " WHERE " + r.partition + "=? AND entry_kind=? AND " + r.idColumn + "=?"
	if err := assignmentRead(r.session, ctx, query, r.key, businessReportProjectLedger, businessReportProjectCountKey).Scan(&count); err != nil {
		return 0, errors.Join(r.unavailable, err)
	}
	if count == nil || *count < 0 {
		return 0, r.unavailable
	}
	return *count, nil
}

func (r businessReportCandidateBucket) contains(ctx context.Context, id string) (bool, error) {
	var candidate string
	query := "SELECT " + r.idColumn + " FROM " + r.table + " WHERE " + r.partition + "=? AND entry_kind=? AND " + r.idColumn + "=?"
	err := assignmentRead(r.session, ctx, query, r.key, businessReportProjectCandidate, id).Scan(&candidate)
	if errors.Is(err, gocql.ErrNotFound) {
		return false, nil
	}
	if err != nil || candidate != id {
		return false, errors.Join(r.unavailable, err)
	}
	return true, nil
}

// candidateSnapshot reads the ledger and requested candidate from one
// partition at the same serial consistency used by the individual reads.
func (r businessReportCandidateBucket) candidateSnapshot(ctx context.Context, id string) (int64, bool, error) {
	query := "SELECT entry_kind," + r.idColumn + ",entry_count FROM " + r.table +
		" WHERE " + r.partition + "=? AND (entry_kind," + r.idColumn + ") IN ((?,?),(?,?))"
	rows := assignmentRead(r.session, ctx, query, r.key, businessReportProjectLedger, businessReportProjectCountKey,
		businessReportProjectCandidate, id).Iter()
	var count int64 = -1
	var found bool
	var kind int
	var key string
	var value *int64
	for rows.Scan(&kind, &key, &value) {
		switch {
		case kind == businessReportProjectLedger && key == businessReportProjectCountKey && value != nil && *value >= 0 && count < 0:
			count = *value
		case kind == businessReportProjectCandidate && key == id && !found:
			found = true
		default:
			return 0, false, errors.Join(r.unavailable, rows.Close())
		}
	}
	if err := rows.Close(); err != nil {
		return 0, false, errors.Join(r.unavailable, err)
	}
	if count < 0 {
		return 0, false, r.unavailable
	}
	return count, found, nil
}

// prepareCandidate must finish before the corresponding authority row can
// first be published. A losing authority CAS leaves a safe extra candidate.
func (r businessReportCandidateBucket) prepareCandidate(ctx context.Context, id string) error {
	if !r.validID(id) {
		return r.unavailable
	}
	var bucketRead, entryRead, write time.Duration
	mark := func(*time.Duration) {}
	if observe := fixedAdmissionSubmitObserver(ctx); observe != nil {
		started := time.Now()
		mark = func(span *time.Duration) {
			finished := time.Now()
			*span += finished.Sub(started)
			started = finished
		}
		defer func() {
			observe("command_report_bucket_read", bucketRead)
			observe("command_report_entry_read", entryRead)
			observe("command_report_cas", write)
		}()
	}
	for range maxProjectCASAttempts {
		count, found, err := r.candidateSnapshot(ctx, id)
		mark(&bucketRead)
		if err != nil {
			return err
		}
		if count == math.MaxInt64 {
			return r.unavailable
		}
		if found {
			return nil
		}
		batch := newBusinessCatalogBatch(r.session, ctx)
		batch.Query("UPDATE "+r.table+" SET entry_count=? WHERE "+r.partition+"=? AND entry_kind=? AND "+r.idColumn+"=? IF entry_count=?",
			count+1, r.key, businessReportProjectLedger, businessReportProjectCountKey, count)
		batch.Query("INSERT INTO "+r.table+" ("+r.partition+",entry_kind,"+r.idColumn+") VALUES (?,?,?) IF NOT EXISTS",
			r.key, businessReportProjectCandidate, id)
		applied, err := applyBusinessCatalogBatch(r.session, batch)
		mark(&write)
		if applied && err == nil {
			return nil
		}
		if err != nil {
			found, readErr := r.contains(ctx, id)
			mark(&entryRead)
			if readErr == nil && found {
				return nil
			}
			return errors.Join(r.unavailable, err, readErr)
		}
	}
	return r.unavailable
}

func (r businessReportCandidateBucket) walk(ctx context.Context, visit func(string)) error {
	return r.walkWithBudget(ctx, nil, visit)
}

func (r businessReportCandidateBucket) walkWithBudget(ctx context.Context, reserve func(int64) error, visit func(string)) error {
	count, err := r.count(ctx)
	if err != nil {
		return err
	}
	if reserve != nil {
		if err := reserve(count); err != nil {
			return err
		}
	}
	query := "SELECT " + r.idColumn + " FROM " + r.table + " WHERE " + r.partition + "=? AND entry_kind=?"
	rows := r.session.QueryWithContext(ctx, query, r.key, businessReportProjectCandidate).Consistency(gocql.LocalQuorum).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(projectPageSize).Iter()
	var seen int64
	var previous, id string
	for rows.Scan(&id) {
		seen++
		if seen > count || !r.validID(id) || id <= previous {
			return errors.Join(r.unavailable, rows.Close())
		}
		previous = id
		visit(id)
	}
	if err := rows.Close(); err != nil {
		return errors.Join(r.unavailable, err)
	}
	if seen != count {
		return r.unavailable
	}
	return nil
}
