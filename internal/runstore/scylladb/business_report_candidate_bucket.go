// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"math"
	"strings"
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

// candidateSnapshot reads the ledger and requested candidates from one
// partition at the same serial consistency used by the individual reads.
func (r businessReportCandidateBucket) candidateSnapshot(ctx context.Context, ids []string) (int64, []string, error) {
	args := []any{r.key, businessReportProjectLedger, businessReportProjectCountKey}
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if _, requested := seen[id]; !requested {
			args = append(args, businessReportProjectCandidate, id)
			seen[id] = false
		}
	}
	query := "SELECT entry_kind," + r.idColumn + ",entry_count FROM " + r.table +
		" WHERE " + r.partition + "=? AND (entry_kind," + r.idColumn + ") IN ((?,?)" +
		strings.Repeat(",(?,?)", len(seen)) + ")"
	rows := assignmentRead(r.session, ctx, query, args...).Iter()
	var count int64 = -1
	var kind int
	var key string
	var value *int64
	for rows.Scan(&kind, &key, &value) {
		found, requested := seen[key]
		switch {
		case kind == businessReportProjectLedger && key == businessReportProjectCountKey && value != nil && *value >= 0 && count < 0:
			count = *value
		case kind == businessReportProjectCandidate && requested && !found:
			seen[key] = true
		default:
			return 0, nil, errors.Join(r.unavailable, rows.Close())
		}
	}
	if err := rows.Close(); err != nil {
		return 0, nil, errors.Join(r.unavailable, err)
	}
	if count < 0 {
		return 0, nil, r.unavailable
	}
	missing := make([]string, 0, len(ids))
	for _, id := range ids {
		if !seen[id] {
			missing = append(missing, id)
			seen[id] = true
		}
	}
	return count, missing, nil
}

// prepareCandidate must finish before the corresponding authority row can
// first be published. A losing authority CAS leaves a safe extra candidate.
func (r businessReportCandidateBucket) prepareCandidate(ctx context.Context, id string) error {
	_, err := r.prepareCandidates(ctx, []string{id}, -1)
	return err
}

// A nonnegative hint comes from a prior acknowledged operation for this
// bucket. The ledger and all candidate absence conditions still enter one CAS.
func (r businessReportCandidateBucket) prepareCandidates(ctx context.Context, ids []string, countHint int64) (int64, error) {
	for _, id := range ids {
		if !r.validID(id) {
			return -1, r.unavailable
		}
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
	if countHint >= 0 && int64(len(ids)) <= math.MaxInt64-countHint {
		unique := make(map[string]struct{}, len(ids))
		candidates := make([]string, 0, len(ids))
		for _, id := range ids {
			if _, exists := unique[id]; !exists {
				unique[id] = struct{}{}
				candidates = append(candidates, id)
			}
		}
		count, applied, err := r.insertCandidates(ctx, countHint, candidates)
		mark(&write)
		if applied && err == nil {
			return count, nil
		}
		if err != nil {
			count, err := r.confirmCandidates(ctx, ids, err)
			mark(&entryRead)
			return count, err
		}
		// A competing writer or an existing candidate rejected the hint.
		// Recover with the normal serial snapshot.
	}
	for range maxProjectCASAttempts {
		count, missing, err := r.candidateSnapshot(ctx, ids)
		mark(&bucketRead)
		if err != nil {
			return -1, err
		}
		if count == math.MaxInt64 || int64(len(missing)) > math.MaxInt64-count {
			return -1, r.unavailable
		}
		if len(missing) == 0 {
			return count, nil
		}
		nextCount, applied, err := r.insertCandidates(ctx, count, missing)
		mark(&write)
		if applied && err == nil {
			return nextCount, nil
		}
		if err != nil {
			count, err := r.confirmCandidates(ctx, ids, err)
			mark(&entryRead)
			return count, err
		}
	}
	return -1, r.unavailable
}

func (r businessReportCandidateBucket) insertCandidates(ctx context.Context, count int64, ids []string) (int64, bool, error) {
	nextCount := count + int64(len(ids))
	batch := newBusinessCatalogBatch(r.session, ctx)
	batch.Query("UPDATE "+r.table+" SET entry_count=? WHERE "+r.partition+"=? AND entry_kind=? AND "+r.idColumn+"=? IF entry_count=?",
		nextCount, r.key, businessReportProjectLedger, businessReportProjectCountKey, count)
	for _, id := range ids {
		batch.Query("INSERT INTO "+r.table+" ("+r.partition+",entry_kind,"+r.idColumn+") VALUES (?,?,?) IF NOT EXISTS",
			r.key, businessReportProjectCandidate, id)
	}
	applied, err := applyBusinessCatalogBatch(r.session, batch)
	return nextCount, applied, err
}

func (r businessReportCandidateBucket) confirmCandidates(ctx context.Context, ids []string, writeErr error) (int64, error) {
	count, missing, readErr := r.candidateSnapshot(ctx, ids)
	if readErr == nil && len(missing) == 0 {
		return count, nil
	}
	return -1, errors.Join(r.unavailable, writeErr, readErr)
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
