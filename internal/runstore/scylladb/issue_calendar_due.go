// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"time"

	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

const (
	issueCalendarDueBuckets  = 16
	issueCalendarDuePage     = 12
	issueCalendarPagesPerRun = 4
	issueCalendarStageWait   = time.Minute
)

type issueCalendarDueCandidate struct {
	id, project                  string
	readyMS, predecessor, staged int64
	op                           gocql.UUID
}

type issueCalendarDueCursor struct {
	bucket int
	after  issueCalendarDueCandidate
}

func (cursor *issueCalendarDueCursor) advance() {
	cursor.bucket = (cursor.bucket + 1) % issueCalendarDueBuckets
	cursor.after = issueCalendarDueCandidate{}
}

func issueCalendarDueBucket(id string) int {
	return int(sha256.Sum256([]byte(id))[0]) % issueCalendarDueBuckets
}

func (candidate issueCalendarDueCandidate) matches(head issueCalendarHead) bool {
	return head.Schedule.Enabled && head.Schedule.ID == candidate.id && head.Schedule.ProjectID == candidate.project &&
		head.ReadyOp == candidate.op && head.readyMS == candidate.readyMS && head.revision > candidate.predecessor
}

func (r *IssueCalendar) stageDue(ctx context.Context, head issueCalendarHead, next *issueCalendarHead) error {
	if !next.Schedule.Enabled {
		next.ReadyOp, next.readyMS = gocql.UUID{}, 0
		return nil
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return err
	}
	next.ReadyOp = op
	if !next.validate(head.Schedule.ID, head.Schedule.ProjectID) {
		return errIssueCalendarRecord
	}
	return r.insertDue(ctx, issueCalendarDueCandidate{id: next.Schedule.ID, project: next.Schedule.ProjectID, readyMS: next.readyMS,
		op: op, predecessor: head.revision})
}

func (r *IssueCalendar) insertDue(ctx context.Context, candidate issueCalendarDueCandidate) error {
	id, project, ready, op := candidate.id, candidate.project, candidate.readyMS, candidate.op
	bucket := issueCalendarDueBucket(id)
	statement := `INSERT INTO ` + r.due + ` (bucket,ready_ms,schedule_id,operation_id,project_id,predecessor_revision,staged_ms)` +
		` VALUES (?,?,?,?,?,?,toUnixTimestamp(now())) IF NOT EXISTS`
	applied, err := r.query(ctx, statement, bucket, ready, id, op, project, candidate.predecessor).
		Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(map[string]any{})
	if err == nil && applied {
		return nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	var scope string
	var predecessor, staged int64
	statement = `SELECT project_id,predecessor_revision,staged_ms FROM ` + r.due + ` WHERE bucket=? AND ready_ms=? AND schedule_id=? AND operation_id=?`
	proofErr := r.query(proof, statement, bucket, ready, id, op).Consistency(gocql.LocalSerial).Scan(&scope, &predecessor, &staged)
	if proofErr == nil && scope == project && predecessor == candidate.predecessor && staged > 0 {
		return nil
	}
	return errors.Join(ErrIssueCalendarCommitUnknown, err, proofErr)
}

func (r *IssueCalendar) removeDue(ctx context.Context, candidate issueCalendarDueCandidate) error {
	statement := `DELETE FROM ` + r.due + ` WHERE bucket=? AND ready_ms=? AND schedule_id=? AND operation_id=?`
	return r.query(ctx, statement, issueCalendarDueBucket(candidate.id), candidate.readyMS, candidate.id, candidate.op).
		Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Idempotent(true).Exec()
}

// A failed or ambiguous proposal leaves a discoverable hint. A later scan
// retires it only when its exact predecessor cannot still commit that hint.
func (r *IssueCalendar) repairDue(ctx context.Context, head issueCalendarHead, candidate issueCalendarDueCandidate) error {
	if head.Schedule.ProjectID != candidate.project || head.revision < candidate.predecessor || head.ReadyOp == candidate.op {
		return errIssueCalendarRecord
	}
	if head.revision == candidate.predecessor {
		if head.now.Sub(time.UnixMilli(candidate.staged)) < issueCalendarStageWait || head.revision == math.MaxInt64 {
			return nil
		}
		applied, err := r.writeCalendar(ctx, head, head, nil, calendarHeadCurrent)
		if err != nil || !applied {
			return err
		}
		head.revision++
	}
	if head.Schedule.Version == 0 {
		if err := r.removeAbandonedCalendarProject(ctx, head); err != nil {
			return err
		}
	}
	return r.removeDue(ctx, candidate)
}

func (r *IssueCalendar) readDuePage(ctx context.Context, cursor issueCalendarDueCursor) ([]issueCalendarDueCandidate, error) {
	statement := `SELECT ready_ms,schedule_id,operation_id,project_id,predecessor_revision,staged_ms FROM ` + r.due + ` WHERE bucket=?`
	args := []any{cursor.bucket}
	if cursor.after.readyMS != 0 {
		statement += ` AND (ready_ms,schedule_id,operation_id) > (?,?,?)`
		args = append(args, cursor.after.readyMS, cursor.after.id, cursor.after.op)
	}
	rows := r.query(ctx, statement+` LIMIT ?`, append(args, issueCalendarDuePage)...).Consistency(gocql.LocalQuorum).Iter()
	page := make([]issueCalendarDueCandidate, 0, issueCalendarDuePage)
	var row issueCalendarDueCandidate
	for rows.Scan(&row.readyMS, &row.id, &row.op, &row.project, &row.predecessor, &row.staged) {
		page = append(page, row)
	}
	return page, rows.Close()
}

func (r *IssueCalendar) ClaimIssueOccurrence(ctx context.Context) (issuestore.IssueOccurrence, bool, error) {
	var zero issuestore.IssueOccurrence
	ctx, stop := context.WithTimeout(ctx, commandTimeout)
	defer stop()
	r.claimMu.Lock()
	defer r.claimMu.Unlock()
	var cutoff int64
	if err := r.query(ctx, `SELECT toUnixTimestamp(now()) FROM system.local WHERE key='local'`).
		Consistency(gocql.LocalOne).Scan(&cutoff); err != nil || cutoff <= 0 {
		return zero, false, errors.Join(errIssueCalendarRecord, err)
	}
	var scanErr error
	for range issueCalendarPagesPerRun {
		page, err := r.readDuePage(ctx, r.claimCursor)
		if err != nil {
			r.claimCursor.advance()
			return zero, false, errors.Join(scanErr, err)
		}
		for _, candidate := range page {
			r.claimCursor.after = candidate
			if candidate.readyMS <= 0 || !issueCalendarIDPattern.MatchString(candidate.id) || !validProjectID(candidate.project) ||
				candidate.op == (gocql.UUID{}) || candidate.predecessor <= 0 || candidate.staged <= 0 ||
				issueCalendarDueBucket(candidate.id) != r.claimCursor.bucket {
				scanErr = errors.Join(scanErr, errIssueCalendarRecord)
				continue
			}
			head, found, err := r.readHead(ctx, candidate.id)
			switch {
			case err != nil:
				scanErr = errors.Join(scanErr, err)
			case !found:
				// Creation reserves the head before staging a directory row.
				scanErr = errors.Join(scanErr, errIssueCalendarRecord)
			case !candidate.matches(head):
				scanErr = errors.Join(scanErr, r.repairDue(ctx, head, candidate))
			case candidate.readyMS <= cutoff && candidate.readyMS <= head.now.UnixMilli():
				claimed, applied, err := r.claimFromHead(ctx, head)
				if err != nil {
					scanErr = errors.Join(scanErr, err)
				} else if applied {
					return claimed, true, nil
				}
			}
			if candidate.readyMS > cutoff {
				// A sorted page starting in the future contains no more due work.
				break
			}
		}
		if len(page) < issueCalendarDuePage || r.claimCursor.after.readyMS > cutoff {
			r.claimCursor.advance()
		}
	}
	return zero, false, scanErr
}

func (r *IssueCalendar) changeDue(ctx context.Context, head, next issueCalendarHead, occurrence *issueCalendarOccurrence, fence issueCalendarWriteFence) (bool, error) {
	if err := r.stageDue(ctx, head, &next); err != nil {
		return false, err
	}
	applied, err := r.writeCalendar(ctx, head, next, occurrence, fence)
	if applied && head.ReadyOp != (gocql.UUID{}) {
		// A scan can also retire this immutable key if the delete is interrupted.
		_ = r.removeDue(ctx, issueCalendarDueCandidate{id: head.Schedule.ID, readyMS: head.readyMS, op: head.ReadyOp})
	} else if err == nil && !applied && next.ReadyOp != (gocql.UUID{}) {
		candidate := issueCalendarDueCandidate{id: next.Schedule.ID, project: next.Schedule.ProjectID,
			readyMS: next.readyMS, op: next.ReadyOp, predecessor: head.revision}
		if observed, found, readErr := r.readHead(ctx, candidate.id); readErr == nil && found &&
			observed.revision > candidate.predecessor && !candidate.matches(observed) {
			_ = r.removeDue(ctx, candidate)
		}
	}
	return applied, err
}
