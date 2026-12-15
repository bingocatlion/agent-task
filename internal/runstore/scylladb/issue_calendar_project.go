// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

type issueCalendarProjectHint struct {
	id                  string
	predecessor, staged int64
	op                  gocql.UUID
}

func (hint issueCalendarProjectHint) valid() bool {
	return issueCalendarIDPattern.MatchString(hint.id) && hint.predecessor > 0 && hint.staged > 0 && hint.op != (gocql.UUID{})
}

func (r *IssueCalendar) readCalendarProjectHint(ctx context.Context, project, id string) (issueCalendarProjectHint, bool, error) {
	hint := issueCalendarProjectHint{id: id}
	statement := `SELECT predecessor_revision,operation_id,staged_ms FROM ` + r.projects + ` WHERE project_id=? AND schedule_id=?`
	err := r.query(ctx, statement, project, id).Consistency(gocql.LocalSerial).Scan(&hint.predecessor, &hint.op, &hint.staged)
	if errors.Is(err, gocql.ErrNotFound) {
		return hint, false, nil
	}
	if err == nil && !hint.valid() {
		err = errIssueCalendarRecord
	}
	return hint, err == nil, err
}

func (r *IssueCalendar) stageCalendarProject(ctx context.Context, head issueCalendarHead) (gocql.UUID, error) {
	var zero gocql.UUID
	id, project := head.Schedule.ID, head.Schedule.ProjectID
	hint, found, err := r.readCalendarProjectHint(ctx, project, id)
	if err != nil {
		return zero, err
	}
	if found {
		switch {
		case hint.predecessor == head.revision:
			return hint.op, nil
		case hint.predecessor < head.revision:
			if err := r.removeCalendarProjectHint(ctx, project, hint); err != nil {
				return zero, err
			}
		default:
			return zero, issuestore.ErrCalendarChanged
		}
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return zero, err
	}
	// Write a repair candidate before staging the project entry. If a creator
	// stops here, the Worker can eventually fence the hidden bootstrap head.
	repair := issueCalendarDueCandidate{id: id, project: project, predecessor: head.revision, op: op,
		readyMS: head.now.Add(issueCalendarStageWait).UnixMilli()}
	if err := r.insertDue(ctx, repair); err != nil {
		return zero, err
	}
	statement := `INSERT INTO ` + r.projects + ` (project_id,schedule_id,predecessor_revision,operation_id,staged_ms)` +
		` VALUES (?,?,?,?,toUnixTimestamp(now())) IF NOT EXISTS`
	applied, err := r.query(ctx, statement, project, id, head.revision, op).Consistency(gocql.LocalQuorum).
		SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(map[string]any{})
	if err == nil && applied {
		return op, nil
	}
	lookup, found, readErr := r.readCalendarProjectHint(ctx, project, id)
	if readErr == nil && found && lookup.predecessor == head.revision {
		return lookup.op, nil
	}
	if err != nil || readErr != nil {
		return zero, errors.Join(ErrIssueCalendarCommitUnknown, err, readErr)
	}
	return zero, issuestore.ErrCalendarChanged
}

func (r *IssueCalendar) removeCalendarProjectHint(ctx context.Context, project string, hint issueCalendarProjectHint) error {
	statement := `DELETE FROM ` + r.projects + ` WHERE project_id=? AND schedule_id=? IF operation_id=?`
	_, err := r.query(ctx, statement, project, hint.id, hint.op).Consistency(gocql.LocalQuorum).
		SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(map[string]any{})
	return err
}

func (r *IssueCalendar) removeAbandonedCalendarProject(ctx context.Context, head issueCalendarHead) error {
	hint, found, err := r.readCalendarProjectHint(ctx, head.Schedule.ProjectID, head.Schedule.ID)
	if err != nil || !found || hint.predecessor >= head.revision {
		return err
	}
	return r.removeCalendarProjectHint(ctx, head.Schedule.ProjectID, hint)
}
