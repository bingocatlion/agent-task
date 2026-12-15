// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"sync"
	"time"

	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

const (
	issueCalendarAuthorityTable = "mantis_execution_issue_calendar"
	issueCalendarProjectTable   = "mantis_execution_issue_calendar_project"
	issueCalendarDueTable       = "mantis_execution_issue_calendar_due"
	issueCalendarHeadKind       = 0
	issueCalendarOccurrenceKind = 1
	issueCalendarLease          = 45 * time.Second
	issueCalendarListLimit      = 100
	issueCalendarRecordLimit    = 8 << 10
)

var ErrIssueCalendarPublicationPending = errors.New("ScyllaDB Issue calendar publication is still being reconciled")

var (
	issueCalendarIDPattern                                 = regexp.MustCompile(`^[a-z0-9_-]{1,80}$`)
	errIssueCalendarRecord                                 = errors.New("invalid ScyllaDB Issue calendar record")
	ErrIssueCalendarCommitUnknown                          = errors.New("ScyllaDB Issue calendar command commit is unknown")
	_                             issuestore.IssueCalendar = (*IssueCalendar)(nil)
)

type IssueCalendar struct {
	session                  *gocql.Session
	authority, projects, due string
	issues                   *IssuesRepo
	runners                  *RunnersRepo
	workflows                *WorkflowsRepo
	allowlisted              func(string) bool
	claimMu                  sync.Mutex
	claimCursor              issueCalendarDueCursor
}

func OpenIssueCalendar(ctx context.Context, session *gocql.Session, keyspace string, dispatch *IssueDispatches, workflows *WorkflowsRepo) (*IssueCalendar, error) {
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < catalogIssueCalendarVersion || audit.Version != audit.TargetVersion || len(audit.Pending) != 0 ||
		dispatch == nil || dispatch.calendar != nil || dispatch.issues == nil || dispatch.issues.session != session ||
		dispatch.issues.authority != qualifiedTable(keyspace, issueContentTable) ||
		workflows == nil || workflows.session != session || workflows.authority != qualifiedTable(keyspace, workflowTable) {
		return nil, errors.New("ScyllaDB Issue calendar requires the current catalog and scoped Issue dispatch and workflow authority")
	}
	calendar := &IssueCalendar{session: session, authority: qualifiedTable(keyspace, issueCalendarAuthorityTable),
		projects: qualifiedTable(keyspace, issueCalendarProjectTable), due: qualifiedTable(keyspace, issueCalendarDueTable),
		issues: dispatch.issues, runners: dispatch.admission.runners, workflows: workflows, allowlisted: dispatch.allowlisted}
	dispatch.calendar = calendar
	return calendar, nil
}

type issueCalendarHead struct {
	Schedule     issuestore.IssueSchedule `json:"schedule"`
	Generation   int64                    `json:"generation"`
	LeaseUntilMS int64                    `json:"leaseUntilMs,omitempty"`
	LastDueMS    int64                    `json:"lastDueMs,omitempty"`
	ReadyOp      gocql.UUID               `json:"readyOperation,omitempty"`
	ProjectOp    gocql.UUID               `json:"projectOperation,omitempty"`
	readyMS      int64
	revision     int64
	operation    gocql.UUID
	now          time.Time
}

func validIssueCalendarSchedule(scope issuestore.IssueSchedule) bool {
	return issueCalendarIDPattern.MatchString(scope.ID) && validProjectID(scope.ProjectID) && validProjectID(scope.IssueID) &&
		validProjectID(scope.WorkflowID) && validRunnerID(scope.RunnerID) && scope.ActorID > 0 && scope.ActorID <= maxAccountID &&
		scope.Version >= 0 && len(scope.Cron) > 0 && len(scope.Cron) <= 256
}

func issueCalendarDueTime(at time.Time) bool {
	return at.UnixMilli() > 0 && at.Equal(at.Truncate(time.Minute))
}

func (head *issueCalendarHead) validate(id, project string) bool {
	job := head.Schedule
	head.readyMS = 0
	if job.ID != id || job.ProjectID != project || !issueCalendarIDPattern.MatchString(id) || !validProjectID(project) ||
		head.Generation < 0 || head.LeaseUntilMS < 0 || head.LastDueMS < 0 || head.LastDueMS%time.Minute.Milliseconds() != 0 ||
		(head.Generation == 0) != (head.LastDueMS == 0) {
		return false
	}
	if job.Version == 0 {
		return job == (issuestore.IssueSchedule{ID: id, ProjectID: project}) && head.Generation == 0 &&
			head.LeaseUntilMS == 0 && head.ReadyOp == (gocql.UUID{}) && head.ProjectOp == (gocql.UUID{})
	}
	if !validIssueCalendarSchedule(job) || head.ProjectOp == (gocql.UUID{}) || job.Enabled != (head.ReadyOp != (gocql.UUID{})) {
		return false
	}
	if !job.Enabled {
		return job.NextRunAt.IsZero() && head.LeaseUntilMS == 0
	}
	if !issueCalendarDueTime(job.NextRunAt) || job.NextRunAt.UnixMilli() < head.LastDueMS {
		return false
	}
	head.readyMS = job.NextRunAt.UnixMilli()
	if head.LeaseUntilMS != 0 {
		if head.LastDueMS != head.readyMS || head.LeaseUntilMS <= head.readyMS {
			return false
		}
		head.readyMS = head.LeaseUntilMS
	}
	return true
}

type issueCalendarOccurrence struct {
	Value              issuestore.IssueOccurrence `json:"value"`
	Generation         int64                      `json:"generation"`
	Intent             issuestore.DispatchIntent  `json:"intent"`
	SourceDigest       string                     `json:"sourceDigest,omitempty"`
	Principal          int64                      `json:"principal,omitempty"`
	FlowVersion        int                        `json:"workflowVersion,omitempty"`
	FlowRevision       int                        `json:"workflowRevision,omitempty"`
	AuthorizedRevision int64                      `json:"authorizedIssueRevision,omitempty"`
	revision           int64
	operation          gocql.UUID
}

func (record issueCalendarOccurrence) occurrence() issuestore.IssueOccurrence {
	value := record.Value
	value.Generation, value.Intent = record.Generation, record.Intent
	value.SourceDigest, value.Principal = record.SourceDigest, record.Principal
	value.FlowVersion, value.FlowRevision = record.FlowVersion, record.FlowRevision
	return value
}

func (record issueCalendarOccurrence) valid(id string, due int64, project string) bool {
	value, intent := record.Value, record.Intent
	if value.ID.ScheduleID != id || value.ID.DueAt.UnixMilli() != due || !issueCalendarDueTime(value.ID.DueAt) ||
		value.ProjectID != project || !validProjectID(project) || !validProjectID(value.WorkflowID) || !validRunnerID(value.RunnerID) ||
		value.Version < 1 || record.Generation < 1 || intent.ProjectID != project || !validProjectID(intent.IssueID) ||
		intent.ActorID <= 0 || intent.ActorID > maxAccountID || intent != issueCalendarIntent(issuestore.IssueSchedule{
		ID: id, ProjectID: project, IssueID: intent.IssueID, WorkflowID: value.WorkflowID, RunnerID: value.RunnerID,
		ActorID: intent.ActorID, Version: value.Version, NextRunAt: value.ID.DueAt,
	}) {
		return false
	}
	if record.AuthorizedRevision < 0 {
		return false
	}
	if record.SourceDigest == "" {
		if record.Principal != 0 || record.FlowVersion != 0 || record.FlowRevision != 0 || record.AuthorizedRevision != 0 {
			return false
		}
	} else if !validIssueDispatchDigest(record.SourceDigest) || record.Principal <= 0 || record.Principal > maxAccountID ||
		record.FlowVersion <= 0 || record.FlowRevision <= 0 {
		return false
	}
	switch value.Status {
	case "claimed":
		return value.TaskID == "" && value.RunID == "" && value.Reason == "" && value.FinishedAt.IsZero()
	case "succeeded":
		runID, err := runIDForCommand(project, intent.RunDispatchKey())
		return err == nil && value.RunID == runID && value.TaskID == intent.TaskID(value.WorkflowID) &&
			value.Reason == "" && value.FinishedAt.UnixMilli() >= due && record.SourceDigest != "" && record.AuthorizedRevision > 0
	}
	return value.TaskID == "" && value.RunID == "" && value.FinishedAt.UnixMilli() >= due &&
		((value.Status == "skipped" && (value.Reason == "already_started" || value.Reason == "issue_ineligible")) ||
			(value.Status == "failed" && (value.Reason == "authority_revoked" || value.Reason == "intent_changed" || value.Reason == "unsupported_execution")) ||
			(value.Status == "canceled" && value.Reason == "schedule_changed" && record.AuthorizedRevision == 0))
}

func (r *IssueCalendar) query(ctx context.Context, query string, args ...any) *gocql.Query {
	return r.session.QueryWithContext(ctx, query, args...).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
}

func (r *IssueCalendar) readHead(ctx context.Context, id string) (issueCalendarHead, bool, error) {
	var head issueCalendarHead
	var project string
	var raw []byte
	var now, readyMS, leaseUntilMS int64
	statement := `SELECT project_id,revision,operation_id,payload,ready_ms,lease_until_ms,toUnixTimestamp(now()) FROM ` + r.authority +
		` WHERE schedule_id=? AND kind=0 AND due_ms=0`
	err := r.query(ctx, statement, id).Consistency(gocql.LocalSerial).Scan(&project, &head.revision, &head.operation, &raw, &readyMS, &leaseUntilMS, &now)
	if errors.Is(err, gocql.ErrNotFound) {
		return head, false, nil
	}
	if err != nil {
		return head, false, err
	}
	if head.revision <= 0 || head.operation == (gocql.UUID{}) || now <= 0 || len(raw) > issueCalendarRecordLimit ||
		json.Unmarshal(raw, &head) != nil || !head.validate(id, project) || head.readyMS != readyMS || head.LeaseUntilMS != leaseUntilMS {
		return issueCalendarHead{}, false, errIssueCalendarRecord
	}
	head.now = time.UnixMilli(now).UTC()
	return head, true, nil
}

func (r *IssueCalendar) reserveScheduleID(ctx context.Context, id, project string) error {
	head := issueCalendarHead{Schedule: issuestore.IssueSchedule{ID: id, ProjectID: project}}
	op, err := gocql.RandomUUID()
	if err != nil {
		return err
	}
	payload, err := json.Marshal(head)
	if err != nil {
		return err
	}
	statement := `INSERT INTO ` + r.authority +
		` (schedule_id,kind,due_ms,project_id,revision,operation_id,payload,ready_ms,lease_until_ms) VALUES (?,0,0,?,1,?,?,0,0) IF NOT EXISTS`
	_, err = r.query(ctx, statement, id, project, op, payload).Consistency(gocql.LocalQuorum).
		SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(map[string]any{})
	if err == nil {
		return nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	if observed, found, proofErr := r.readHead(proof, id); proofErr == nil && found && observed.Schedule.ProjectID == project {
		return nil
	}
	return errors.Join(ErrIssueCalendarCommitUnknown, err)
}

func (r *IssueCalendar) readOccurrence(ctx context.Context, id issuestore.OccurrenceID, project string) (issueCalendarOccurrence, bool, error) {
	var record issueCalendarOccurrence
	var scope string
	var raw []byte
	statement := `SELECT project_id,revision,operation_id,payload FROM ` + r.authority +
		` WHERE schedule_id=? AND kind=1 AND due_ms=?`
	err := r.query(ctx, statement, id.ScheduleID, id.DueAt.UnixMilli()).Consistency(gocql.LocalSerial).
		Scan(&scope, &record.revision, &record.operation, &raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return record, false, nil
	}
	if err != nil {
		return record, false, err
	}
	if scope != project || record.revision <= 0 || record.operation == (gocql.UUID{}) || len(raw) > issueCalendarRecordLimit ||
		json.Unmarshal(raw, &record) != nil || !record.valid(id.ScheduleID, id.DueAt.UnixMilli(), project) {
		return issueCalendarOccurrence{}, false, errIssueCalendarRecord
	}
	return record, true, nil
}

type issueCalendarWriteFence uint8

const (
	calendarHeadCurrent issueCalendarWriteFence = iota
	calendarHeadDue
	calendarLeaseLive
)

// writeCalendar records changes to a cursor and its occurrence in a single
// schedule partition. The current due index row is already durable when the
// head begins to reference it.
func (r *IssueCalendar) writeCalendar(ctx context.Context, head, next issueCalendarHead, occurrence *issueCalendarOccurrence, fence issueCalendarWriteFence) (bool, error) {
	id, project := head.Schedule.ID, head.Schedule.ProjectID
	if head.revision == math.MaxInt64 || !next.validate(id, project) {
		return false, errIssueCalendarRecord
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	payload, err := json.Marshal(next)
	if err != nil || len(payload) > issueCalendarRecordLimit {
		return false, errors.Join(errIssueCalendarRecord, err)
	}
	batch := r.session.BatchWithContext(ctx, gocql.LoggedBatch).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	batch.SetConsistency(gocql.LocalQuorum)
	statement := `UPDATE ` + r.authority + ` SET revision=?,operation_id=?,payload=?,ready_ms=?,lease_until_ms=?` +
		` WHERE schedule_id=? AND kind=0 AND due_ms=0 IF revision=? AND operation_id=?`
	switch fence {
	case calendarHeadDue:
		statement += ` AND ready_ms <= toUnixTimestamp(now())`
	case calendarLeaseLive:
		statement += ` AND lease_until_ms > toUnixTimestamp(now())`
	}
	batch.Query(statement, head.revision+1, op, payload, next.readyMS, next.LeaseUntilMS, id, head.revision, head.operation)
	if occurrence != nil {
		due := occurrence.Value.ID.DueAt.UnixMilli()
		if occurrence.revision == math.MaxInt64 || !occurrence.valid(id, due, project) {
			return false, errIssueCalendarRecord
		}
		payload, err := json.Marshal(occurrence)
		if err != nil || len(payload) > issueCalendarRecordLimit {
			return false, errors.Join(errIssueCalendarRecord, err)
		}
		if occurrence.revision == 0 {
			batch.Query(`INSERT INTO `+r.authority+` (schedule_id,kind,due_ms,project_id,revision,operation_id,payload) VALUES (?,1,?,?,1,?,?) IF NOT EXISTS`,
				id, due, project, op, payload)
		} else {
			batch.Query(`UPDATE `+r.authority+` SET revision=?,operation_id=?,payload=? WHERE schedule_id=? AND kind=1 AND due_ms=? IF revision=? AND operation_id=?`,
				occurrence.revision+1, op, payload, id, due, occurrence.revision, occurrence.operation)
		}
	}
	applied, iter, err := r.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if iter != nil {
		err = errors.Join(err, iter.Close())
	}
	if err == nil {
		return applied, nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	stored, found, proofErr := r.readHead(proof, id)
	if proofErr == nil && found && stored.operation == op && stored.revision == head.revision+1 {
		return true, nil
	}
	return false, errors.Join(ErrIssueCalendarCommitUnknown, err, proofErr)
}
