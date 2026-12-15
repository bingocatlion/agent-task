// SPDX-License-Identifier: GPL-3.0-only
package issuestore

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
)

var (
	ErrCalendarChanged = errors.New("issue schedule version changed")
	ErrCalendarLost    = errors.New("issue schedule occurrence lease is no longer current")
)

type IssueSchedule struct {
	ID         string    `json:"id" bson:"_id"`
	ProjectID  string    `json:"projectId" bson:"project_id"`
	IssueID    string    `json:"issueId" bson:"issue_id"`
	WorkflowID string    `json:"workflowId" bson:"workflow_id"`
	RunnerID   string    `json:"runnerId" bson:"runner_id"`
	ActorID    int64     `json:"actorId" bson:"actor_id"`
	Cron       string    `json:"cron" bson:"cron"`
	Enabled    bool      `json:"enabled" bson:"enabled"`
	Version    int64     `json:"version" bson:"version"`
	NextRunAt  time.Time `json:"nextRunAt,omitzero" bson:"next_run_at"`
}

type OccurrenceID struct {
	ScheduleID string    `json:"scheduleId" bson:"schedule_id"`
	DueAt      time.Time `json:"dueAt" bson:"due_at"`
}

// CalendarLease accompanies the private engine Issue command only.
type CalendarLease struct {
	ID         OccurrenceID
	Generation int64
}

type IssueOccurrence struct {
	ID           OccurrenceID   `json:"id" bson:"_id"`
	ProjectID    string         `json:"projectId" bson:"project_id"`
	WorkflowID   string         `json:"workflowId" bson:"workflow_id"`
	RunnerID     string         `json:"runnerId" bson:"runner_id"`
	Version      int64          `json:"scheduleVersion" bson:"version"`
	Status       string         `json:"status" bson:"status"`
	TaskID       string         `json:"taskId,omitempty" bson:"task_id,omitempty"`
	RunID        string         `json:"runId,omitempty" bson:"run_id,omitempty"`
	Reason       string         `json:"reason,omitempty" bson:"reason,omitempty"`
	FinishedAt   time.Time      `json:"finishedAt,omitzero" bson:"finished_at,omitempty"`
	Generation   int64          `json:"-" bson:"generation"`
	Intent       DispatchIntent `json:"-" bson:"intent"`
	SourceDigest string         `json:"-" bson:"source_digest,omitempty"`
	Principal    int64          `json:"-" bson:"principal,omitempty"`
	FlowVersion  int            `json:"-" bson:"workflow_version,omitempty"`
	FlowRevision int            `json:"-" bson:"workflow_revision,omitempty"`
}

type IssueCalendar interface {
	SaveIssueSchedule(context.Context, IssueSchedule) (IssueSchedule, error)
	ListIssueSchedules(context.Context, string) ([]IssueSchedule, error)
	ListIssueOccurrences(context.Context, string, string) ([]IssueOccurrence, error)
	ClaimIssueOccurrence(context.Context) (IssueOccurrence, bool, error)
	PrepareIssueOccurrence(context.Context, CalendarLease, string, int64, int, int) (IssueOccurrence, error)
	FailIssueOccurrence(context.Context, CalendarLease, string) error
}

// EligibleCalendarIssue is deliberately limited to native, pending Issues.
func EligibleCalendarIssue(issue domain.Issue) bool {
	return (issue.Source == "" || issue.Source == "local") && (issue.Status == "backlog" || issue.Status == "todo") &&
		issue.AutomationState != "ignored" && !issue.WithoutSOP() && issue.ExecutionBlockedReason() == ""
}
