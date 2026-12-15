// SPDX-License-Identifier: GPL-3.0-only

package schedulestore

import (
	"context"
	"errors"
	"time"
)

var ErrProjectScheduleLeaseLost = errors.New("project schedule occurrence lease is no longer current")

// ProjectSchedule is the native fixed-Runner subset of the ordinary project
// trigger. Each occurrence can start one eligible pending native Issue.
type ProjectSchedule struct {
	ID         string    `bson:"schedule_id" json:"id"`
	ProjectID  string    `bson:"project_id" json:"projectId"`
	Name       string    `bson:"name" json:"name"`
	WorkflowID string    `bson:"workflow_id" json:"workflowId"`
	RunnerID   string    `bson:"runner_id" json:"runnerId"`
	Cron       string    `bson:"cron" json:"cron"`
	Enabled    bool      `bson:"enabled" json:"enabled"`
	Version    int64     `bson:"version" json:"version"`
	ActorID    int64     `bson:"actor_id" json:"-"`
	NextRunAt  time.Time `bson:"next_run_at" json:"nextRunAt,omitzero"`
}

type ProjectScheduleKey struct {
	ProjectID  string `bson:"project_id" json:"projectId"`
	ScheduleID string `bson:"schedule_id" json:"scheduleId"`
}

type ProjectOccurrenceID struct {
	Schedule ProjectScheduleKey `bson:"schedule" json:"schedule"`
	DueAt    time.Time          `bson:"due_at" json:"dueAt"`
}

type ProjectScheduleLease struct {
	ID         ProjectOccurrenceID
	Generation int64
}

type ProjectOccurrence struct {
	ID           ProjectOccurrenceID `bson:"_id" json:"id"`
	Version      int64               `bson:"version" json:"version"`
	Generation   int64               `bson:"generation" json:"-"`
	ActorID      int64               `bson:"actor_id" json:"-"`
	WorkflowID   string              `bson:"workflow_id" json:"workflowId"`
	RunnerID     string              `bson:"runner_id" json:"runnerId"`
	IssueID      string              `bson:"issue_id,omitempty" json:"issueId,omitempty"`
	DispatchKey  string              `bson:"dispatch_key,omitempty" json:"-"`
	Fingerprint  string              `bson:"fingerprint,omitempty" json:"-"`
	SourceDigest string              `bson:"source_digest,omitempty" json:"-"`
	FlowVersion  int                 `bson:"flow_version,omitempty" json:"-"`
	FlowRevision int                 `bson:"flow_revision,omitempty" json:"-"`
	Status       string              `bson:"status" json:"status"`
	Reason       string              `bson:"reason,omitempty" json:"reason,omitempty"`
	TaskID       string              `bson:"task_id,omitempty" json:"taskId,omitempty"`
	RunID        string              `bson:"run_id,omitempty" json:"runId,omitempty"`
	FinishedAt   time.Time           `bson:"finished_at,omitempty" json:"finishedAt,omitzero"`
}

func (v ProjectOccurrence) Lease() ProjectScheduleLease {
	return ProjectScheduleLease{ID: v.ID, Generation: v.Generation}
}

type ProjectSchedules interface {
	SaveProjectSchedule(context.Context, ProjectSchedule) (ProjectSchedule, error)
	ListProjectSchedules(context.Context, string) ([]ProjectSchedule, error)
	ListProjectScheduleOccurrences(context.Context, ProjectScheduleKey) ([]ProjectOccurrence, error)
	ClaimProjectScheduleOccurrence(context.Context) (ProjectOccurrence, bool, error)
	FailProjectScheduleOccurrence(context.Context, ProjectScheduleLease, string) error
}
