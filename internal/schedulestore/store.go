// SPDX-License-Identifier: GPL-3.0-only

// Package schedulestore defines persistence for project automation schedules.
package schedulestore

import (
	"errors"
	"time"

	"agentflow/internal/domain"
)

var (
	ErrJobChanged            = errors.New("任务已被其他人修改或移动，请刷新后重试")
	ErrTriggerConfigExists   = errors.New("当前项目已有触发配置，请刷新后编辑已有配置")
	ErrAlreadyRunning        = errors.New("该定时任务正在运行")
	ErrNotFound              = errors.New("schedule job not found")
	ErrSharedVersionNotFound = errors.New("共享任务版本不存在")
	ErrSharedVersionConflict = errors.New("共享任务已有新版本，请刷新后再发布")
	ErrSharedReferences      = errors.New("共享任务引用资产不可用")
)

type Reader interface {
	ScheduleJobs() []domain.ScheduleJob
	ScheduleJob(string) (domain.ScheduleJob, bool)
}

type Runtime interface {
	Reader

	// ClaimScheduleJob checks eligibility against the locked current job.
	// A successful claim writes the job and its running execution together.
	ClaimScheduleJob(id, origin string, startedAt time.Time, check func(job domain.ScheduleJob, lastFinishedAt time.Time) error) (domain.ScheduleJob, error)
	RecordScheduleJobSession(job domain.ScheduleJob, executionID, sessionID string) error
	FinishScheduleJob(job domain.ScheduleJob, execution domain.ScheduleJobExecution) error
	RecoverScheduleJobs(cutoff time.Time, reason string) error
}

type SharedVersions interface {
	SharedScheduleVersion(id string, version int) (domain.SharedScheduleVersion, error)
	ValidateSharedScheduleAssets(domain.SharedScheduleVersion) error
}

type Store interface {
	Runtime
	SharedVersions

	// SaveScheduleJobDefinition compares the authorized source job and preserves
	// the current occurrence. A zero previous job means the ID must be unused.
	SaveScheduleJobDefinition(job, previous domain.ScheduleJob) (domain.ScheduleJob, error)
	DisableScheduleJob(id string, check func(domain.ScheduleJob) bool) (domain.ScheduleJob, error)
	SetScheduleJobEnabledFor(previous domain.ScheduleJob, enabled bool) (domain.ScheduleJob, error)
	DeleteScheduleJobFor(previous domain.ScheduleJob) error

	ScheduleJobExecutions(ExecutionQuery) []domain.ScheduleJobExecution
	ScheduleJobExecutionPage(ExecutionPageQuery) ([]domain.ScheduleJobExecution, int)
	ScheduleJobExecutionOverview(jobIDs []string, now time.Time) (current, previous domain.ScheduleExecutionWindow)
	CountScheduleJobExecutions(jobIDs []string) int

	SharedScheduleTasks() ([]domain.SharedScheduleVersion, error)
	SharedScheduleVersions(id string) ([]domain.SharedScheduleVersion, error)
	PublishSharedSchedule(jobID, projectID string, version domain.SharedScheduleVersion, baseVersion int) (domain.SharedScheduleVersion, error)
}

// SameScope fences a write authorized against a previous job snapshot.
func SameScope(previous, current domain.ScheduleJob) bool {
	return previous.ID == current.ID && previous.ProjectID == current.ProjectID && previous.OwnerUserID == current.OwnerUserID
}

// ExecutionQuery filters history. A non-nil empty JobIDs matches no rows.
type ExecutionQuery struct {
	JobIDs    []string
	ProjectID string
	Status    string
	TraceID   string
	Limit     int
}

// ExecutionPageQuery selects a page of the execution dashboard.
type ExecutionPageQuery struct {
	JobIDs []string
	Status string
	Since  time.Time
	Search string
	Offset int
	Limit  int
}
