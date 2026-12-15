// SPDX-License-Identifier: GPL-3.0-only

package projectstore

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

var (
	ErrProjectArchived        = apperr.New(apperr.Conflict, "项目已归档")
	ErrArchiveWorkUnavailable = errors.New("运行记录无法读取")
)

// ArchiveRequest carries the caller's established platform authority. An
// ordinary project's ownership is checked again in the transaction.
type ArchiveRequest struct {
	ProjectID            string
	ActorID              int64
	MayArchiveAnyProject bool
	At                   time.Time
}

type ArchiveWork struct {
	UnfinishedRuns       int
	IssueReservations    int64
	EnabledScheduleNames []string
	RunningSchedules     int64
}

func (w ArchiveWork) BlocksArchive() bool {
	return w.UnfinishedRuns != 0 || w.IssueReservations != 0 || len(w.EnabledScheduleNames) != 0 || w.RunningSchedules != 0
}

type ArchiveResult struct {
	Project domain.Project
	Work    ArchiveWork
}

// ArchiveCommand checks all blockers and archives in the project's
// authoritative transaction. A result with work leaves the project live.
type ArchiveCommand interface {
	ArchiveProject(context.Context, ArchiveRequest) (ArchiveResult, error)
}
