// SPDX-License-Identifier: GPL-3.0-only

// Package runnertaskstore defines durable task operations shared by the
// execution engine and the runner API.
package runnertaskstore

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
)

var (
	ErrLeaseLost    = errors.New("runner task lease ownership changed")
	ErrTaskConflict = errors.New("runner task ID is already assigned")
	// A Runner can retry this completion with just the declared artifacts and workspace proof.
	ErrCompletionPatchesUnsupported = errors.New("runner task completion does not support repository patch inventories")
)

// RunQueue is the queue and event cursor used by workflow execution.
type RunQueue interface {
	PutRunnerTask(task domain.RunnerTask) error
	RunnerTask(id string) (domain.RunnerTask, bool)
	RunnerTaskControl(id string) (domain.RunnerTask, bool)
	RunnerTaskEventsAfter(taskID string, after int64) []domain.RunnerTaskEvent
	// ActiveRunnerTasksForRun may omit task payloads. It returns task identity,
	// routing, action and lease state for cancellation and run control.
	ActiveRunnerTasksForRun(runID string) ([]domain.RunnerTask, error)
	OutstandingDispatchRunnerWork(runID string) (bool, error)
	CancelRunnerTask(id string, now time.Time) error
	CancelRunnerTasksForRun(runID string, now time.Time) ([]string, error)
}

// UnissuedClaimReleaser restores a claim whose response was never sent.
// Stores use the internal claim operation and refuse anything updated since claim.
type UnissuedClaimReleaser interface {
	ReleaseUnissuedClaim(context.Context, domain.RunnerTask) error
}

// Store adds the operations that service authenticated runners. A backend
// checks the current owner, positive attempt, status and deadline atomically
// with each leased write. Enqueueing and administrative recovery use the
// independent methods above and below.
type Store interface {
	RunQueue

	RunnerTasks() []domain.RunnerTask
	RunnerTaskEvents(taskID string) []domain.RunnerTaskEvent
	RunnerTaskAvailable(runnerID string, providers []string, allowReclaimed bool) (bool, error)
	// ClaimRunnerTask assigns one oldest eligible task and advances its attempt.
	ClaimRunnerTask(runnerID string, providers []string, now time.Time, ttl time.Duration, allowReclaimed bool) (domain.RunnerTask, bool, error)
	StartRunnerTask(id, runnerID string, attempt int, now time.Time) error
	RenewRunnerTaskLease(id, runnerID string, attempt int, ttl time.Duration, now time.Time) (desiredState string, err error)
	// AppendLeasedRunnerTaskEvents deduplicates each sequence within an attempt.
	AppendLeasedRunnerTaskEvents(id, runnerID string, attempt int, now time.Time, events []domain.RunnerTaskEvent) (accepted int, err error)
	CompleteRunnerTask(id, runnerID string, attempt int, status string, exitCode *int, result, errMsg string, artifacts map[string]string, outputs *domain.RunnerTaskOutputs, now time.Time) error
	ExpireRunnerTasks(now time.Time) ([]domain.RunnerTask, error)
}
