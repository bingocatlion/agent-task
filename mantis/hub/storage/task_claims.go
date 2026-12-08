// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

const (
	DefaultTaskLease = 30 * time.Minute
	MaxTaskAttempts  = 5
)

// ProjectKey identifies a project inside its authoritative tenant.
type ProjectKey struct {
	Tenant  string
	Project string
}

// TaskClaimCommand selects a task or the first eligible item in a queue. The
// credential is revalidated by the authority and is excluded from serialization.
type TaskClaimCommand struct {
	ProjectKey
	TaskID            string
	Change            string
	Labels            []string
	RequestID         string
	Credential        string `json:"-"`
	SQLiteInputSHA256 string `json:"-"`
}

// TaskLease is the original lease issued by a successful command.
type TaskLease struct {
	TaskID          string          `json:"task_id"`
	AgentID         string          `json:"agent_id"`
	Token           string          `json:"claim_token"`
	Attempt         int64           `json:"attempt"`
	Version         int64           `json:"version"`
	LeaseGeneration int64           `json:"lease_generation"`
	LeaseUntil      time.Time       `json:"lease_until"`
	Checkpoint      *TaskCheckpoint `json:"checkpoint,omitempty"`
}

// RuntimeClaimTaskReader optionally combines authorization and the task view read after a claim.
type RuntimeClaimTaskReader interface {
	ReadRuntimeClaimTask(context.Context, TaskAccess) (RuntimeTask, error)
}

// TaskClaims is the engine-neutral contract for claims and bounded recovery.
type TaskClaims interface {
	Claim(context.Context, TaskClaimCommand) (*TaskLease, error)
	Reap(context.Context, ProjectKey, int) (int, error)
}

// TaskClaimError carries a domain result while keeping driver errors private.
type TaskClaimError struct {
	Code    string
	Message string
}

func (e *TaskClaimError) Error() string { return e.Code + ": " + e.Message }
