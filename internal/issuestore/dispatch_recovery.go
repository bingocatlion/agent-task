// SPDX-License-Identifier: GPL-3.0-only

package issuestore

import (
	"context"
	"time"

	"agentflow/internal/domain"
)

type DispatchReservationRecoveryRequest struct {
	ProjectID            string
	IssueID              string
	TaskID               string
	ActorID              int64
	MayRecoverAnyProject bool
}

// DispatchReservationRecovery links an interrupted reservation to its existing
// Run. Repeating a successful recovery returns the existing link.
type DispatchReservationRecovery interface {
	RecoverIssueDispatchReservation(ctx context.Context, req DispatchReservationRecoveryRequest) (domain.Task, error)
}

// DispatchReservationLinker is the normal dispatch completion path on stores
// that also support recovery. It never replaces an existing link or Task.
type DispatchReservationLinker interface {
	LinkIssueDispatchReservation(ctx context.Context, task domain.Task, projectID string) (domain.Task, error)
}

const TaskStatusDispatchAbandoned = "abandoned"

func IsAbandonedDispatch(task domain.Task) bool {
	return task.Status == TaskStatusDispatchAbandoned && task.RunID == ""
}

type DispatchAttemptReserver interface {
	ReserveIssueDispatchAttempt(ctx context.Context, task domain.Task, projectID string) (domain.Task, bool, error)
}

type DispatchAttemptFailureRecorder interface {
	RecordIssueDispatchFailure(ctx context.Context, task domain.Task, projectID string, release bool) error
}

type DispatchReservationAbandonRequest struct {
	DispatchReservationRecoveryRequest
	ExpectedGeneration   int64
	Reason               string
	LegacyWritersDrained bool
}

type DispatchReservationAbandonReceipt struct {
	ProjectID   string    `json:"projectId"`
	IssueID     string    `json:"issueId"`
	TaskID      string    `json:"taskId"`
	WorkflowID  string    `json:"workflowId"`
	Generation  int64     `json:"generation"`
	ActorID     int64     `json:"actorId"`
	Reason      string    `json:"reason"`
	AbandonedAt time.Time `json:"abandonedAt"`
}

type DispatchReservationAbandoner interface {
	AbandonIssueDispatchReservation(ctx context.Context, req DispatchReservationAbandonRequest) (DispatchReservationAbandonReceipt, error)
}
