// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"context"
	"errors"
	"io"
	"time"

	"agentflow/internal/domain"
)

var (
	ErrRunWorkspaceBound          = errors.New("run workspace is already bound to another host path")
	ErrWorkspaceInUse             = errors.New("工作区正在使用或保存，请稍后重试")
	ErrWorkspaceCheckpointBackoff = errors.New("workspace checkpoint save is backing off")
)

const (
	WorkspaceRestoreInterrupted = "工作区恢复已中断，请重新发起重跑"
	WorkspaceFollowUpIdleTTL    = time.Hour
)

// WorkspaceCheckpoint describes a saved workspace and its current lease.
// The archive is read separately. JSON omits storage IDs and lease credentials.
type WorkspaceCheckpoint struct {
	ArchiveID      string     `json:"-"`
	ArchiveBytes   int64      `json:"-"`
	ArchiveChunks  int        `json:"-"`
	SaveFailures   int        `json:"-"`
	SaveRetryAt    *time.Time `json:"nextSaveAttemptAt,omitempty"`
	RunID          string     `json:"-"`
	SHA256         string     `json:"-"`
	LastUsedAt     time.Time  `json:"lastUsedAt"`
	SavedAt        *time.Time `json:"savedAt,omitempty"`
	FollowUp       bool       `json:"followUp"`
	Error          string     `json:"error,omitempty"`
	LeaseHandoffID string     `json:"-"`
	LeaseToken     string     `json:"-"`
	LeaseUntil     *time.Time `json:"-"`
	LeaseRenewedAt *time.Time `json:"-"`
	RestoreStatus  string     `json:"-"`
	RestoreStarted *time.Time `json:"-"`
	RestoreError   string     `json:"-"`
	ReleasedAt     *time.Time `json:"-"`
}

// Released reports whether the workspace was released after its last use.
func (c WorkspaceCheckpoint) Released() bool {
	return c.ReleasedAt != nil && !c.LastUsedAt.After(*c.ReleasedAt)
}

// WorkspaceBinding owns placement and activation under the current run lease.
type WorkspaceBinding interface {
	BindRunWorkspace(runID, instanceID string, generation int, host, root string) (bool, error)
	RebindRunWorkspace(runID, instanceID string, generation int, host, root string) error
	ActivateRunWorkspace(runID, instanceID string, generation int) error
}

// WorkspaceResourceReader returns an authoritative keep-set. A failed read
// must not be interpreted as permission to delete all local resources.
type WorkspaceResourceReader interface {
	LiveWorkspaceResources(context.Context) ([]string, []domain.DockerfileDefinition, error)
	SweepWorkspaceArchives(context.Context) error
}

// WorkspaceCheckpointReader selects only the current manifest and archive.
// It cannot acquire a lease, bind a directory or authorize a Runner transfer.
type WorkspaceCheckpointReader interface {
	WorkspaceCheckpoint(runID string) (WorkspaceCheckpoint, bool)
	OpenWorkspaceCheckpointArchive(runID string) (io.ReadCloser, error)
}

// Workspaces owns workspace leases and publication of verified checkpoints.
// Lease transfers, archive publication and restore completion check the
// current token atomically with each write.
type Workspaces interface {
	WorkspaceCheckpointReader
	WorkspaceBinding
	HasWorkspaceSOPRuns(runID string, statuses ...string) (bool, error)

	AcquireWorkspaceEditor(runID string, userID int64) error
	WithWorkspaceEditor(runID string, userID int64, write func(domain.Run) error) error
	WithMainBotWorkspace(runID string, userID int64, write func(domain.Run) error) error
	ReleaseWorkspaceEditor(runID string, userID int64, beforeRelease ...func(domain.Run) error) error

	TerminalWorkspaceCleanupRuns() []domain.Run
	IdleReclaimableSOPRuns(idleBefore time.Time) []domain.Run
	CleanedSOPRunsHoldingAdmission() []domain.Run
	LiveSandboxRunIDs() []string
	LiveSandboxDockerfiles() []domain.DockerfileDefinition
	IdleSandboxRunIDs(failedBefore, waitingBefore time.Time) []string
	ClaimRunWorkspaceCleanup(runID string, now time.Time) (bool, error)
	ResetRunWorkspaceCleanup(runID string) error
	ResetSettledRunWorkspaceCleanup(runID string, cleanedAt, now time.Time) error

	CheckpointWorkspaceRunIDs() []string
	BeginWorkspaceUsePreemptingSave(runID string, now time.Time) (token, previousSaveToken string, err error)
	BeginSOPWorkspacePreparation(runID string, now time.Time) (token, previousSaveToken string, err error)
	RenewWorkspaceUse(runID, token string, now time.Time) error
	FinishWorkspaceUse(runID, token string, now time.Time, archive []byte, saveError string) error
	ReleaseAbandonedWorkspaceUse(runID, token string, now time.Time) (bool, error)
	ReleaseWorkspace(runID string, now time.Time) error
	TouchWorkspaceUse(runID string, now time.Time) error
	BeginWorkspaceCheckpointSave(runID string, now time.Time) (string, error)
	HandoffWorkspaceUseToSave(runID, token string, now time.Time) (string, error)
	FinishWorkspaceCheckpointSave(runID, token string, idleSince, attemptedAt time.Time, saveError string) error
	SaveWorkspaceCheckpointStream(runID, token string, now time.Time, source io.Reader) error
	MarkWorkspaceFollowUp(runID, token string, now time.Time) error
	ClaimCheckpointWorkspaceCleanup(runID, token string, revision int, now time.Time) (bool, error)
	ClaimWorkspaceDeletion(runID, token string, revision int, now time.Time) error
	BeginWorkspaceRestore(runID string, now time.Time) (string, error)
	RestoreCheckpointWorkspaceBinding(runID, token, host, root string, now time.Time) error
	FinishWorkspaceRestore(runID, token string, now time.Time, restoreError string) error
}
