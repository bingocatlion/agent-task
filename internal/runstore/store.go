// SPDX-License-Identifier: GPL-3.0-only

// Package runstore defines the persistence contracts for dispatch and run
// transitions. Each backend owns the implementation of atomic writes.
package runstore

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
)

var (
	ErrRunIDAlreadyDispatched = errors.New("run ID is already reserved by another dispatch")
	ErrRunDispatchNotFound    = errors.New("dispatch key not found")
	ErrRunDispatchConflict    = errors.New("dispatch key already exists with different input")
	ErrRunDispatchDeleted     = errors.New("the run for this dispatch key was deleted")
	ErrRunDispatchSealed      = errors.New("dispatch key was closed before a run was created")
	ErrRunDispatchClosed      = errors.New("terminal dispatch cannot be restarted in place; retry the task in Mantis Hub")
	ErrRunDispatchForbidden   = errors.New("project dispatch permission was revoked")
	ErrRunTargetDenied        = errors.New("runner is no longer authorized for the project dispatch")
	ErrRunTargetUnavailable   = errors.New("runner is temporarily unavailable for project dispatch")
	ErrRunCancelPending       = errors.New("run cancellation is already pending")
	ErrRunChildConflict       = errors.New("the child run no longer matches the active parent node attempt")
	ErrRunDecisionStale       = errors.New("run changed before the decision was committed")
	ErrRunLeaseHeld           = errors.New("run lease is held by another instance")
	ErrRunLeaseLost           = errors.New("run lease ownership or generation changed")
	ErrRunDispatchRequired    = errors.New("the selected execution backend requires a keyed fixed-target dispatch")
)

// Dispatch identifies a request in a project and fixes its original input.
type Dispatch struct {
	ProjectID   string
	DispatchKey string
	Fingerprint string
}

// Access is the data needed to authorize access to a run. A personal
// workspace remains limited to its responsible user, including for admins.
type Access struct {
	ID                string
	ProjectID         string
	ResponsibleUserID int64
	PersonalWorkspace bool
}

type AccessReader interface {
	RunAccess(id string) (Access, bool, error)
	RunAccesses(ids []string) (map[string]Access, error)
	// RunProjectIDs returns project scope for existing runs. Personal
	// workspaces and unbound runs have an empty project scope.
	RunProjectIDs(ids []string) (map[string]string, error)
}

// DispatchRegistry is the persisted reconciliation surface used by the API.
type DispatchRegistry interface {
	// RunForDispatch resolves the original run. An empty fingerprint permits a
	// reconciliation read after the caller independently authorizes the project.
	RunForDispatch(projectID, key, fingerprint string) (domain.Run, error)
	// SealRunDispatch competes with creation for the same project key. If
	// creation has committed, sealing returns the existing run instead.
	SealRunDispatch(projectID, key string) (domain.Run, error)
}

// Lifecycle stores snapshots together with the admission, lease and revision
// checks necessary to write them. The engine publishes changes after commit.
type Lifecycle interface {
	// CreateDispatchedRun commits the association and run together. A replay
	// returns the original run with created=false.
	CreateDispatchedRun(run domain.Run, dispatch Dispatch) (stored domain.Run, created bool, err error)
	RequireRunRestartable(runID string) error
	DispatchChildRunIDs(runID string) ([]string, error)

	RunState(runID string) (domain.Run, bool)
	RunProgress(runID string) (domain.Run, bool)
	RunWithNodes(runID string) (domain.Run, error)
	ReadRunStatus(ctx context.Context, runID string) (status string, found bool, err error)
	RunsForRecovery() ([]domain.Run, error)
	DeleteRun(runID string) error
	PutRun(run domain.Run) error
	Decisions
	Leases
}

// KeyedDispatchLifecycle identifies a lifecycle that requires an explicitly
// pinned Runner and does not create local, flexible or unkeyed runs.
type KeyedDispatchLifecycle interface {
	RequiresDispatchKey() bool
	CreateDispatchedRunContext(context.Context, domain.Run, Dispatch) (domain.Run, bool, error)
}

// CommittedDispatchStateReader refreshes the complete state of a newly created
// dispatch at or after its acknowledged revision, before the engine publishes it.
type CommittedDispatchStateReader interface {
	RunStateAfterDispatch(runID string, committedRevision int) (domain.Run, bool)
}

// KeyedDispatchIDAllocator determines the durable run ID before the engine
// encodes any run-scoped graph, event or workspace references.
type KeyedDispatchIDAllocator interface {
	AllocateDispatchRunID(Dispatch) (string, error)
}

// ChildLifecycle starts an SOP node's workflow under its parent's live lease.
// A successful call publishes the child and the canonical parent link together.
// Worker reattachment independently checks the same published child receipt.
type ChildLifecycle interface {
	CreateOrAttachChildRun(ctx context.Context, run domain.Run, parentOwner string, parentGeneration, parentAttempt int) (stored domain.Run, created bool, err error)
	ReadAttachedChildRun(ctx context.Context, parentID, nodeID, childID, parentOwner string, parentGeneration, parentAttempt int) (domain.Run, error)
}

// Decisions commits a run decision and its control flag changes only if
// the persisted run still has the revision used to make the decision.
type Decisions interface {
	PutRunAtRevision(run domain.Run, revision int) error
	RequestRunCancel(runID string) (domain.Run, error)
	RequestRunPause(runID string) (domain.Run, error)
	RunControlRequested(runID string) bool
	CancelQueuedRun(runID string) (bool, error)
}

// Leases owns the generation that fences writes by an execution instance.
type Leases interface {
	TryAcquireRunLease(runID, instanceID string, generation int, ttl time.Duration) error
	RenewRunLease(runID, instanceID string, generation int, ttl time.Duration) error
	ReleaseRunLease(runID, instanceID string, generation int) error
}
