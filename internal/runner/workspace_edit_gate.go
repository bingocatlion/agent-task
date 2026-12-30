package runner

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"strings"

	"agentflow/internal/domain"

	"golang.org/x/sync/semaphore"
)

const workspaceExclusiveWeight = math.MaxInt64

type workspaceGate struct {
	access *semaphore.Weighted
}

func newWorkspaceGate() *workspaceGate {
	return &workspaceGate{access: semaphore.NewWeighted(workspaceExclusiveWeight)}
}

// The semaphore queues writers ahead of later readers. Waiting tasks can
// abandon the queue on lease loss without taking or releasing a holder's lock.
func (g *workspaceGate) acquire(ctx context.Context, exclusive bool) (func(), error) {
	weight := int64(1)
	if exclusive {
		weight = workspaceExclusiveWeight
	}
	if err := g.access.Acquire(ctx, weight); err != nil {
		return nil, err
	}
	return func() { g.access.Release(weight) }, nil
}

func (g *workspaceGate) Lock()          { _ = g.access.Acquire(context.Background(), workspaceExclusiveWeight) }
func (g *workspaceGate) RLock()         { _ = g.access.Acquire(context.Background(), 1) }
func (g *workspaceGate) TryLock() bool  { return g.access.TryAcquire(workspaceExclusiveWeight) }
func (g *workspaceGate) TryRLock() bool { return g.access.TryAcquire(1) }
func (g *workspaceGate) Unlock()        { g.access.Release(workspaceExclusiveWeight) }
func (g *workspaceGate) RUnlock()       { g.access.Release(1) }

// Runner-side fencing remains valid if the API request times out: a task cannot
// start using this run's workspace until the actual file operation has ended.
//
// The key is the run that owns the workspace directory, not the requesting
// run: a child LOOP executes in its parent's checkout, so its tasks must fence
// the parent's preparation, restore and snapshot (and vice versa).
func (d *Daemon) workspaceGate(key string) *workspaceGate {
	if gate, ok := d.workspaceGates.Load(key); ok {
		return gate.(*workspaceGate)
	}
	gate, _ := d.workspaceGates.LoadOrStore(key, newWorkspaceGate())
	return gate.(*workspaceGate)
}

// requestGateKey resolves the same owner runnerWorkspaceRoot resolves.
func requestGateKey(request domain.RunnerWorkspaceRequest) string {
	if request.WorkspaceLayout == domain.RunnerWorkspaceLayoutShared {
		if owner := strings.TrimSpace(request.WorkspaceRunID); owner != "" {
			return owner
		}
	}
	return strings.TrimSpace(request.RunID)
}

func (d *Daemon) requestGate(request domain.RunnerWorkspaceRequest) *workspaceGate {
	return d.workspaceGate(requestGateKey(request))
}

// taskGateKey derives the owner from the directory the task actually runs in:
// runs/<owner>/workspace for the shared layout, runs/<run>/<node> for legacy
// per-node workspaces. Both resolve to the run directory a request fences.
func (d *Daemon) taskGateKey(task domain.RunnerTask) string {
	if root, err := filepath.Abs(d.cfg.DefaultWorkspaceRoot); err == nil {
		if workspace, err := filepath.Abs(d.taskWorkspace(task)); err == nil {
			if rel, err := filepath.Rel(root, workspace); err == nil {
				parts := strings.Split(filepath.ToSlash(rel), "/")
				if len(parts) >= 2 && parts[0] == "runs" && parts[1] != "" && parts[1] != "." && parts[1] != ".." {
					return parts[1]
				}
			}
		}
	}
	return task.RunID
}

// workspaceBusyError marks a transient fence conflict: the caller may retry
// once the current holder (task, preparation, snapshot) releases the gate.
type workspaceBusyError struct{ message string }

func (e *workspaceBusyError) Error() string { return e.message }

func newWorkspaceBusyError(message string) error { return &workspaceBusyError{message: message} }

func isWorkspaceBusyError(err error) bool {
	var busy *workspaceBusyError
	return errors.As(err, &busy)
}

func workspaceBusyResponse(message string) domain.RunnerWorkspaceResponse {
	return domain.RunnerWorkspaceResponse{Status: 409, Code: domain.WorkspaceErrorBusy, Error: message}
}

// workspaceTerminalActiveResponse is not retryable by waiting: a human holds
// the workspace and has to close their terminal first.
func workspaceTerminalActiveResponse(message string) domain.RunnerWorkspaceResponse {
	return domain.RunnerWorkspaceResponse{Status: 409, Code: domain.WorkspaceErrorTerminalActive, Error: message}
}
