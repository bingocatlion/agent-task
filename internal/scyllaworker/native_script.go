// SPDX-License-Identifier: GPL-3.0-only

package scyllaworker

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

// NativeScript reconciles a fixed ScyllaDB run with its current durable Runner task.
type NativeScript struct {
	Runs      *scylladb.RunsRepo
	Tasks     *scylladb.RunnerTasksRepo
	Artifacts *scylladb.ArtifactsRepo
}

// Dispatch recovers or publishes the same Runner task for every Worker generation.
func (w NativeScript) Dispatch(ctx context.Context, fence scylladb.FixedWorkerLeaseFence) (scylladb.FixedNativeScript, error) {
	if w.Runs == nil || w.Tasks == nil || w.Artifacts == nil {
		return scylladb.FixedNativeScript{}, errors.New("native ScyllaDB Worker repositories are required")
	}
	if _, err := w.Runs.ValidateCurrentFixedWorkerLease(ctx, fence); err != nil {
		return scylladb.FixedNativeScript{}, err
	}
	intent, found, err := w.Runs.ReadFixedNativeScript(ctx, fence.FirstClaim.RunID)
	if err != nil {
		return scylladb.FixedNativeScript{}, err
	}
	if !found {
		admission, found, err := w.Runs.ReadFixedRunAdmission(ctx, fence.FirstClaim.RunID)
		if err != nil {
			return scylladb.FixedNativeScript{}, err
		}
		if !found {
			return scylladb.FixedNativeScript{}, runstore.ErrRunLeaseLost
		}
		task, err := scylladb.BuildFixedNativeScriptTask(admission.Run)
		if err != nil {
			return scylladb.FixedNativeScript{}, err
		}
		intent, err = w.Runs.PrepareFixedNativeScript(ctx, fence, task)
		if err != nil {
			return scylladb.FixedNativeScript{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return scylladb.FixedNativeScript{}, err
	}
	if intent.CancelRequested {
		return intent, nil
	}
	if err := w.Tasks.PutRunnerTask(intent.Task); err != nil {
		return scylladb.FixedNativeScript{}, err
	}
	return intent, nil
}

// Execute keeps the Worker lease live while gathering the original Runner receipt.
// Context cancellation stops reconciliation and leaves the Runner task available to its successor.
func (w NativeScript) Execute(ctx context.Context, lease scylladb.FixedWorkerLease, ttl time.Duration) (domain.Run, error) {
	if ttl < 3*time.Millisecond {
		return domain.Run{}, errors.New("native ScyllaDB Worker lease TTL is too short")
	}
	if _, err := w.Dispatch(ctx, lease.Fence); err != nil {
		if errors.Is(err, runstore.ErrRunLeaseLost) {
			return w.Runs.CompleteFixedNativeScript(ctx, lease.Fence, w.Tasks, w.Artifacts)
		}
		return domain.Run{}, err
	}
	current, err := w.Runs.ValidateCurrentFixedWorkerLease(ctx, lease.Fence)
	if errors.Is(err, runstore.ErrRunLeaseLost) {
		return w.Runs.CompleteFixedNativeScript(ctx, lease.Fence, w.Tasks, w.Artifacts)
	}
	if err != nil {
		return domain.Run{}, err
	}
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	renew := time.NewTicker(ttl / 3)
	defer renew.Stop()
	for {
		run, err := w.Runs.CompleteFixedNativeScript(ctx, current.Fence, w.Tasks, w.Artifacts)
		if err == nil && run.Status == "running" {
			if _, err = w.Dispatch(ctx, current.Fence); err != nil {
				return domain.Run{}, err
			}
		} else if !errors.Is(err, scylladb.ErrFixedNativeScriptPending) {
			return run, err
		}
		select {
		case <-ctx.Done():
			return domain.Run{}, ctx.Err()
		case <-renew.C:
			op, err := gocql.RandomUUID()
			if err != nil {
				return domain.Run{}, err
			}
			current, err = w.Runs.RenewFixedWorkerLease(ctx, current.Fence, current.Until, ttl, op)
			if err != nil {
				return domain.Run{}, err
			}
		case <-poll.C:
		}
	}
}
