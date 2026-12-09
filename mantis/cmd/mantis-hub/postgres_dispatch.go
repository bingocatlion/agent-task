// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
)

func managedRunnerRuntime(backend storage.RunnerExecutions, tenant string, platform apiClient, interval time.Duration) (hub.RunnerDispatchProcessor, hub.RunnerDispatchVerifier, func(context.Context)) {
	if platform.base == "" {
		return nil, nil, nil
	}
	process := func(ctx context.Context, ref storage.RunnerDispatchRef, allowStart bool) (hub.Dispatch, error) {
		return processManagedRunnerDispatch(ctx, backend, platform, ref, allowStart)
	}
	verify := func(ctx context.Context, current hub.Dispatch) error {
		ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		return verifySettledDispatch(ctx, platform, current)
	}
	schedule := func(ctx context.Context) { runManagedRunnerOutbox(ctx, backend, tenant, platform, process, interval) }
	return process, verify, schedule
}

func processManagedRunnerDispatch(ctx context.Context, backend storage.RunnerExecutions, platform apiClient, ref storage.RunnerDispatchRef, allowStart bool) (hub.Dispatch, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	work, err := backend.ClaimRunnerDispatch(ctx, platform.base, ref)
	if err != nil || work.ClaimID == "" {
		return work.Dispatch, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := backend.ReleaseRunnerDispatch(cleanup, ref, work.ClaimID); err != nil {
			slog.Warn("Hub could not release Runner outbox claim", "project", ref.Project, "request", ref.RequestID, "code", hub.PublicFault(err).Code)
		}
	}()
	current := work.Dispatch
	if current.CancelRequested {
		return reconcileRunnerDispatch(ctx, platform, current, func(observed hub.DispatchUpdate) (hub.Dispatch, error) {
			return backend.ObserveRunnerDispatch(ctx, ref, work.ClaimID, hub.VerifiedRunnerObservation(observed))
		})
	}
	run, err := getLoopForgeRunByDispatch(ctx, platform, current)
	fromLookup := err == nil
	if errors.Is(err, errLoopForgeDispatchMissing) && current.RunID == "" {
		if !allowStart || !work.CanAdvance {
			return current, nil
		}
		if current.Automatic {
			ready, checkErr := loopForgeRunnerReady(ctx, platform, *current.Target)
			if checkErr != nil || !ready {
				return current, checkErr
			}
		}
		allowed, checkErr := backend.MayStartRunnerDispatch(ctx, platform.base, ref, work.ClaimID)
		if checkErr != nil || !allowed {
			return current, checkErr
		}
		in := hub.DispatchInput{BaseURL: platform.base, WorkflowID: current.Target.WorkflowID, PlatformProject: current.Target.PlatformProject}
		run, fromLookup, err = startLoopForgeRun(ctx, platform, in, current)
	}
	if err != nil {
		slog.Warn("Hub could not confirm platform dispatch", "project", ref.Project, "request", ref.RequestID)
		if current.RunID != "" {
			return current, nil
		}
		record, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return backend.ObserveRunnerDispatch(record, ref, work.ClaimID, storage.RunnerObservation{Status: "unresolved"})
	}
	if current.RunID != "" && current.RunID != run.ID {
		return current, &hub.Fault{Code: "CONFLICT", Message: "The platform run does not match the Hub's dispatch key."}
	}
	observed := hub.DispatchUpdate{RunID: run.ID, Status: "running"}
	if fromLookup && run.Settled && run.terminal() {
		observed.Status, observed.Result = run.outcome()
	}
	return backend.ObserveRunnerDispatch(ctx, ref, work.ClaimID, hub.VerifiedRunnerObservation(observed))
}

func runManagedRunnerOutbox(ctx context.Context, backend storage.RunnerExecutions, tenant string, platform apiClient,
	process hub.RunnerDispatchProcessor, interval time.Duration,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var afterProject string
	automatic, automaticEnabled := backend.(storage.RunnerDispatches)
	for {
		pending, err := backend.PendingRunnerDispatches(ctx, tenant, platform.base)
		if err != nil && ctx.Err() == nil {
			slog.Warn("Hub could not load Runner outbox", "code", hub.PublicFault(err).Code)
		}
		for _, ref := range pending {
			if ctx.Err() != nil {
				return
			}
			if _, err := process(ctx, ref, true); err != nil && ctx.Err() == nil {
				slog.Warn("Hub Runner outbox is waiting", "project", ref.Project, "request", ref.RequestID, "code", hub.PublicFault(err).Code)
			}
		}
		if automaticEnabled {
			afterProject = schedulePostgresRunnerWork(ctx, automatic, tenant, platform, process, afterProject)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func schedulePostgresRunnerWork(ctx context.Context, backend storage.RunnerDispatches, tenant string, platform apiClient,
	process hub.RunnerDispatchProcessor, afterProject string,
) string {
	jobs, err := backend.AutomaticRunnerWork(ctx, tenant, platform.base, afterProject)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("Hub could not list automatic Runner policies", "code", hub.PublicFault(err).Code)
		}
		return afterProject
	}
	next := ""
	for _, job := range jobs {
		if ctx.Err() != nil {
			return next
		}
		next = job.Project
		step, cancel := context.WithTimeout(ctx, 8*time.Second)
		err := reservePostgresRunnerWork(step, backend, platform, process, job)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn("Hub automatic Runner policy is waiting", "project", job.Project, "code", hub.PublicFault(err).Code)
		}
	}
	return next
}

func reservePostgresRunnerWork(ctx context.Context, backend storage.RunnerDispatches, platform apiClient,
	process hub.RunnerDispatchProcessor, job storage.AutomaticRunnerWork,
) error {
	ready, err := loopForgeRunnerReady(ctx, platform, job.Target)
	if err != nil || !ready {
		return err
	}
	ref, err := backend.ReserveAutomaticRunnerDispatch(ctx, job)
	if err != nil || ref.RequestID == "" {
		return err
	}
	_, err = process(ctx, ref, true)
	return err
}
