// SPDX-License-Identifier: GPL-3.0-only

package scyllaworker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

const (
	ServiceHeartbeatTTL = 20 * time.Second
	heartbeatInterval   = ServiceHeartbeatTTL / 3
	firstClaimWindow    = 6 * time.Second
	heldPollPage        = 32
)

// Service discovers admitted native script runs, drives leased execution and
// reconciles terminal workspace cleanup. Runners execute and upload through
// the execution API; this Worker uses the shared ScyllaDB catalog.
type Service struct {
	NativeScript
	Admission   *scylladb.FixedAdmissionCoordinator
	Claims      *scylladb.FixedWorkerClaims
	Runners     *scylladb.RunnersRepo
	Instances   *scylladb.EngineInstancesRepo
	Issues      *scylladb.IssueDispatches
	RunCalendar func(context.Context)
	RunNativeMR func(context.Context)
	Instance    runstore.Instance
	LeaseTTL    time.Duration
	Poll        time.Duration
	Concurrency int
	// FixedRunnerOnly limits a guarded migration Worker to fixed Runner work.
	FixedRunnerOnly bool
	// RequireHeartbeat stops the Worker on its first failed renewal.
	// The caller publishes the initial heartbeat and removes it after Run returns.
	RequireHeartbeat bool
	// FirstHeartbeatAt is the local time immediately before initial publication.
	FirstHeartbeatAt time.Time
	// PinnedRunID is the sole admitted Run for a commissioned Worker.
	// A heartbeat-protected fixed Worker without a pin only renews its heartbeat.
	PinnedRunID string
}

// CheckStartupHeartbeat leaves room for both the first tick and its write.
func (w Service) CheckStartupHeartbeat() error {
	if w.RequireHeartbeat {
		if age := time.Since(w.FirstHeartbeatAt); w.FirstHeartbeatAt.IsZero() || age < 0 || age >= heartbeatInterval {
			return fmt.Errorf("%w: missing or stale initial publication", errHeartbeatFailed)
		}
	}
	return nil
}

func (w Service) Run(ctx context.Context) error {
	if err := w.CheckStartupHeartbeat(); err != nil {
		return err
	}
	if w.pinnedRunsOnly() && (w.Issues != nil || w.RunCalendar != nil) ||
		!w.pinnedRunsOnly() && w.PinnedRunID != "" || w.FixedRunnerOnly && w.RunNativeMR != nil {
		return errors.New("invalid ScyllaDB execution Worker Run scope")
	}
	if w.Runs == nil || w.Tasks == nil || w.Artifacts == nil || w.Admission == nil || w.Claims == nil ||
		w.Runners == nil || w.Instances == nil || w.Instance.InstanceID == "" ||
		w.LeaseTTL < time.Second || w.Poll <= 0 || w.Concurrency < 1 {
		return errors.New("invalid ScyllaDB execution Worker configuration")
	}
	ctx, cancel := context.WithCancelCause(ctx)
	guard := w.heartbeatGuard(cancel)
	var processes sync.WaitGroup
	defer func() {
		cancel(nil)
		processes.Wait()
	}()
	processes.Go(func() {
		w.runHeartbeat(ctx, guard, func(ctx context.Context) error {
			return w.Instances.HeartbeatInstance(ctx, w.Instance, ServiceHeartbeatTTL)
		})
	})
	if w.pinnedRunsOnly() && w.PinnedRunID == "" {
		<-ctx.Done()
		return w.shutdownError(ctx)
	}
	if w.Issues != nil {
		processes.Go(func() {
			var cursor scylladb.IssueDispatchRecoveryCursor
			w.runPeriodic(ctx, time.Second, "reconcile Issue dispatches", func(ctx context.Context) error {
				return w.Issues.ReconcileIssueDispatches(ctx, &cursor)
			})
		})
	}
	if w.RunCalendar != nil {
		processes.Go(func() { w.RunCalendar(ctx) })
	}
	if w.RunNativeMR != nil {
		processes.Go(func() { w.RunNativeMR(ctx) })
	}
	if !w.FixedRunnerOnly && w.Admission.ProjectAutoAvailable() {
		processes.Go(func() {
			var cursor scylladb.ProjectAutoCursor
			w.runPeriodic(ctx, w.Poll, "reconcile project automatic placements", func(ctx context.Context) error {
				return w.Admission.ReconcileProjectAuto(ctx, &cursor)
			})
		})
	}
	processes.Go(func() {
		w.runPeriodic(ctx, time.Second, "reap Runner tasks", func(ctx context.Context) error {
			if !guard.live(ctx) {
				return nil
			}
			if w.pinnedRunsOnly() {
				_, err := w.Tasks.ExpirePinnedNativeTasks(ctx, w.Runs, w.PinnedRunID)
				return err
			}
			if w.FixedRunnerOnly {
				_, err := w.Tasks.ExpireBoundedNativeTasks(ctx, w.Runs)
				return err
			}
			_, err := w.Tasks.ExpireRunnerTasksContext(ctx)
			return err
		})
	})
	loop := workerScan{
		heartbeat: guard,
		held:      make(map[string]int64),
		active:    make(map[string]bool),
		done:      make(chan string, w.Concurrency),
		running:   &processes,
	}
	ticks := time.NewTicker(w.Poll)
	defer ticks.Stop()
	w.schedule(ctx, &loop)
	for {
		select {
		case <-ctx.Done():
			return w.shutdownError(ctx)
		case id := <-loop.done:
			delete(loop.active, id)
		case <-ticks.C:
			w.schedule(ctx, &loop)
		}
	}
}

func (w Service) shutdownError(ctx context.Context) error {
	if cause := context.Cause(ctx); w.RequireHeartbeat && errors.Is(cause, errHeartbeatFailed) {
		return cause
	}
	return nil
}

var errHeartbeatFailed = errors.New("ScyllaDB execution Worker heartbeat renewal failed")

// One renewal goroutine publishes immutable local timestamps to the scheduler
// and task reaper. Keep the monotonic clock reading from time.Now.
type heartbeatGuard struct {
	last atomic.Pointer[time.Time]
	stop context.CancelCauseFunc
}

func (w Service) heartbeatGuard(stop context.CancelCauseFunc) *heartbeatGuard {
	if !w.RequireHeartbeat {
		return nil
	}
	guard := &heartbeatGuard{stop: stop}
	first := w.FirstHeartbeatAt
	guard.last.Store(&first)
	return guard
}

func (g *heartbeatGuard) live(ctx context.Context) bool {
	if g == nil {
		return true
	}
	if age := time.Since(*g.last.Load()); age < 0 || age >= ServiceHeartbeatTTL {
		g.stop(fmt.Errorf("%w: last confirmed heartbeat expired", errHeartbeatFailed))
	}
	return ctx.Err() == nil
}

func (w Service) runHeartbeat(ctx context.Context, guard *heartbeatGuard, renew func(context.Context) error) {
	if guard == nil {
		w.runPeriodic(ctx, heartbeatInterval, "heartbeat", renew)
		return
	}

	ticks := time.NewTicker(heartbeatInterval)
	defer ticks.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks.C:
			if ctx.Err() != nil {
				return
			}
			started := time.Now()
			if age := started.Sub(*guard.last.Load()); age < 0 || age > ServiceHeartbeatTTL-heartbeatInterval {
				guard.stop(fmt.Errorf("%w: missed renewal window", errHeartbeatFailed))
				return
			}
			attempt, cancel := context.WithDeadline(ctx, started.Add(heartbeatInterval))
			err := renew(attempt)
			if err == nil {
				err = attempt.Err()
			}
			cancel()
			if err != nil {
				guard.stop(fmt.Errorf("%w: %w", errHeartbeatFailed, err))
				return
			}
			if time.Since(started) >= heartbeatInterval {
				guard.stop(fmt.Errorf("%w: %w", errHeartbeatFailed, context.DeadlineExceeded))
				return
			}
			guard.last.Store(&started)
		}
	}
}

type workerScan struct {
	heartbeat *heartbeatGuard
	runners   scylladb.RunnerSchedulingCursor
	held      map[string]int64
	active    map[string]bool
	done      chan string
	running   *sync.WaitGroup
}

func (w Service) schedule(ctx context.Context, scan *workerScan) {
	if !scan.heartbeat.live(ctx) || w.pinnedRunsOnly() && w.PinnedRunID == "" {
		return
	}
	runnerIDs, next, err := w.Runners.ReadSchedulingRunnerIDs(ctx, scan.runners)
	if err != nil {
		logWorkerFailure("list Runner candidates", err)
		return
	}
	// Complete this runner page even when all local execution seats are
	// occupied. Queue receipts may need to be reconciled independently.
	scan.runners = next
	promote := w.Admission.PromoteNativeRunner
	if w.pinnedRunsOnly() {
		promote = func(ctx context.Context, runnerID string) (runstore.FixedQueueChanges, error) {
			return w.Admission.PromotePinnedNativeRunner(ctx, runnerID, w.PinnedRunID)
		}
	} else if w.FixedRunnerOnly {
		promote = w.Admission.PromoteBoundedNativeRunner
	}
	for _, runnerID := range runnerIDs {
		if ctx.Err() != nil || !scan.heartbeat.live(ctx) {
			return
		}
		if _, err := promote(ctx, runnerID); err != nil {
			logWorkerFailure("reconcile Runner queue "+runnerID, err)
			continue
		}
		if len(scan.active) >= w.Concurrency {
			continue
		}
		w.scheduleHeld(ctx, scan, runnerID)
	}
}

func (w Service) scheduleHeld(ctx context.Context, scan *workerScan, runnerID string) {
	cursor := scan.held[runnerID]
	tickets, following, err := w.Claims.ListHeld(ctx, runnerID, cursor, heldPollPage)
	if err != nil {
		logWorkerFailure("list held Runner tickets "+runnerID, err)
		return
	}
	if following == cursor {
		delete(scan.held, runnerID)
	}
	for _, ticket := range tickets {
		if len(scan.active) >= w.Concurrency || !scan.heartbeat.live(ctx) {
			return
		}
		scan.held[runnerID] = ticket.Sequence
		if !w.allowsRun(ticket.RunID) || scan.active[ticket.RunID] {
			continue
		}
		scan.active[ticket.RunID] = true
		scan.running.Go(func() {
			if !scan.heartbeat.live(ctx) {
				return
			}
			logWorkerFailure("reconcile execution run "+ticket.RunID, w.reconcile(ctx, ticket))
			select {
			case scan.done <- ticket.RunID:
			case <-ctx.Done():
			}
		})
	}
	if following != cursor {
		scan.held[runnerID] = following
	}
}

func (w Service) allowsRun(runID string) bool {
	return !w.pinnedRunsOnly() || w.PinnedRunID != "" && runID == w.PinnedRunID
}

func (w Service) pinnedRunsOnly() bool {
	return w.FixedRunnerOnly && w.RequireHeartbeat
}

func (w Service) reconcile(ctx context.Context, ticket scylladb.FixedAdmissionTicket) error {
	if !w.allowsRun(ticket.RunID) {
		return nil
	}
	current, found, err := w.Runs.ReadFixedRunAdmission(ctx, ticket.RunID)
	if errors.Is(err, scylladb.ErrRunFamilyOwnsExecution) && !w.FixedRunnerOnly {
		return w.Admission.ReconcileHeldRunFamily(ctx, ticket, w.Instance.InstanceID, w.LeaseTTL, w.Artifacts, w.Tasks)
	}
	if err != nil || !found || current.State != scylladb.FixedAdmissionHeld || current.Ticket != ticket {
		return err
	}
	if w.FixedRunnerOnly {
		if err := scylladb.ValidateBoundedNativeRun(current.Run); err != nil {
			return err
		}
	}
	if domain.TerminalRunStatus(current.Run.Status) {
		return w.reconcileCleanup(ctx, current.Run)
	}
	if current.Run.Status != "running" || current.Run.PauseRequested {
		return nil
	}
	var family bool
	if !w.FixedRunnerOnly {
		family, err = w.Runs.UsesRunFamily(ctx, current.Run)
		if err != nil {
			return err
		}
		if !family {
			if _, err := scylladb.BuildFixedNativeScriptTask(current.Run); err != nil {
				return err
			}
		}
	}
	lease, acquired, err := w.acquire(ctx, ticket)
	if err != nil || !acquired {
		return err
	}
	if family {
		return w.Admission.StartHeldRunFamily(ctx, ticket, lease, w.LeaseTTL, w.Artifacts)
	}
	run, err := w.Execute(ctx, lease, w.LeaseTTL)
	if err != nil {
		if ctx.Err() != nil {
			w.surrender(lease.Fence)
		}
		return err
	}
	if domain.TerminalRunStatus(run.Status) {
		return w.reconcileCleanup(ctx, run)
	}
	return nil
}

func (w Service) acquire(ctx context.Context, ticket scylladb.FixedAdmissionTicket) (scylladb.FixedWorkerLease, bool, error) {
	claim, found, err := w.Runs.ReadCurrentFixedWorkerClaim(ctx, ticket.RunID)
	if err != nil {
		return scylladb.FixedWorkerLease{}, false, err
	}
	if !found {
		return w.firstClaim(ctx, ticket, 1)
	}
	priorPlacement := claim.State == scylladb.FixedWorkerClaimAborted && claim.Ticket.Epoch < ticket.Epoch
	if claim.Ticket != ticket && !priorPlacement {
		return scylladb.FixedWorkerLease{}, false, scylladb.ErrFixedWorkerClaimConflict
	}
	switch claim.State {
	case scylladb.FixedWorkerClaimPrepared:
		_, err := w.Claims.Recover(ctx, ticket)
		return scylladb.FixedWorkerLease{}, false, err
	case scylladb.FixedWorkerClaimAborted:
		if claim.Guard.Epoch == math.MaxInt64 {
			return scylladb.FixedWorkerLease{}, false, errors.New("ScyllaDB first Worker claim epoch exhausted")
		}
		if !priorPlacement {
			if _, err := w.Claims.Recover(ctx, ticket); err != nil {
				return scylladb.FixedWorkerLease{}, false, err
			}
		}
		return w.firstClaim(ctx, ticket, claim.Guard.Epoch+1)
	case scylladb.FixedWorkerClaimGranted:
		lease, found, err := w.Runs.ReadFixedWorkerLease(ctx, claim.Guard)
		if err != nil || !found {
			return scylladb.FixedWorkerLease{}, false, err
		}
		if lease.Live {
			return lease, lease.Fence.WorkerID == w.Instance.InstanceID, nil
		}
		if _, err := w.Claims.Recover(ctx, ticket); err != nil {
			return scylladb.FixedWorkerLease{}, false, err
		}
		op, err := gocql.RandomUUID()
		if err != nil {
			return scylladb.FixedWorkerLease{}, false, err
		}
		taken, err := w.Runs.TakeoverFixedWorkerLease(ctx, claim.Guard, lease.Fence.Generation, w.Instance.InstanceID, w.LeaseTTL, op)
		return taken, err == nil, err
	default:
		return scylladb.FixedWorkerLease{}, false, fmt.Errorf("unexpected ScyllaDB Worker claim state %q", claim.State)
	}
}

func (w Service) firstClaim(ctx context.Context, ticket scylladb.FixedAdmissionTicket, epoch int64) (scylladb.FixedWorkerLease, bool, error) {
	op, err := gocql.RandomUUID()
	if err != nil {
		return scylladb.FixedWorkerLease{}, false, err
	}
	guard := scylladb.WorkerClaimGuard{RunID: ticket.RunID, OperationID: op, Epoch: epoch}
	claim, err := w.Claims.Claim(ctx, ticket, w.Instance.InstanceID, guard, firstClaimWindow, w.LeaseTTL)
	if err != nil {
		return scylladb.FixedWorkerLease{}, false, err
	}
	fence := scylladb.FixedWorkerLeaseFence{FirstClaim: claim.Guard, WorkerID: claim.WorkerID, Generation: claim.Generation}
	lease, err := w.Runs.ValidateCurrentFixedWorkerLease(ctx, fence)
	return lease, err == nil, err
}

func (w Service) reconcileCleanup(ctx context.Context, run domain.Run) error {
	runID := run.ID
	if run.Status == "cancelled" {
		if released, err := w.Admission.ReleaseNeverLeasedCancellation(ctx, runID); err != nil || released {
			return err
		}
	}
	if _, err := w.Admission.PrepareNativeWorkspaceCleanup(ctx, runID, w.Tasks); err != nil {
		return err
	}
	if _, err := w.Admission.ConfirmNativeWorkspaceCleanup(ctx, runID, w.Tasks); err != nil {
		return err
	}
	_, err := w.Admission.ReleaseNativeWorkspaceReservation(ctx, runID)
	return err
}

func (w Service) surrender(fence scylladb.FixedWorkerLeaseFence) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	op, err := gocql.RandomUUID()
	if err == nil {
		_, err = w.Runs.SurrenderFixedWorkerLease(ctx, fence, op)
	}
	logWorkerFailure("surrender Worker lease for "+fence.FirstClaim.RunID, err)
}

func (w Service) runPeriodic(ctx context.Context, interval time.Duration, label string, run func(context.Context) error) {
	ticks := time.NewTicker(interval)
	defer ticks.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks.C:
			logWorkerFailure(label, run(ctx))
		}
	}
}

func logWorkerFailure(label string, err error) {
	switch {
	case err == nil, errors.Is(err, context.Canceled), errors.Is(err, runstore.ErrRunLeaseLost),
		errors.Is(err, runstore.ErrRunLeaseHeld), errors.Is(err, runstore.ErrRunTargetUnavailable),
		errors.Is(err, scylladb.ErrFixedAdmissionConflict), errors.Is(err, scylladb.ErrFixedRunAdmissionConflict),
		errors.Is(err, scylladb.ErrFixedWorkerClaimConflict), errors.Is(err, scylladb.ErrFixedWorkerClaimExpired),
		errors.Is(err, scylladb.ErrFixedWorkerLeaseChanged), errors.Is(err, scylladb.ErrFixedNativeCleanupPending),
		errors.Is(err, scylladb.ErrFixedAdmissionCleanupRequired), errors.Is(err, scylladb.ErrFixedNativeScriptUnsupported):
		return
	}
	log.Printf("ScyllaDB execution Worker %s: %v", label, err)
}
