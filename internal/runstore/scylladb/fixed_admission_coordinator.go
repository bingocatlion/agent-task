// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const fixedAdmissionRecoveryLimit = 32

var ErrFixedAdmissionCleanupRequired = errors.New("fixed Runner slot requires a confirmed workspace cleanup")
var ErrDispatchProjectChanged = errors.New("project changed during dispatch preparation")

// FixedAdmissionCoordinator reconciles the durable Runner decisions into the
// original run. Reserving a slot here does not issue a Worker execution lease.
type FixedAdmissionCoordinator struct {
	runs              *RunsRepo
	queue             *FixedAdmissionQueue
	runners           *RunnersRepo
	coalescer         *fixedAdmissionEnqueueCoalescer
	submitTargetReads closedReadCohort[string, fixedAdmissionRunnerRead]
	submitOpenings    fixedAdmissionOpeningHints
}

func OpenFixedAdmissionCoordinator(ctx context.Context, session *gocql.Session, keyspace string,
	runs *RunsRepo, runners *RunnersRepo,
) (*FixedAdmissionCoordinator, error) {
	if runs == nil || runners == nil || runs.session != session || runners.session != session ||
		runs.table != qualifiedTable(keyspace, runCommandTable) || runners.registry != qualifiedTable(keyspace, runnerRegistryTable) {
		return nil, errors.New("fixed admission requires execution runs and Runner registry in the same keyspace")
	}
	queue, err := OpenFixedAdmissionQueue(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	coalescer := newFixedAdmissionEnqueueCoalescer(queue.enqueueBatchWithConfirmedHead)
	coalescer.batchLimit = queue.enqueueBatchLimit()
	coordinator := &FixedAdmissionCoordinator{runs: runs, queue: queue, runners: runners,
		coalescer: coalescer,
		submitTargetReads: closedReadCohort[string, fixedAdmissionRunnerRead]{
			serializePerKey: true,
			prepareContext:  fixedAdmissionRunnerReadContext,
		},
	}
	if runs.packedAdmission {
		// A delayed read need not stall every new submitter for this Runner.
		// Each admitted group still closes on its own live serial snapshot.
		coordinator.submitTargetReads.maxConcurrentPerKey = 2
	}
	return coordinator, nil
}

func (c *FixedAdmissionCoordinator) Submit(ctx context.Context, proposed domain.Run, dispatch runstore.Dispatch) (domain.Run, bool, error) {
	return c.SubmitWithProjectSnapshot(ctx, proposed, dispatch, nil)
}

// SubmitWithProjectSnapshot checks the captured settings revision during the
// usual live target validation before it can create a command.
func (c *FixedAdmissionCoordinator) SubmitWithProjectSnapshot(ctx context.Context, proposed domain.Run, dispatch runstore.Dispatch,
	snapshot *DispatchProjectSnapshot,
) (domain.Run, bool, error) {
	return c.SubmitPreparedDispatch(ctx, proposed, dispatch, snapshot, nil)
}

// SubmitPreparedDispatch still validates the live project and Runner before
// attempting a command insert. The replay miss only affects that insertion.
func (c *FixedAdmissionCoordinator) SubmitPreparedDispatch(ctx context.Context, proposed domain.Run, dispatch runstore.Dispatch,
	snapshot *DispatchProjectSnapshot, miss *FixedDispatchMiss,
) (domain.Run, bool, error) {
	if proposed.ExecutionContext.ProjectID != dispatch.ProjectID {
		return domain.Run{}, false, runstore.ErrRunDispatchForbidden
	}
	projects := c.runners.projects
	if snapshot != nil && (snapshot.repo != projects || snapshot.row.id != dispatch.ProjectID ||
		proposed.ExecutionContext.ExecutionPool == domain.ExecutionPoolProjectAuto) {
		return domain.Run{}, false, runstore.ErrRunDispatchForbidden
	}
	if proposed.ExecutionContext.ExecutionPool == domain.ExecutionPoolProjectAuto {
		return c.submitProjectAuto(ctx, proposed, dispatch)
	}
	mark := fixedAdmissionSubmitTimer(ctx)
	var targetTimings *fixedAdmissionTargetTimings
	if fixedAdmissionSubmitObserver(ctx) != nil {
		targetTimings = &fixedAdmissionTargetTimings{}
	}
	readOpening := func(ctx context.Context, id string) (fixedAdmissionTargetOpening, error) {
		row, err := c.readSubmitTargetRunner(ctx, id, targetTimings, fixedTargetOpeningWaitStage)
		return fixedTargetOpeningProjection(row), err
	}
	reads := fixedAdmissionTargetReads{
		opening:    readOpening,
		membership: projects.readMembershipCohort, accountActive: c.readSubmitTargetAccountActive,
		closing: func(ctx context.Context, id string) (runnerRow, error) {
			return c.readSubmitTargetRunner(ctx, id, targetTimings, fixedTargetClosingWaitStage)
		},
	}
	projectMatches := snapshot == nil
	if snapshot != nil {
		reads.membership = func(ctx context.Context, id string) (domain.Project, bool, error) {
			row, found, err := projects.readDispatchProjectRecord(ctx, id)
			if err != nil || !found {
				return domain.Project{}, found, err
			}
			projectMatches = row.version == snapshot.row.version && row.operation == snapshot.row.operation
			return row.membership(), true, nil
		}
	}
	usedPrefetch, usedHint := false, false
	preparedMiss := snapshot != nil && miss != nil && miss.runs == c.runs && miss.dispatch == dispatch
	if preparedMiss && miss.openingRunner == proposed.ExecutionContext.ExecutionRunnerID {
		if miss.openingHint != nil {
			reads.opening = func(context.Context, string) (fixedAdmissionTargetOpening, error) {
				usedPrefetch, usedHint = true, true
				return *miss.openingHint, nil
			}
		} else if miss.opening != nil {
			reads.opening = func(ctx context.Context, id string) (fixedAdmissionTargetOpening, error) {
				select {
				case opening, ok := <-miss.opening:
					if ok {
						usedPrefetch = true
						return opening, nil
					}
				case <-ctx.Done():
					return fixedAdmissionTargetOpening{}, ctx.Err()
				}
				return readOpening(ctx, id)
			}
		}
	}
	var absence <-chan bool
	var closingReads int
	if c.runs.packedAdmission && preparedMiss {
		if id, err := RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey); err == nil {
			closeRunner := reads.closing
			reads.closing = func(ctx context.Context, runnerID string) (runnerRow, error) {
				if closingReads == 0 && projectMatches {
					absence = c.runs.readPackedDispatchAbsence(ctx, strings.TrimPrefix(id, runIDPrefix))
				}
				closingReads++
				row, err := closeRunner(ctx, runnerID)
				if err == nil {
					c.submitOpenings.remember(row, time.Now())
				}
				return row, err
			}
		}
	}
	_, err := c.targetLimitWithReads(ctx, proposed, reads, targetTimings)
	if usedPrefetch && ctx.Err() == nil && (errors.Is(err, runstore.ErrRunTargetDenied) ||
		errors.Is(err, runstore.ErrRunTargetUnavailable) || errors.Is(err, ErrFixedNativeScriptUnsupported) ||
		usedHint && errors.Is(err, runstore.ErrRunDispatchForbidden)) {
		// An earlier opening can reject a grant or capability newly restored
		// during preparation. Repeat the existing fresh authorization path.
		projectMatches = false
		reads.opening = readOpening
		_, err = c.targetLimitWithReads(ctx, proposed, reads, targetTimings)
	}
	mark("target")
	targetTimings.report(ctx)
	if err != nil && !errors.Is(err, runstore.ErrRunTargetUnavailable) {
		return domain.Run{}, false, err
	}
	if !projectMatches {
		return domain.Run{}, false, ErrDispatchProjectChanged
	}
	if preparedMiss && (c.runs.packedAdmission || c.runs.supportsFixedDispatchMiss()) {
		// This read only seeds the queue CAS. Index staging still waits for
		// live authority and the canonical command lookup.
		stop := c.coalescer.prepareColdHead(ctx, proposed.ExecutionContext.ExecutionRunnerID, c.queue.readHead)
		if stop != nil {
			defer stop()
		}
	}
	if err == nil && absence != nil && closingReads == 1 {
		select {
		case absent := <-absence:
			if absent {
				prepared := *miss
				prepared.packedAbsent = true
				miss = &prepared
			}
		case <-ctx.Done():
			return domain.Run{}, false, ctx.Err()
		}
	}
	var acknowledgedInsert fixedAdmissionInsert
	run, created, err := c.runs.createFixedAdmissionRunForSubmit(ctx, proposed, dispatch, miss, &acknowledgedInsert)
	mark("command")
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		stored, replayErr := c.runs.replayFamilyDispatch(ctx, dispatch, proposed.ExecutionContext.ExecutionRunnerID)
		return stored, false, replayErr
	}
	if err != nil {
		return run, false, err
	}
	type referenceSettlement struct {
		err     error
		elapsed time.Duration
	}
	var settled chan referenceSettlement
	if acknowledgedInsert.reference != nil {
		settled = make(chan referenceSettlement, 1)
		go func() {
			start := time.Now()
			err := c.runs.settleWorkflowRunReference(ctx, acknowledgedInsert.reference, acknowledgedInsert.command)
			settled <- referenceSettlement{err: err, elapsed: time.Since(start)}
		}()
	}
	ticket, err := c.enqueueSubmittedRun(ctx, run, created)
	mark("enqueue")
	if settled != nil {
		result := <-settled
		mark("workflow_settle_join")
		if observe := fixedAdmissionSubmitObserver(ctx); observe != nil {
			observe("command_workflow_settle", result.elapsed)
		}
		if result.err != nil {
			return domain.Run{}, false, result.err
		}
	}
	if err != nil {
		return run, created, err
	}
	defer mark("attach")
	if ticket.State == FixedAdmissionQueued {
		run, err = c.attachFixedTicketAfterSubmit(ctx, ticket, &acknowledgedInsert.command)
		return run, created, err
	}
	// A same-key submit can resume an earlier reservation acknowledgement.
	// Its original queue decision remains the source of truth.
	run, _, err = c.applyFixedAdmissionTicket(ctx, ticket)
	if errors.Is(err, runstore.ErrRunTargetUnavailable) {
		stored, found, readErr := c.runs.ReadFixedRunAdmission(ctx, ticket.RunID)
		if readErr == nil && found {
			return stored.Run, created, nil
		}
		return domain.Run{}, created, errors.Join(err, readErr)
	}
	return run, created, err
}

// PromoteRunner reconciles unacknowledged decisions before advancing the
// oldest queued task. Permanent denials are recorded without taking a slot.
func (c *FixedAdmissionCoordinator) PromoteRunner(ctx context.Context, runnerID string) (runstore.FixedQueueChanges, error) {
	return c.promoteRunner(ctx, runnerID, promoteAllFixed, "")
}

// PromoteNativeRunner preserves FIFO when the next run needs a workflow shape
// outside the native script Worker's execution scope.
func (c *FixedAdmissionCoordinator) PromoteNativeRunner(ctx context.Context, runnerID string) (runstore.FixedQueueChanges, error) {
	return c.promoteRunner(ctx, runnerID, promoteNative, "")
}

// PromoteBoundedNativeRunner only reconciles repository-free, explicitly
// pinned native runs. A foreign FIFO head remains in place for its owner.
func (c *FixedAdmissionCoordinator) PromoteBoundedNativeRunner(ctx context.Context, runnerID string) (runstore.FixedQueueChanges, error) {
	return c.promoteRunner(ctx, runnerID, promoteBoundedNative, "")
}

// PromotePinnedNativeRunner leaves every other Run to its owner, including
// otherwise eligible native work ahead of this Run in the same FIFO.
func (c *FixedAdmissionCoordinator) PromotePinnedNativeRunner(ctx context.Context, runnerID, runID string) (runstore.FixedQueueChanges, error) {
	if !validFixedAdmissionScope(runnerID, runID) {
		return runstore.FixedQueueChanges{}, ErrFixedRunAdmissionConflict
	}
	return c.promoteRunner(ctx, runnerID, promoteBoundedNative, runID)
}

type fixedPromotionScope uint8

const (
	promoteAllFixed fixedPromotionScope = iota
	promoteNative
	promoteBoundedNative
)

// ValidateBoundedNativeRun also applies before terminal cleanup, where a
// general Worker would no longer need to construct the original script.
func ValidateBoundedNativeRun(run domain.Run) error {
	if run.ExecutionContext.ExecutionPool != "" || len(run.RepositoryContexts()) != 0 {
		return ErrFixedNativeScriptUnsupported
	}
	return ValidateFixedNativeWorkflow(run)
}

func validateBoundedAdmission(command runCommand, runnerID string) error {
	e := command.fixedAdmission
	if command.state != commandActive || e == nil || e.Auto != nil {
		return ErrFixedNativeScriptUnsupported
	}
	if e.RunnerID != runnerID || command.run.ExecutionContext.ExecutionRunnerID != runnerID {
		return ErrFixedRunAdmissionConflict
	}
	return ValidateBoundedNativeRun(command.run)
}

func (c *FixedAdmissionCoordinator) readBoundedAdmission(ctx context.Context, runnerID, runID string) (runCommand, error) {
	command, found, err := c.runs.readFixedRunCommand(ctx, runID)
	if err != nil {
		return runCommand{}, err
	}
	if !found {
		return runCommand{}, ErrFixedRunAdmissionConflict
	}
	return command, validateBoundedAdmission(command, runnerID)
}

func unsupportedNativeAdmission(err error) bool {
	return errors.Is(err, ErrFixedNativeScriptUnsupported) || errors.Is(err, ErrRunnerTaskUnsupported)
}

func (c *FixedAdmissionCoordinator) promoteRunner(ctx context.Context, runnerID string, scope fixedPromotionScope, pinnedRunID string) (runstore.FixedQueueChanges, error) {
	nativeOnly := scope != promoteAllFixed
	var changes runstore.FixedQueueChanges
	if err := c.recoverPreparedRunsInScope(ctx, runnerID, scope, pinnedRunID); err != nil {
		return changes, err
	}
	pending, err := c.queue.Pending(ctx, runnerID, fixedAdmissionRecoveryLimit)
	if err != nil {
		return changes, err
	}
	for _, ticket := range pending {
		if pinnedRunID != "" && ticket.RunID != pinnedRunID {
			return changes, nil
		}
		_, changed, err := c.applyFixedAdmissionTicketInScope(ctx, ticket, scope)
		if errors.Is(err, runstore.ErrRunTargetUnavailable) || scope == promoteBoundedNative && unsupportedNativeAdmission(err) {
			return changes, nil
		}
		if err != nil {
			return changes, err
		}
		recordFixedAdmissionChange(&changes, changed)
	}
	if len(pending) == fixedAdmissionRecoveryLimit {
		return changes, nil
	}
	for range fixedAdmissionRecoveryLimit {
		if scope == promoteNative {
			if err := c.promoteProjectAuto(ctx, runnerID); err != nil {
				return changes, err
			}
		}
		head, found, err := c.queue.Head(ctx, runnerID)
		if err != nil || !found {
			return changes, err
		}
		if pinnedRunID != "" && head.RunID != pinnedRunID {
			return changes, nil
		}
		resolved, err := c.decideFixedAdmissionHead(ctx, head, scope)
		switch {
		case errors.Is(err, runstore.ErrRunTargetUnavailable), errors.Is(err, ErrFixedAdmissionAtCapacity):
			return changes, nil
		case nativeOnly && unsupportedNativeAdmission(err):
			return changes, nil
		case errors.Is(err, ErrFixedAdmissionNotHead), errors.Is(err, ErrFixedAdmissionConflict):
			continue
		case err != nil:
			return changes, err
		}
		_, changed, err := c.applyFixedAdmissionTicketInScope(ctx, resolved, scope)
		if errors.Is(err, runstore.ErrRunTargetUnavailable) {
			return changes, nil
		}
		if err != nil {
			return changes, err
		}
		recordFixedAdmissionChange(&changes, changed)
		if resolved.State == FixedAdmissionHeld {
			break
		}
	}
	return changes, nil
}

func recordFixedAdmissionChange(changes *runstore.FixedQueueChanges, ticket FixedAdmissionTicket) {
	switch ticket.State {
	case FixedAdmissionHeld:
		changes.Promoted = append(changes.Promoted, ticket.RunID)
	case FixedAdmissionRejected, FixedAdmissionReleased:
		changes.Settled = append(changes.Settled, ticket.RunID)
	}
}

func (c *FixedAdmissionCoordinator) decideFixedAdmissionHead(ctx context.Context, ticket FixedAdmissionTicket, scope fixedPromotionScope) (FixedAdmissionTicket, error) {
	var run domain.Run
	var err error
	if scope == promoteBoundedNative {
		// Inspect the frozen command before the bounded Worker can attach or
		// reject its ticket. A matching stored receipt already proves attach.
		command, readErr := c.readBoundedAdmission(ctx, ticket.RunnerID, ticket.RunID)
		if readErr != nil {
			return FixedAdmissionTicket{}, readErr
		}
		if queued := command.fixedAdmission.Queued; queued != nil && *queued == ticket {
			run = command.run
			err = c.deleteFixedSubmissionIndex(ctx, run, ticket.RunnerID)
		}
	}
	if run.ID == "" {
		run, err = c.attachFixedTicket(ctx, ticket)
	}
	if err != nil {
		return FixedAdmissionTicket{}, err
	}
	if domain.TerminalRunStatus(run.Status) || run.CancelRequested {
		return c.rejectFixedAdmissionTicket(ctx, ticket)
	}
	var family bool
	if scope == promoteNative {
		family, err = c.runs.UsesRunFamily(ctx, run)
		if err != nil {
			return FixedAdmissionTicket{}, err
		}
	}
	if scope != promoteAllFixed && !family {
		task, err := BuildFixedNativeScriptTask(run)
		if err != nil {
			return FixedAdmissionTicket{}, err
		}
		if _, err := encodeTaskInput(task); err != nil {
			return FixedAdmissionTicket{}, err
		}
	}
	limit, err := c.targetLimit(ctx, run)
	if permanentFixedAdmissionDenial(err) {
		return c.rejectFixedAdmissionTicket(ctx, ticket)
	}
	if err != nil {
		return FixedAdmissionTicket{}, err
	}
	return c.queue.Reserve(ctx, ticket, limit, admissionOperation(ticket.RunID, ticket.Epoch, "reserve"))
}

func (c *FixedAdmissionCoordinator) rejectFixedAdmissionTicket(ctx context.Context, ticket FixedAdmissionTicket) (FixedAdmissionTicket, error) {
	return c.queue.Reject(ctx, ticket, admissionOperation(ticket.RunID, ticket.Epoch, "reject"))
}

// CanCancelUnstarted is a snapshot for controls. The run mutation still
// arbitrates cancellation against a concurrent first Worker claim.
func (c *FixedAdmissionCoordinator) CanCancelUnstarted(ctx context.Context, runID string) (bool, error) {
	command, found, err := c.runs.readFixedRunCommand(ctx, runID)
	if err != nil || !found {
		return false, err
	}
	return c.canCancelUnstarted(ctx, runID, command)
}

func (c *FixedAdmissionCoordinator) canCancelUnstarted(ctx context.Context, runID string, command runCommand) (bool, error) {
	run, evidence := command.run, command.fixedAdmission
	if command.state != commandActive || run.ID != runID || run.ExecutionContext.ProjectID == "" ||
		run.IsWorkspace() || run.ExecutionContext.ParentRunID != "" || evidence.Settled != nil ||
		run.Status != "queued" && run.Status != "running" || fixedRunEverStarted(run) || !fixedRunDrained(command) {
		return false, nil
	}
	if evidence.Auto != nil {
		return !evidence.Auto.Cancelled, nil
	}
	if evidence.Queued != nil {
		return true, nil
	}
	// A fixed dispatch may still be between enqueue and ticket attachment.
	ticket, found, err := c.queue.ReadTicket(ctx, evidence.RunnerID, runID)
	return found && (ticket.State == FixedAdmissionQueued || ticket.State == FixedAdmissionHeld), err
}

// CancelUnstarted commits cancellation to the run before it changes the
// Runner ledger. A concurring reservation then has to replay into a terminal
// run and can never make it eligible for execution.
func (c *FixedAdmissionCoordinator) CancelUnstarted(ctx context.Context, runID string) (domain.Run, error) {
	return c.cancelUnstarted(ctx, runID, "")
}

// CancelUnstartedForProject binds a user cancellation to the authorized project.
// Internal recovery may return a different terminal outcome on replay, which
// must never be acknowledged as a successful user cancellation.
func (c *FixedAdmissionCoordinator) CancelUnstartedForProject(ctx context.Context, runID, projectID string) error {
	if projectID == "" {
		return runstore.ErrRunDispatchForbidden
	}
	run, err := c.cancelUnstarted(ctx, runID, projectID)
	if err != nil {
		return err
	}
	if run.ID != runID || run.ExecutionContext.ProjectID != projectID || run.Status != "cancelled" || fixedRunEverStarted(run) {
		return ErrFixedRunAdmissionConflict
	}
	return nil
}

func (c *FixedAdmissionCoordinator) cancelUnstarted(ctx context.Context, runID, projectID string) (domain.Run, error) {
	current, found, err := c.runs.ReadFixedRunAdmission(ctx, runID)
	if err != nil || !found {
		if err == nil {
			err = runstore.ErrRunDispatchNotFound
		}
		return domain.Run{}, err
	}
	if projectID != "" {
		run := current.Run
		if run.ID != runID || run.ExecutionContext.ProjectID != projectID || run.IsWorkspace() || run.ExecutionContext.ParentRunID != "" {
			return domain.Run{}, runstore.ErrRunDispatchForbidden
		}
		if fixedRunEverStarted(run) || domain.TerminalRunStatus(run.Status) && run.Status != "cancelled" {
			return domain.Run{}, ErrFixedRunAdmissionConflict
		}
	}
	if current.Run.ExecutionContext.ExecutionPool == domain.ExecutionPoolProjectAuto {
		if current.State == FixedAdmissionReleased || current.State == FixedAdmissionRejected {
			return current.Run, nil
		}
		if !domain.TerminalRunStatus(current.Run.Status) {
			return c.cancelProjectAuto(ctx, runID)
		}
	}
	ticket, found, err := c.queue.ReadTicket(ctx, current.RunnerID, runID)
	if err != nil || !found {
		if err == nil {
			err = ErrFixedAdmissionConflict
		}
		return domain.Run{}, err
	}
	if ticket.State == FixedAdmissionQueued && current.State == FixedRunAwaitingTicket {
		if _, err := c.attachFixedTicket(ctx, ticket); err != nil {
			return domain.Run{}, err
		}
	}
	if ticket.State == FixedAdmissionQueued || ticket.State == FixedAdmissionHeld {
		if _, err := c.runs.CancelUnstartedFixedRun(ctx, ticket, "固定 Runner 任务已取消"); err != nil {
			return domain.Run{}, err
		}
	}
	for range fixedAdmissionRecoveryLimit {
		switch ticket.State {
		case FixedAdmissionQueued:
			ticket, err = c.rejectFixedAdmissionTicket(ctx, ticket)
		case FixedAdmissionHeld:
			ticket, err = c.releaseUnstarted(ctx, ticket)
		}
		if errors.Is(err, ErrFixedAdmissionConflict) {
			ticket, found, err = c.queue.ReadTicket(ctx, current.RunnerID, runID)
			if err == nil && found {
				continue
			}
			if err == nil {
				err = ErrFixedAdmissionConflict
			}
		}
		if err != nil {
			return domain.Run{}, err
		}
		run, _, err := c.applyFixedAdmissionTicket(ctx, ticket)
		return run, err
	}
	return domain.Run{}, ErrFixedAdmissionConflict
}

func (c *FixedAdmissionCoordinator) applyFixedAdmissionTicket(ctx context.Context, ticket FixedAdmissionTicket) (domain.Run, FixedAdmissionTicket, error) {
	return c.applyFixedAdmissionTicketInScope(ctx, ticket, promoteAllFixed)
}

func (c *FixedAdmissionCoordinator) applyFixedAdmissionTicketInScope(ctx context.Context, ticket FixedAdmissionTicket,
	scope fixedPromotionScope,
) (domain.Run, FixedAdmissionTicket, error) {
	actual, found, err := c.queue.ReadTicket(ctx, ticket.RunnerID, ticket.RunID)
	if err != nil || !found {
		if err == nil {
			err = ErrFixedAdmissionConflict
		}
		return domain.Run{}, FixedAdmissionTicket{}, err
	}
	current, found, err := c.runs.readFixedRunCommand(ctx, actual.RunID)
	if errors.Is(err, ErrRunFamilyOwnsExecution) && scope != promoteBoundedNative {
		if actual.State == FixedAdmissionReleased {
			run, err := c.settleFamilyCleanupRelease(ctx, actual)
			if err != nil {
				return domain.Run{}, FixedAdmissionTicket{}, err
			}
			return run, actual, c.queue.AckPending(ctx, actual)
		}
		if actual.State != FixedAdmissionHeld {
			return domain.Run{}, FixedAdmissionTicket{}, ErrRunFamilyHandoffConflict
		}
		_, receipt, err := c.runs.readRunFamilyHandoff(ctx, actual.RunID)
		if err != nil {
			return domain.Run{}, FixedAdmissionTicket{}, err
		}
		if receipt.Slot != actual {
			return domain.Run{}, FixedAdmissionTicket{}, ErrRunFamilyHandoffConflict
		}
		run, err := c.runs.ResumeRunFamilyHandoff(ctx, receipt.Handle)
		if err != nil {
			return domain.Run{}, FixedAdmissionTicket{}, err
		}
		return run, FixedAdmissionTicket{}, c.queue.AckPending(ctx, actual)
	}
	if err != nil || !found {
		if err == nil {
			err = ErrFixedAdmissionConflict
		}
		return domain.Run{}, FixedAdmissionTicket{}, err
	}
	if scope == promoteBoundedNative {
		if err := validateBoundedAdmission(current, actual.RunnerID); err != nil {
			return domain.Run{}, FixedAdmissionTicket{}, err
		}
	}
	evidence := current.fixedAdmission
	run := current.run
	if evidence.Auto != nil && (evidence.Auto.Epoch > actual.Epoch || evidence.Auto.Epoch == actual.Epoch && evidence.RunnerID == "") {
		// Retirement already acknowledged this previous placement.
		return run, FixedAdmissionTicket{}, nil
	}
	if evidence.RunnerID != actual.RunnerID || evidence.Auto != nil && evidence.Auto.Epoch != actual.Epoch {
		return domain.Run{}, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
	}
	if evidence.Auto != nil && !fixedRunEverStarted(run) && !domain.TerminalRunStatus(run.Status) {
		return run, FixedAdmissionTicket{}, c.advanceProjectAutoPlacement(ctx, current)
	}
	previous, previousTicket := evidence.last()
	if previous == actual.State && (actual.State == FixedAdmissionRejected || actual.State == FixedAdmissionReleased) {
		if previousTicket != actual {
			return domain.Run{}, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
		}
		return run, FixedAdmissionTicket{}, c.queue.AckPending(ctx, actual)
	}
	switch actual.State {
	case FixedAdmissionHeld:
		heldUntilCleanup := fixedRunEverStarted(run) && (domain.TerminalRunStatus(run.Status) || run.CancelRequested)
		if previous == FixedAdmissionHeld && (heldUntilCleanup || !domain.TerminalRunStatus(run.Status) && !run.CancelRequested) {
			if previousTicket != actual {
				return domain.Run{}, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
			}
			break
		}
		if !domain.TerminalRunStatus(run.Status) && !run.CancelRequested {
			_, err = c.targetLimit(ctx, run)
			if err == nil {
				run, err = c.runs.ConfirmFixedRunHeld(ctx, actual)
				break
			}
			if !permanentFixedAdmissionDenial(err) {
				return domain.Run{}, FixedAdmissionTicket{}, err
			}
			if _, err := c.runs.CancelUnstartedFixedRun(ctx, actual, "项目权限或 Runner 授权已失效"); err != nil {
				return domain.Run{}, FixedAdmissionTicket{}, err
			}
		}
		actual, err = c.releaseUnstarted(ctx, actual)
		if err == nil {
			run, err = c.runs.SettleFixedRunAdmission(ctx, actual, "")
		}
	case FixedAdmissionRejected:
		run, err = c.runs.SettleFixedRunAdmission(ctx, actual, "固定 Runner 调度申请已失效")
	case FixedAdmissionReleased:
		if fixedRunEverStarted(run) {
			run, err = c.runs.settleNativeCleanupRelease(ctx, actual)
		} else {
			run, err = c.runs.SettleFixedRunAdmission(ctx, actual, "")
		}
	default:
		return domain.Run{}, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
	}
	if err != nil {
		return domain.Run{}, FixedAdmissionTicket{}, err
	}
	if err := c.queue.AckPending(ctx, actual); err != nil {
		return run, FixedAdmissionTicket{}, err
	}
	if previous == actual.State {
		return run, FixedAdmissionTicket{}, nil
	}
	return run, actual, nil
}

func (c *FixedAdmissionCoordinator) releaseUnstarted(ctx context.Context, ticket FixedAdmissionTicket) (FixedAdmissionTicket, error) {
	readiness, err := c.runs.FixedRunReleaseReadiness(ctx, ticket)
	if err != nil {
		return FixedAdmissionTicket{}, err
	}
	if !readiness.Ready || readiness.RequiresCleanup {
		return FixedAdmissionTicket{}, ErrFixedAdmissionCleanupRequired
	}
	return c.queue.Release(ctx, ticket, admissionOperation(ticket.RunID, ticket.Epoch, "release"))
}

func permanentFixedAdmissionDenial(err error) bool {
	return errors.Is(err, runstore.ErrRunDispatchForbidden) || errors.Is(err, runstore.ErrRunTargetDenied)
}

func admissionOperation(runID string, epoch int64, action string) gocql.UUID {
	// Run IDs and action names are canonical, so replay in another process
	// computes the same opaque operation ID.
	hash := sha256.Sum256([]byte(runID + "/" + strconv.FormatInt(epoch, 10) + "/" + action))
	var id gocql.UUID
	copy(id[:], hash[:])
	id[6] = (id[6] & 15) | 0x80
	id[8] = (id[8] & 63) | 0x80
	return id
}

func (c *FixedAdmissionCoordinator) targetLimit(ctx context.Context, run domain.Run) (int, error) {
	return c.targetLimitWithReads(ctx, run, fixedAdmissionTargetReads{
		opening: c.readTargetOpening, membership: c.runners.projects.readMembershipCohort,
		accountActive: c.runners.runnerOwnerActive, closing: c.readTargetFence,
	}, nil)
}

type fixedAdmissionTargetReads struct {
	opening       func(context.Context, string) (fixedAdmissionTargetOpening, error)
	membership    func(context.Context, string) (domain.Project, bool, error)
	accountActive func(context.Context, int64) (bool, error)
	closing       func(context.Context, string) (runnerRow, error)
}

// The opening projection retains only the validated authority and capability
// fields used by fixed admission. The share roster is its only mutable value.
type fixedAdmissionTargetOpening struct {
	state, status, hash                              string
	version, generation, expiresMS, seenMS, serverMS int64
	operation                                        gocql.UUID
	runner                                           domain.Runner
	profileDigest                                    [sha256.Size]byte
	terminal, cleanupPending                         bool
}

func (c *FixedAdmissionCoordinator) readTargetOpening(ctx context.Context, runnerID string) (fixedAdmissionTargetOpening, error) {
	row, err := c.readSubmitTargetRunner(ctx, runnerID, nil, fixedTargetOpeningWaitStage)
	return fixedTargetOpeningProjection(row), err
}

func fixedTargetOpeningProjection(row runnerRow) fixedAdmissionTargetOpening {
	return fixedAdmissionTargetOpening{
		state: row.state, status: row.status, hash: row.hash, version: row.version, operation: row.operation,
		generation: row.sessionGeneration, expiresMS: row.expiresMS, seenMS: row.seenMS, serverMS: row.serverMS,
		profileDigest: sha256.Sum256(row.rawProfile),
		runner: domain.Runner{ID: row.id, OwnerUserID: row.ownerID, SharedProjectIDs: slices.Clone(row.shares),
			OS: row.profile.OS, RunnerVersion: row.profile.RunnerVersion, NativeSandboxAvailable: row.profile.NativeSandboxAvailable,
			SupportsFamilyTasks: row.profile.SupportsFamilyTasks,
			RunLimit:            row.profile.RunLimit},
		terminal: slices.ContainsFunc(row.profile.Runtimes, func(runtime domain.RunnerRuntime) bool {
			return runtime.Provider == "terminal" && runtime.Status == domain.RuntimeStatusOnline
		}),
		cleanupPending: row.cleanupPending,
	}
}

func (opening fixedAdmissionTargetOpening) sameAuthorityAtClosing(latest runnerRow) bool {
	if latest.version == opening.version && latest.operation == opening.operation {
		return true
	}
	// Two consecutive versions have exactly one atomic Runner update between
	// them. A grant, profile or session that changed and changed back requires
	// at least two versions. A scalar Worker read cannot establish this proof.
	if latest.version <= opening.version || latest.version-opening.version != 1 ||
		latest.operation == opening.operation || len(latest.rawProfile) == 0 ||
		opening.status != domain.RunnerStatusOnline || latest.status != opening.status ||
		latest.state != opening.state || latest.ownerID != opening.runner.OwnerUserID || latest.id != opening.runner.ID ||
		latest.hash != opening.hash || latest.sessionGeneration != opening.generation ||
		latest.cleanupPending != opening.cleanupPending ||
		latest.seenMS < opening.seenMS || latest.serverMS < opening.serverMS ||
		!slices.Equal(latest.shares, opening.runner.SharedProjectIDs) {
		return false
	}
	// A renewed expiry must not make an already expired opening session
	// appear valid during the project and account checks.
	if opening.expiresMS == 0 && latest.expiresMS != 0 ||
		opening.expiresMS != 0 && (latest.expiresMS < opening.expiresMS || latest.serverMS >= opening.expiresMS) {
		return false
	}
	return opening.profileDigest == sha256.Sum256(latest.rawProfile)
}

func (c *FixedAdmissionCoordinator) readSubmitTargetAccountActive(ctx context.Context, userID int64) (bool, error) {
	// Identity uses the same validated LOCAL_SERIAL account row. Only the
	// active state participates in admission; platform roles grant no bypass.
	identity, err := c.runners.accounts.readAccountIdentityCohort(ctx, userID)
	return identity.active, err
}

func (c *FixedAdmissionCoordinator) readTargetFence(ctx context.Context, runnerID string) (runnerRow, error) {
	return c.runners.readRunnerFence(ctx, runnerID)
}

func (c *FixedAdmissionCoordinator) readSubmitTargetRunner(ctx context.Context, runnerID string,
	timings *fixedAdmissionTargetTimings, waitStage int,
) (runnerRow, error) {
	// Opening and closing callers for a Runner read the same full authority.
	// Each call joins before its read starts, so a submitter that has passed
	// its opening and membership checks can only close on a fresh read.
	started := timings.startRunnerRead(ctx)
	read, err := c.submitTargetReads.Do(ctx, runnerID, c.readMeasuredTargetRunner)
	timings.recordRunnerRead(ctx, waitStage, started, read.timing)
	return read.row, err
}

func (c *FixedAdmissionCoordinator) readMeasuredTargetRunner(ctx context.Context, id string) (fixedAdmissionRunnerRead, error) {
	timing := startFixedAdmissionRunnerRead(ctx)
	row, err := c.runners.readRunnerRecordTimed(ctx, id, true, false, timing.cqlSample())
	return fixedAdmissionRunnerRead{row: row, timing: timing}, err
}

func (c *FixedAdmissionCoordinator) targetLimitWithReads(ctx context.Context, run domain.Run, reads fixedAdmissionTargetReads,
	timings *fixedAdmissionTargetTimings,
) (int, error) {
	target := run.ExecutionContext
	if !target.ExecutionPinned || target.ExecutionMode != domain.ExecutionModeRunner || !validRunnerID(target.ExecutionRunnerID) ||
		!validProjectID(target.ProjectID) || target.ResponsibleUserID <= 0 {
		return 0, runstore.ErrRunTargetDenied
	}
	sandbox := run.WorkflowSnapshot.SandboxSnapshot
	if sandbox == nil || !supportsFixedAdmissionSandbox(sandbox.Profile) {
		return 0, runstore.ErrRunTargetDenied
	}
	var opening fixedAdmissionTargetOpening
	for range maxRunnerCASAttempts {
		attemptStarted := timings.start()
		if opening.version == 0 {
			var err error
			opening, err = reads.opening(ctx, target.ExecutionRunnerID)
			timings.record(fixedTargetOpeningStage, attemptStarted)
			if errors.Is(err, runnerstore.ErrNotFound) {
				return 0, runstore.ErrRunTargetDenied
			}
			if err != nil {
				return 0, err
			}
		}
		runner := opening.runner
		if opening.state != runnerRegistryActive || runner.OwnerUserID <= 0 {
			return 0, runstore.ErrRunTargetDenied
		}
		started := timings.start()
		err := reads.checkProjectAndAccounts(ctx, target.ProjectID, target.ResponsibleUserID, runner)
		timings.record(fixedTargetProjectAccountsStage, started)
		if err != nil {
			return 0, err
		}
		started = timings.start()
		latest, err := reads.closing(ctx, runner.ID)
		timings.record(fixedTargetClosingStage, started)
		if errors.Is(err, runnerstore.ErrNotFound) {
			return 0, runstore.ErrRunTargetDenied
		}
		if err != nil {
			return 0, err
		}
		if latest.state != runnerRegistryActive {
			return 0, runstore.ErrRunTargetDenied
		}
		if !opening.sameAuthorityAtClosing(latest) {
			timings.record(fixedTargetRetryStage, attemptStarted)
			traceRunnerAuthorityRetry(ctx, opening, latest)
			opening = fixedAdmissionTargetOpening{}
			// Submit reads the full projection from the authoritative row. The
			// Worker's scalar fence still requires a fresh full opening read.
			if latest.profile.ID != "" {
				opening = fixedTargetOpeningProjection(latest)
			}
			continue
		}
		if latest.status != domain.RunnerStatusOnline || !latest.authorizedSession(opening.hash) || !opening.terminal ||
			!runner.SupportsNativeSandbox(sandbox.Profile.Driver) ||
			len(run.WorkflowSnapshot.ProjectCredentialIDs) > 0 && !runner.SupportsProjectCredentials() ||
			len(run.RepositoryContexts()) > 0 && (!runner.SupportsVerifiedGitCheckout() || !runner.SupportsReportedOutputs()) {
			return 0, runstore.ErrRunTargetUnavailable
		}
		if c.runs.familyHandoff && hasFamilySOP(run) {
			if !runner.SupportsFamilyTasks || !runner.SupportsRecoverableWorkspaceCleanup() {
				return 0, runstore.ErrRunTargetUnavailable
			}
		} else if isNativeChain(run) {
			_, gates, err := nativeChain(run)
			if err != nil || !c.runs.nativeCleanup || !runner.SupportsBoundScriptChain() || len(gates) > 0 && !c.runs.nativeApprovals {
				return 0, ErrFixedNativeScriptUnsupported
			}
		}
		if c.runs.nativeCleanup && !runner.SupportsBoundWorkspaceIdentity() {
			if _, err := fixedNativeScriptNode(run); err == nil {
				return 0, runstore.ErrRunTargetUnavailable
			}
		}
		return runner.RunLimit, nil
	}
	return 0, runnerstore.ErrRegistrationConflict
}

func (reads fixedAdmissionTargetReads) checkProjectAndAccounts(ctx context.Context, projectID string, actorID int64, runner domain.Runner) error {
	ctx, cancel := context.WithCancel(ctx)
	var accounts sync.WaitGroup
	defer func() {
		cancel()
		accounts.Wait()
	}()
	checkAccount := func(userID int64) <-chan error {
		checked := make(chan error, 1)
		accounts.Go(func() {
			active, err := reads.accountActive(ctx, userID)
			if err == nil && !active {
				err = runstore.ErrRunDispatchForbidden
			}
			checked <- err
		})
		return checked
	}
	// The project and account authorities occupy independent partitions.
	// Keep the result precedence independent of their completion order.
	actor := checkAccount(actorID)
	var owner <-chan error
	if runner.OwnerUserID != actorID {
		owner = checkAccount(runner.OwnerUserID)
	}
	project, found, err := reads.membership(ctx, projectID)
	if err != nil {
		return err
	}
	if !found || !runnerstore.WritableProject(project, projectID, actorID) {
		return runstore.ErrRunDispatchForbidden
	}
	if !runnerstore.SharedByWritableOwner(runner, project) {
		return runstore.ErrRunTargetDenied
	}
	if err := <-actor; err != nil {
		return err
	}
	if owner != nil {
		return <-owner
	}
	return nil
}

func supportsFixedAdmissionSandbox(profile domain.SandboxProfile) bool {
	return domain.ConversationSandboxDriver(profile.Driver) && profile.Driver != domain.SandboxDriverDocker &&
		!profile.Privileged && !profile.NetworkDisabled && !profile.ReadOnlyRootFS && domain.ValidateFrozenSandbox(profile) == nil
}
