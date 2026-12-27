// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	projectAutoQueueTable  = "mantis_execution_project_auto_queue"
	projectAutoGlobalScope = "pending"
	projectAutoBuckets     = 16
	projectAutoPageSize    = 24
	projectAutoStageWindow = 2 * commandTimeout
)

type projectAutoCandidate struct {
	projectID   string
	dispatchKey string
	runID       string
	queuedNS    int64
}

// ProjectAutoCursor walks a bounded page of the pending placement index. The
// project-local indexes are used separately to arbitrate a Runner's queue.
type ProjectAutoCursor struct {
	bucket   int
	queuedNS int64
	runID    string
}

func autoProjectScope(projectID string) string { return "project:" + projectID }

func projectAutoBucket(runID string) int {
	return int(sha256.Sum256([]byte(runID))[0]) % projectAutoBuckets
}

func (candidate projectAutoCandidate) bucket(scope string) int {
	if scope == projectAutoGlobalScope {
		return projectAutoBucket(candidate.runID)
	}
	return projectAutoBucket(candidate.projectID)
}

func (r *RunsRepo) stageProjectAutoCandidate(ctx context.Context, run domain.Run, dispatchKey string) error {
	if r.projectAutoQueue == "" || run.QueueEnteredAt.IsZero() {
		return ErrFixedRunAdmissionConflict
	}
	projectID := run.ExecutionContext.ProjectID
	candidate := projectAutoCandidate{projectID: projectID, runID: run.ID}
	stmt := "INSERT INTO " + r.projectAutoQueue + " (scope,bucket,queued_ns,run_id,project_id,dispatch_key) VALUES (?,?,?,?,?,?)"
	for _, scope := range []string{projectAutoGlobalScope, autoProjectScope(projectID)} {
		if err := r.query(ctx, stmt, scope, candidate.bucket(scope), run.QueueEnteredAt.UnixNano(), run.ID, projectID, dispatchKey).
			Consistency(gocql.LocalQuorum).Idempotent(true).Exec(); err != nil {
			return catalogFailure(ctx, "could not stage ScyllaDB project automatic dispatch")
		}
	}
	return nil
}

func (r *RunsRepo) removeProjectAutoCandidate(ctx context.Context, candidate projectAutoCandidate) error {
	stmt := "DELETE FROM " + r.projectAutoQueue + " WHERE scope=? AND bucket=? AND queued_ns=? AND run_id=?"
	for _, scope := range []string{autoProjectScope(candidate.projectID), projectAutoGlobalScope} {
		if err := r.query(ctx, stmt, scope, candidate.bucket(scope), candidate.queuedNS, candidate.runID).
			Consistency(gocql.LocalQuorum).Idempotent(true).Exec(); err != nil {
			return catalogFailure(ctx, "could not retire ScyllaDB project automatic dispatch candidate")
		}
	}
	return nil
}

func (r *RunsRepo) readProjectAutoCandidate(ctx context.Context, candidate projectAutoCandidate) (runCommand, bool, error) {
	address, err := commandAddress(candidate.runID)
	expected, keyErr := RunIDForDispatch(candidate.projectID, candidate.dispatchKey)
	if err != nil || keyErr != nil || expected != candidate.runID || candidate.queuedNS <= 0 ||
		!validProjectID(candidate.projectID) {
		return runCommand{}, false, ErrFixedRunAdmissionConflict
	}
	for range 4 {
		command, err := r.readCommand(ctx, address)
		if errors.Is(err, ErrRunFamilyOwnsExecution) {
			return runCommand{}, false, r.removeHandedOffProjectAutoCandidate(ctx, candidate)
		}
		if errors.Is(err, runstore.ErrRunDispatchNotFound) || err == nil && command.state == commandAbandoned {
			through := time.Now().Add(-projectAutoStageWindow).UnixNano()
			if candidate.queuedNS > through && command.autoAbandonedNS < candidate.queuedNS {
				return runCommand{}, false, nil
			}
			if command.autoAbandonedNS < candidate.queuedNS {
				fenced, err := r.fenceProjectAutoCandidate(ctx, address, command, candidate, through)
				if err != nil {
					return runCommand{}, false, err
				}
				if !fenced {
					continue // a submission or another fence won the command CAS
				}
			}
			return runCommand{}, false, r.removeProjectAutoCandidate(ctx, candidate)
		}
		if err != nil {
			return runCommand{}, false, err
		}
		if command.projectID != candidate.projectID || command.key != candidate.dispatchKey {
			return runCommand{}, false, ErrFixedRunAdmissionConflict
		}
		if command.state != commandActive || command.fixedAdmission == nil || command.fixedAdmission.Auto == nil ||
			command.run.QueueEnteredAt.UnixNano() != candidate.queuedNS || fixedRunEverStarted(command.run) ||
			domain.TerminalRunStatus(command.run.Status) {
			return runCommand{}, false, r.removeProjectAutoCandidate(ctx, candidate)
		}
		return command, true, nil
	}
	return runCommand{}, false, ErrFixedAdmissionConflict
}

// Only the queue projection is retired. The sealed original command proves
// the Runner grant even when the family head has not been installed yet.
func (r *RunsRepo) removeHandedOffProjectAutoCandidate(ctx context.Context, candidate projectAutoCandidate) error {
	source, handoff, err := r.readRunFamilyHandoff(ctx, candidate.runID)
	if err != nil {
		return err
	}
	root, err := source.root(handoff)
	if err != nil {
		return err
	}
	if source.project != candidate.projectID || source.key != candidate.dispatchKey ||
		root.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto || !fixedRunEverStarted(root) {
		return ErrFixedRunAdmissionConflict
	}
	return r.removeProjectAutoCandidate(ctx, candidate)
}

// The command-partition marker prevents a delayed INSERT from publishing an
// offer after its staged index is removed. A new API request can replace the
// marker by versioned CAS, using a queue coordinate beyond the fenced ones.
func (r *RunsRepo) fenceProjectAutoCandidate(ctx context.Context, address string, command runCommand, candidate projectAutoCandidate, through int64) (bool, error) {
	if through < candidate.queuedNS || command.version == math.MaxInt64 {
		return false, ErrFixedRunAdmissionConflict
	}
	if r.reportRuns != nil {
		if err := r.reportRuns.prepareCandidate(ctx, candidate.projectID, address); err != nil {
			return false, err
		}
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	stmt := "INSERT INTO " + r.table + " (command_id,project_id,dispatch_key,command_state,command_version,operation_id,project_auto_abandoned_ns)" +
		" VALUES (?,?,?,?,?,?,?) IF NOT EXISTS"
	args := []any{address, candidate.projectID, candidate.dispatchKey, commandAbandoned, int64(1), op, through}
	if command.state == commandAbandoned {
		stmt = "UPDATE " + r.table + " SET command_version=?,operation_id=?,project_auto_abandoned_ns=?" +
			" WHERE command_id=? IF command_version=? AND command_state=?"
		args = []any{command.version + 1, op, through, address, command.version, commandAbandoned}
	}
	applied, err := r.cas(ctx, stmt, args...)
	if err == nil {
		return applied, nil
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	proof, readErr := r.readCommandView(check, address, false)
	if readErr == nil && proof.state == commandAbandoned && proof.autoAbandonedNS >= candidate.queuedNS {
		return true, nil
	}
	return false, errors.Join(ErrRunCommitUnknown, err)
}

func olderProjectAutoRun(a, b domain.Run) bool {
	return b.ID == "" || a.QueueEnteredAt.Before(b.QueueEnteredAt) || a.QueueEnteredAt.Equal(b.QueueEnteredAt) && a.ID < b.ID
}

func (r *RunsRepo) projectAutoHead(ctx context.Context, projectID string) (runCommand, error) {
	stmt := "SELECT queued_ns,run_id,project_id,dispatch_key FROM " + r.projectAutoQueue + " WHERE scope=? AND bucket=? LIMIT ?"
	rows := r.query(ctx, stmt, autoProjectScope(projectID), projectAutoBucket(projectID), projectAutoPageSize).Consistency(gocql.LocalQuorum).Iter()
	var candidate projectAutoCandidate
	var count int
	for rows.Scan(&candidate.queuedNS, &candidate.runID, &candidate.projectID, &candidate.dispatchKey) {
		count++
		if candidate.projectID != projectID {
			return runCommand{}, errors.Join(ErrFixedRunAdmissionConflict, rows.Close())
		}
		command, found, err := r.readProjectAutoCandidate(ctx, candidate)
		if err != nil {
			return runCommand{}, errors.Join(err, rows.Close())
		}
		if found && (command.fixedAdmission.Held == nil || command.fixedAdmission.Auto.Retiring) {
			return command, rows.Close()
		}
	}
	if err := rows.Close(); err != nil {
		return runCommand{}, err
	}
	if count == projectAutoPageSize {
		// A bounded page could have cleaned old staging candidates. Resume
		// at the next current head on the next poll before selecting younger work.
		return runCommand{}, ErrFixedAdmissionConflict
	}
	return runCommand{}, nil
}

func (c *FixedAdmissionCoordinator) projectAutoWriter(ctx context.Context, run domain.Run) error {
	projectID, actor := run.ExecutionContext.ProjectID, run.ExecutionContext.ResponsibleUserID
	project, found, err := c.runners.projects.readMembership(ctx, projectID)
	if err != nil {
		return err
	}
	if !found || !runnerstore.WritableProject(project, projectID, actor) {
		return runstore.ErrRunDispatchForbidden
	}
	active, err := c.runners.runnerOwnerActive(ctx, actor)
	if err == nil && !active {
		return runstore.ErrRunDispatchForbidden
	}
	return err
}

func (c *FixedAdmissionCoordinator) fixedAdmissionPrecedes(ctx context.Context, fixed FixedAdmissionTicket, auto domain.Run) (bool, error) {
	address, err := commandAddress(fixed.RunID)
	if err != nil {
		return false, err
	}
	command, err := c.runs.readCommandHeader(ctx, address)
	if err != nil {
		return false, err
	}
	if command.state != commandActive || command.fixedAdmission == nil || command.fixedAdmission.RunnerID != fixed.RunnerID {
		return false, ErrFixedAdmissionConflict
	}
	return olderProjectAutoRun(command.run, auto), nil
}

type projectAutoTarget struct {
	runnerID string
	session  int64
	load     domain.RunnerLoad
}

func projectAutoEligibility(err error) bool {
	return permanentFixedAdmissionDenial(err) || errors.Is(err, runstore.ErrRunTargetUnavailable)
}

func (c *FixedAdmissionCoordinator) projectAutoTarget(ctx context.Context, run domain.Run) (projectAutoTarget, error) {
	project := run.ExecutionContext.ProjectID
	ids, err := c.runners.runnerScopeIDs(ctx, runnerProjectScope(project), 0)
	if err != nil {
		return projectAutoTarget{}, err
	}
	var best projectAutoTarget
	for _, id := range ids {
		selected := withProjectAutoRunner(run, id)
		limit, session, err := c.projectAutoRunnerAuthority(ctx, selected, 0)
		if projectAutoEligibility(err) {
			continue
		}
		if err != nil {
			return projectAutoTarget{}, err
		}
		load, err := c.queue.Load(ctx, id)
		if err != nil {
			return projectAutoTarget{}, err
		}
		if limit > 0 && load.OccupiedRuns >= limit {
			continue
		}
		if load.QueuedRuns != 0 {
			fixed, found, err := c.queue.Head(ctx, id)
			if err != nil {
				return projectAutoTarget{}, err
			}
			if found {
				older, err := c.fixedAdmissionPrecedes(ctx, fixed, run)
				if err != nil {
					return projectAutoTarget{}, err
				}
				if older {
					continue
				}
			}
		}
		if best.runnerID == "" || cmp.Or(cmp.Compare(load.OccupiedRuns, best.load.OccupiedRuns),
			cmp.Compare(load.QueuedRuns, best.load.QueuedRuns), strings.Compare(id, best.runnerID)) < 0 {
			best = projectAutoTarget{id, session, load}
		}
	}
	return best, nil
}

func (c *FixedAdmissionCoordinator) projectAutoRunnerAuthority(ctx context.Context, run domain.Run, session int64) (int, int64, error) {
	runnerID := run.ExecutionContext.ExecutionRunnerID
	before, err := c.readTargetFence(ctx, runnerID)
	if errors.Is(err, runnerstore.ErrNotFound) {
		return 0, 0, runstore.ErrRunTargetDenied
	}
	if err != nil {
		return 0, 0, err
	}
	if session != 0 && before.sessionGeneration != session {
		return 0, 0, runstore.ErrRunTargetUnavailable
	}
	limit, err := c.targetLimit(ctx, run)
	if err != nil {
		return 0, 0, err
	}
	final, err := c.readTargetFence(ctx, runnerID)
	if errors.Is(err, runnerstore.ErrNotFound) {
		return 0, 0, runstore.ErrRunTargetDenied
	}
	if err != nil {
		return 0, 0, err
	}
	if final.sessionGeneration != before.sessionGeneration || final.status != domain.RunnerStatusOnline || !final.authorizedSession(final.hash) {
		return 0, 0, runstore.ErrRunTargetUnavailable
	}
	return limit, final.sessionGeneration, nil
}

func (c *FixedAdmissionCoordinator) promoteProjectAuto(ctx context.Context, runnerID string) error {
	if !c.ProjectAutoAvailable() {
		return nil
	}
	runner, err := c.runners.readRunner(ctx, runnerID, true)
	if errors.Is(err, runnerstore.ErrNotFound) {
		return nil
	}
	if err != nil || runner.status != domain.RunnerStatusOnline || !runner.authorizedSession(runner.hash) {
		return err
	}
	var candidates []runCommand
	for _, projectID := range runner.shares {
		head, err := c.runs.projectAutoHead(ctx, projectID)
		if err != nil {
			return err
		}
		if head.run.ID != "" {
			candidates = append(candidates, head)
		}
	}
	slices.SortFunc(candidates, func(a, b runCommand) int {
		return cmp.Or(a.run.QueueEnteredAt.Compare(b.run.QueueEnteredAt), strings.Compare(a.run.ID, b.run.ID))
	})
	for _, next := range candidates {
		e := next.fixedAdmission
		if e.RunnerID != "" {
			if e.RunnerID == runnerID {
				return c.advanceProjectAutoPlacement(ctx, next)
			}
			continue
		}
		if err := c.projectAutoWriter(ctx, next.run); err != nil {
			if errors.Is(err, runstore.ErrRunDispatchForbidden) {
				return c.runs.denyProjectAuto(ctx, next.run.ID, e.Auto.Epoch)
			}
			return err
		}
		target, err := c.projectAutoTarget(ctx, next.run)
		if err != nil {
			return err
		}
		if target.runnerID != runnerID {
			continue
		}
		if err := c.runs.placeProjectAuto(ctx, next.run.ID, e.Auto.Epoch, runnerID, target.session); err != nil {
			return err
		}
		placed, err := c.runs.readCommand(ctx, next.address)
		if err != nil {
			return err
		}
		return c.advanceProjectAutoPlacement(ctx, placed)
	}
	return nil
}
