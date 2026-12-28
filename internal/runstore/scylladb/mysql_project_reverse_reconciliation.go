// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

// ScyllaMySQLReconciliationPlan is an independently reproducible assessment
// of the verified offline candidate. It does not claim that Runner rows
// were materialized or that either writer may resume.
type ScyllaMySQLReconciliationPlan struct {
	Kind                      string                                         `json:"kind"`
	Version                   int                                            `json:"version"`
	VerifiedStageSHA256       string                                         `json:"verifiedStageSha256"`
	CandidateIdentitySHA256   string                                         `json:"candidateIdentitySha256"`
	Source                    executionstorage.ScyllaMySQLReverseSourceProof `json:"source"`
	PlanSHA256                string                                         `json:"planSha256"`
	TerminalRunIDs            []string                                       `json:"terminalRunIds"`
	DormantRunners            int                                            `json:"dormantRunners"`
	RunnerSessionsToRetire    int                                            `json:"runnerSessionsToRetire"`
	TerminalRunnerTasks       int                                            `json:"terminalRunnerTasks"`
	RunnerEvents              int                                            `json:"runnerEvents"`
	ObservedRunTimelineEvents int                                            `json:"observedRunTimelineEvents"`
	NodeApprovals             int                                            `json:"nodeApprovals"`
	NeverLeasedCancellations  int                                            `json:"neverLeasedCancellations,omitempty"`
	RejectedCheckpoints       int                                            `json:"rejectedCheckpoints,omitempty"`
	CurrentCheckpoints        int                                            `json:"currentCheckpoints,omitempty"`
	NativeCleanupReceipts     int                                            `json:"nativeCleanupReceipts"`
	ReleasedQueueTickets      int                                            `json:"releasedQueueTickets"`
	RequiredTextWidths        map[string]int                                 `json:"requiredTextWidths"`
	NarrowTargetColumns       map[string]int                                 `json:"narrowTargetColumns"`
	RunTimePrecisionGaps      map[string]int                                 `json:"runTimePrecisionGaps"`
	RunnerEventPrecisionGaps  int                                            `json:"runnerEventPrecisionGaps"`
	RunnerEventDataOverflow   int                                            `json:"runnerEventDataOverflow"`
	BlockedBy                 []string                                       `json:"blockedBy"`
}

func PlanScyllaMySQLReconciliation(ctx context.Context, db *sql.DB, intent executionstorage.ScyllaMySQLReverseCandidateIntent,
	verifiedStageSHA256 string,
) (ScyllaMySQLReconciliationPlan, error) {
	var zero, plan ScyllaMySQLReconciliationPlan
	err := executionstorage.InspectScyllaMySQLReverseCandidate(ctx, db, intent, verifiedStageSHA256,
		func(ctx context.Context, tx *sql.Tx, receipt executionstorage.ScyllaMySQLReverseCandidateReceipt, native []executionstorage.ScyllaMySQLNativeRow) error {
			var err error
			plan, _, err = inspectScyllaMySQLReconciliation(ctx, tx, receipt, native, verifiedStageSHA256)
			return err
		})
	if err != nil {
		return zero, err
	}
	return plan, nil
}

func inspectScyllaMySQLReconciliation(ctx context.Context, tx *sql.Tx, receipt executionstorage.ScyllaMySQLReverseCandidateReceipt,
	native []executionstorage.ScyllaMySQLNativeRow, verifiedStageSHA256 string,
) (ScyllaMySQLReconciliationPlan, scyllaReconciliationEvidence, error) {
	plan := ScyllaMySQLReconciliationPlan{Kind: "scylladb-mysql-reconciliation-preflight", Version: 1, VerifiedStageSHA256: verifiedStageSHA256,
		CandidateIdentitySHA256: receipt.CandidateIdentitySHA256, Source: receipt.Source, TerminalRunIDs: []string{},
		RequiredTextWidths: make(map[string]int), NarrowTargetColumns: make(map[string]int), RunTimePrecisionGaps: make(map[string]int), BlockedBy: []string{}}
	archive, err := reconcileScyllaRunnerEvidence(plan.Source.ProjectID, native, &plan)
	if err != nil {
		return plan, archive, err
	}
	if err := verifyScyllaReconciliationSQL(ctx, tx, archive, &plan); err != nil {
		return plan, archive, err
	}
	plan.setReconciliationBlockers()
	plan.PlanSHA256, err = hashMySQLScyllaReport(plan)
	return plan, archive, err
}

func (plan *ScyllaMySQLReconciliationPlan) setReconciliationBlockers() {
	if len(plan.NarrowTargetColumns) != 0 {
		plan.BlockedBy = append(plan.BlockedBy, "runner-identity-width")
	}
	if len(plan.RunTimePrecisionGaps) != 0 {
		plan.BlockedBy = append(plan.BlockedBy, "run-timestamp-precision")
	}
	if plan.RunnerEventPrecisionGaps != 0 {
		plan.BlockedBy = append(plan.BlockedBy, "runner-event-timestamp-precision")
	}
	if plan.RunnerEventDataOverflow != 0 {
		plan.BlockedBy = append(plan.BlockedBy, "runner-event-text-capacity")
	}
	if plan.RejectedCheckpoints+plan.CurrentCheckpoints != 0 {
		plan.BlockedBy = append(plan.BlockedBy, "workspace-checkpoint-materialization", "workspace-checkpoint-runtime-restore")
	}
	if plan.NativeCleanupReceipts != 0 {
		plan.BlockedBy = append(plan.BlockedBy, "runner-cleanup-payload-readback")
	}
	if plan.RunnerSessionsToRetire != 0 {
		plan.BlockedBy = append(plan.BlockedBy, "runner-session-retirement")
	}
	if plan.DormantRunners+plan.TerminalRunnerTasks+plan.RunnerEvents != 0 {
		plan.BlockedBy = append(plan.BlockedBy, "runner-history-materialization")
	}
	slices.Sort(plan.BlockedBy)
}

type scyllaReconciliationRun struct {
	run         domain.Run
	key         string
	fingerprint string
	script      fixedNativeScriptEvidence
	neverLeased *FixedAdmissionTicket
	cleanup     fixedNativeCleanupEvidence
	approval    *fixedNativeApprovalEvidence
	issue       *scyllaIssueDispatchReceipt
	spans       []scyllaReverseScriptSpan
	cursor      int64
}

type scyllaReconciliationEvidence struct {
	checkpoints reverseCheckpointInventory
	runs        map[string]scyllaReconciliationRun
	runners     map[string]domain.Runner
	tasks       map[string]scyllaTaskRow
	events      map[string][]domain.RunnerTaskEvent
	tickets     map[string]FixedAdmissionTicket
}

func reconcileScyllaRunnerEvidence(project string, source []executionstorage.ScyllaMySQLNativeRow,
	plan *ScyllaMySQLReconciliationPlan,
) (scyllaReconciliationEvidence, error) {
	var result scyllaReconciliationEvidence
	result.runs = make(map[string]scyllaReconciliationRun)
	result.runners = make(map[string]domain.Runner)
	result.tasks = make(map[string]scyllaTaskRow)
	result.events = make(map[string][]domain.RunnerTaskEvent)
	result.tickets = make(map[string]FixedAdmissionTicket)
	evidence := scyllaReverseArchive{byTable: map[string][]ScyllaMySQLReverseNativeRow{}}
	for _, entry := range source {
		switch entry.Table {
		case accountsTable, projectTable, runCommandTable, checkpointArchiveChunkTable:
			evidence.byTable[entry.Table] = append(evidence.byTable[entry.Table], ScyllaMySQLReverseNativeRow(entry))
		}
	}
	checkpoints, err := evidence.verifyCheckpoints(project)
	if err != nil {
		return result, err
	}
	result.checkpoints = checkpoints
	plan.RejectedCheckpoints, plan.CurrentCheckpoints = checkpoints.rejected, checkpoints.current
	var issues *scyllaReverseNativeIssueHistory
	report := executionstorage.IsScyllaMySQLReverseReportFormat(plan.Source.Format)
	if plan.Source.Format == executionstorage.ScyllaMySQLReverseNativeIssueFormat || report {
		var rows []ScyllaMySQLReverseNativeRow
		for _, entry := range source {
			if entry.Table == issueContentTable {
				rows = append(rows, ScyllaMySQLReverseNativeRow(entry))
			}
		}
		issues = newScyllaReverseNativeIssueHistory()
		issues.allowEmpty = report
		// The stage receipt already binds the entire archive and original Issue anchors.
		if err := issues.readArchive(project, rows, nil); err != nil {
			return result, err
		}
	}
	for _, entry := range source {
		row := ScyllaMySQLReverseNativeRow(entry)
		switch row.Table {
		case runCommandTable:
			if len(row.cell("mysql_dispatch_origin")) != 0 {
				continue // the original SQL history stayed in the frozen baseline
			}
			var issue *scyllaIssueDispatchReceipt
			if issues != nil {
				if receipt, found := issues.byRun[runIDPrefix+row.text("command_id")]; found {
					issue = &receipt
				}
			}
			item, err := readScyllaReconciliationRunWithCheckpoints(project, row, issue, checkpoints)
			if err != nil {
				return result, err
			}
			if issue != nil {
				delete(issues.byRun, item.run.ID)
			}
			result.runs[item.run.ID] = item
		case runnerRegistryTable:
			profile, hadSession, err := readScyllaReconciliationDormantRunner(project, row)
			if err != nil {
				return result, err
			}
			result.runners[profile.ID] = profile
			if hadSession {
				plan.RunnerSessionsToRetire++
			}
		case taskAuthorityTable:
			id, cursor := row.text("task_id"), row.number("cursor")
			switch {
			case cursor == 0:
				task, err := readScyllaReconciliationTask(row)
				if err != nil || task.id != id {
					return result, errors.New("ScyllaDB reverse reconciliation found an unsettled Runner task")
				}
				result.tasks[id] = task
			case cursor > 0:
				event, err := decodeScyllaReverseTaskEvent(cursor, row.cell("event_payload"))
				if err != nil {
					return result, err
				}
				result.events[id] = append(result.events[id], event)
			}
		case fixedAdmissionQueueTable:
			switch row.number("kind") {
			case fixedAdmissionHeadKind:
				var head fixedAdmissionHeadPayload
				if row.number("occupied") != 0 || json.Unmarshal(row.cell("receipt"), &head) != nil || head.Queued != 0 {
					return result, errors.New("ScyllaDB reverse reconciliation cannot import occupied Runner capacity")
				}
			case fixedAdmissionTicketKind:
				id := row.text("run_id")
				ticket, err := decodeFixedAdmissionTicket(row.cell("receipt"), row.text("runner_id"), id, row.number("version"))
				if err != nil || !verifyRunTicket(ticket, FixedAdmissionReleased) || result.tickets[id].RunID != "" {
					return result, errors.New("ScyllaDB reverse reconciliation found an unsettled or repeated Runner queue ticket")
				}
				result.tickets[id] = ticket
			case fixedAdmissionOperationKind:
				// Source-local historical operation receipts remain bound to the archive.
			default:
				return result, errors.New("ScyllaDB reverse reconciliation found queued admission authority")
			}
		case taskActiveTable, taskQueueTable, engineInstanceTable:
			return result, errors.New("ScyllaDB reverse reconciliation cannot import live Runner work or a registered runtime")
		}
	}
	if issues != nil && len(issues.byRun) != 0 {
		return result, errors.New("ScyllaDB reverse reconciliation has a native Issue receipt without its settled Run")
	}
	if err := result.bindRunnerEvidence(plan); err != nil {
		return result, err
	}
	return result, nil
}

func readScyllaReconciliationDormantRunner(project string, row ScyllaMySQLReverseNativeRow) (domain.Runner, bool, error) {
	id, status, hash := row.text("runner_id"), row.text("runner_status"), row.text("session_hash")
	owner, created, updated := row.number("owner_user_id"), row.number("created_ms"), row.number("updated_ms")
	seen, expiry, generation := row.number("last_seen_ms"), row.number("session_expires_ms"), row.number("session_generation")
	pending, operation := row.cell("cleanup_pending"), row.cell("operation_id")
	var profile domain.Runner
	var shares []string
	if !validRunnerID(id) || owner <= 0 || row.text("runner_state") != runnerRegistryActive ||
		status != domain.RunnerStatusOnline && status != domain.RunnerStatusOffline ||
		row.number("row_version") <= 0 || len(operation) != 16 || bytes.Equal(operation, make([]byte, 16)) ||
		len(pending) != 1 || pending[0] != 0 || len(row.cell("worker_claim_guard")) != 0 ||
		created <= 0 || updated < created || seen < 0 || expiry < 0 || generation < 0 ||
		json.Unmarshal(row.cell("profile"), &profile) != nil || profile.ID != id || profile.OwnerUserID != owner ||
		profile.MaxConcurrency < 1 || profile.RunLimit < 0 ||
		json.Unmarshal(row.cell("shares"), &shares) != nil || shares == nil || len(shares) > 1 || len(shares) == 1 && shares[0] != project {
		return domain.Runner{}, false, errors.New("ScyllaDB reverse reconciliation found a Runner outside its settled project scope")
	}
	digest, valid := runnerDigest(hash)
	if hash != "" && (!valid || digest != hash || generation == 0) || hash == "" && (expiry != 0 || generation != 0) {
		return domain.Runner{}, false, errors.New("ScyllaDB reverse reconciliation found inconsistent old Runner session evidence")
	}
	profile.SharedProjectIDs = shares
	profile.Status = domain.RunnerStatusOffline
	profile.CreatedAt, profile.UpdatedAt = time.UnixMilli(created).UTC(), time.UnixMilli(updated).UTC()
	profile.LastSeenAt = runnerTimePointer(seen)
	profile.SessionTokenHash, profile.SessionExpiresAt = "", nil
	return profile, hash != "", nil
}

func readScyllaReconciliationRun(project string, row ScyllaMySQLReverseNativeRow, issue *scyllaIssueDispatchReceipt) (scyllaReconciliationRun, error) {
	return readScyllaReconciliationRunWithCheckpoints(project, row, issue, reverseCheckpointInventory{})
}

func readScyllaReconciliationRunWithCheckpoints(project string, row ScyllaMySQLReverseNativeRow, issue *scyllaIssueDispatchReceipt, checkpoints reverseCheckpointInventory) (scyllaReconciliationRun, error) {
	return readScyllaReconciliationRunState(project, row, issue, checkpoints, commandActive)
}

func readScyllaReconciliationRunState(project string, row ScyllaMySQLReverseNativeRow, issue *scyllaIssueDispatchReceipt,
	checkpoints reverseCheckpointInventory, state string,
) (scyllaReconciliationRun, error) {
	var out scyllaReconciliationRun
	var admission fixedRunAdmissionEvidence
	out.key, out.fingerprint, out.issue = row.text("dispatch_key"), row.text("fingerprint"), issue
	script, scriptErr := readFixedNativeScriptEvidence(row.cell("native_script"))
	if (script.lastReworkCheckpoint() != nil) != checkpoints.runs[runIDPrefix+row.text("command_id")] || len(row.cell("native_checkpoint")) != 0 && script.lastReworkCheckpoint() == nil {
		return out, errScyllaReverseCheckpointHistory
	}
	out.script = script
	address, err := scyllaReconciliationRunAddress(project, out.key, issue)
	generation := row.number("lease_generation")
	if err != nil || address != runIDPrefix+row.text("command_id") || !validMySQLHistorySHA256(out.fingerprint) ||
		row.text("project_id") != project || row.text("command_state") != state || row.text("lease_owner") != "" ||
		row.number("lease_until_ms") != 0 || generation < 0 || generation > math.MaxInt ||
		decodeRunGraph(row.cell("run_payload"), &out.run) != nil || out.run.ID != address ||
		!domain.TerminalRunStatus(out.run.Status) || row.text("run_status") != out.run.Status ||
		out.run.OwnerInstanceID != "" || out.run.Generation != 0 || !out.run.LeaseUntil.IsZero() ||
		out.run.AdmissionState != FixedAdmissionReleased || out.run.ExecutionContext.ProjectID != project ||
		json.Unmarshal(row.cell("fixed_admission"), &admission) != nil || admission.Auto != nil || admission.Settled == nil || !verifyRunTicket(*admission.Settled, FixedAdmissionReleased) ||
		scriptErr != nil || out.script.Result == nil || out.script.Result.RunnerLeaseExpired ||
		out.script.RunnerID != out.run.ExecutionContext.ExecutionRunnerID {
		return out, errors.New("ScyllaDB reverse reconciliation has an unproved terminal Run, cleanup or admission release")
	}
	if issue != nil && !validateScyllaReverseNativeIssueRun(*issue, runCommand{
		projectID: project, key: out.key, fingerprint: out.fingerprint, run: out.run,
	}) {
		return out, errors.New("ScyllaDB reverse reconciliation cannot match the settled Run to its exact native Issue receipt")
	}
	// Generation is authoritative in the native lease columns, outside the Run graph.
	out.run.Generation = int(generation)
	if len(row.cell("native_cleanup")) == 0 {
		if err := checkScyllaReverseCancellation(out.run, row); err != nil {
			return out, err
		}
		out.neverLeased = admission.Settled
	} else if out.script.Result.RunnerAttempt == 0 || json.Unmarshal(row.cell("native_cleanup"), &out.cleanup) != nil || !out.cleanup.authorizesReleased(*admission.Settled) || out.cleanup.Source != *out.script.Result ||
		out.cleanup.Held.RunID != out.run.ID ||
		out.cleanup.Held.RunnerID != out.script.RunnerID || out.run.WorkspaceCleanedAt.UnixMilli() != out.cleanup.Receipt.CompletedMS {
		return out, errors.New("ScyllaDB reverse reconciliation has an unproved native cleanup receipt")
	}
	if raw := row.cell("native_approval"); len(raw) != 0 {
		var approval fixedNativeApprovalEvidence
		if err := json.Unmarshal(raw, &approval); err != nil || approval.Decision == nil || approval.TaskID != out.script.TaskID || approval.Source != *out.script.Result {
			return out, errors.New("ScyllaDB reverse reconciliation found unresolved native approval authority")
		}
		out.approval = &approval
	}
	if len(out.script.Reworks) != 0 {
		command := runCommand{run: out.run, nativeScript: &out.script, nativeApproval: out.approval, workspaceCleanup: &out.cleanup}
		if checkScyllaReverseRework(command, row.cell("native_script"), checkpoints) != nil {
			return out, errors.New("ScyllaDB reverse reconciliation found unproved rework and approval history")
		}
	}
	if isChainTask(out.script.TaskID) {
		command := runCommand{state: commandActive, address: row.text("command_id"), projectID: project,
			run: out.run, nativeScript: &out.script, nativeApproval: out.approval, workspaceCleanup: &out.cleanup}
		command.fixedAdmission, err = decodeFixedRunAdmission(row.cell("fixed_admission"), command, true)
		if err != nil || len(row.cell("native_checkpoint")) != 0 {
			return out, errors.New("ScyllaDB reverse reconciliation could not bind Shell chain admission and workspace evidence")
		}
		command.workerClaim, err = decodeWorkerClaimEvidence(row.cell("worker_claim"), row.number("worker_claim_until_ms"), command)
		if err != nil {
			return out, err
		}
		if _, err := decodeFixedNativeScriptEvidence(row.cell("native_script"), command, true); err != nil {
			return out, err
		}
		if err := checkScyllaReverseChain(command, row.cell("native_script")); err != nil {
			return out, err
		}
	}
	out.spans, out.cursor, err = scyllaReverseScriptSpans(out.script)
	if err != nil {
		return out, err
	}
	return out, nil
}

func scyllaReconciliationRunAddress(project, key string, issue *scyllaIssueDispatchReceipt) (string, error) {
	if issue == nil {
		return RunIDForDispatch(project, key)
	}
	if issue.Intent.ProjectID != project || issue.Intent.RunDispatchKey() != key {
		return "", errors.New("ScyllaDB reverse reconciliation cannot match the private dispatch command to its native Issue receipt")
	}
	return runIDForCommand(project, key)
}

func readScyllaReconciliationTask(row ScyllaMySQLReverseNativeRow) (scyllaTaskRow, error) {
	state := scyllaTaskRow{id: row.text("task_id"), runner: row.text("runner_id"), run: row.text("run_id"), node: row.text("node_id"),
		provider: row.text("provider"), status: row.text("task_status"), desired: row.text("desired_state"), owner: row.text("lease_owner"),
		attempt: int(row.number("attempt")), maxAttempts: int(row.number("max_attempts")), completed: row.number("completed_ms"),
		created: row.number("created_ms"), updated: row.number("updated_ms"), started: row.number("started_ms"),
		version: row.number("task_version"), eventCursor: row.number("event_cursor"), input: row.cell("input_payload"), result: row.cell("result_payload")}
	copy(state.operation[:], row.cell("operation_id"))
	leaseExpired := row.cell("lease_expired")
	if state.id == "" || state.owner != "" || row.number("lease_until_ms") > 0 || len(leaseExpired) != 1 || leaseExpired[0] != 0 || !state.terminal() ||
		state.provider != "terminal" || state.version <= 0 || state.eventCursor < 0 || state.attempt < 0 || state.attempt > state.maxAttempts ||
		state.attempt == 0 && (row.number("lease_until_ms") != 0 || !state.neverLeasedCancellation()) ||
		state.completed <= 0 || state.operation == (gocql.UUID{}) {
		return scyllaTaskRow{}, errors.New("ScyllaDB reverse reconciliation found live or unsupported Runner task authority")
	}
	return state, nil
}

func (e scyllaReconciliationEvidence) bindRunnerEvidence(plan *ScyllaMySQLReconciliationPlan) error {
	seenRunners, seenTasks := make(map[string]bool), make(map[string]bool)
	for _, id := range slices.Sorted(maps.Keys(e.runs)) {
		item := e.runs[id]
		runner, ok := e.runners[item.script.RunnerID]
		if !ok || runner.OwnerUserID != item.run.ExecutionContext.ResponsibleUserID && !runner.SharedWithProject(plan.Source.ProjectID) {
			return errors.New("ScyllaDB reverse reconciliation could not bind the Runner to the project")
		}
		cleanup := e.tasks[item.cleanup.TaskID]
		if item.neverLeased != nil {
			if *item.neverLeased != e.tickets[id] || len(item.spans) != 1 || item.cleanup.Receipt != nil {
				return errors.New("ScyllaDB reverse reconciliation found an inconsistent never-leased release")
			}
		} else if !item.cleanup.authorizesReleased(e.tickets[id]) || cleanup.attempt < 1 ||
			cleanup.run != id || cleanup.runner != runner.ID || cleanup.node != "" || cleanup.version != item.cleanup.Receipt.TaskVersion ||
			cleanup.operation != item.cleanup.Receipt.TaskOperation || cleanup.completed != item.cleanup.Receipt.CompletedMS ||
			seenTasks[cleanup.id] {
			return errors.New("ScyllaDB reverse reconciliation could not reconcile the exact terminal Runner tasks and cleanup receipt")
		}
		states := make([]scyllaTaskRow, 0, len(item.spans)+1)
		for _, span := range item.spans {
			state := e.tasks[span.taskID]
			if state.run != id || state.runner != runner.ID || state.id == cleanup.id || seenTasks[state.id] || !span.matchesTask(state) {
				return errors.New("ScyllaDB reverse reconciliation could not prove every exact terminal Runner script receipt")
			}
			task, err := state.task()
			if err != nil {
				return err
			}
			if item.neverLeased != nil {
				if !state.neverLeasedCancellation() || state.created != span.script.PreparedMS {
					return errors.New("ScyllaDB reverse reconciliation could not prove the never-leased task")
				}
			} else if state.attempt < 1 {
				return errors.New("ScyllaDB reverse reconciliation found cleanup without a Runner attempt")
			} else if err := span.checkContinuedTask(item.run, state, task, item.script, item.cleanup.WorkspaceIdentity); err != nil {
				return err
			}
			seenTasks[state.id] = true
			states = append(states, state)
		}
		if item.neverLeased != nil {
			plan.NeverLeasedCancellations++
		} else {
			states = append(states, cleanup)
			task, err := cleanup.task()
			if err != nil {
				return err
			}
			if task.Action != domain.RunnerTaskActionCleanupRun || task.Outputs == nil ||
				task.ExpectedWorkspaceIdentity != item.cleanup.WorkspaceIdentity || task.WorkspaceCleanupGeneration != item.cleanup.RecoveryGeneration ||
				!validNativeCleanupSuccess(task, task.ExitCode, task.Outputs) || task.Outputs.WorkspaceCleanupWitness != item.cleanup.Receipt.WorkspaceCleanupWitness {
				return errors.New("ScyllaDB reverse reconciliation could not prove the exact workspace cleanup task result")
			}
			plan.NativeCleanupReceipts++
		}
		for _, state := range states {
			var last int64
			for _, event := range e.events[state.id] {
				if event.Seq > state.eventCursor {
					return errors.New("ScyllaDB reverse reconciliation has Runner events beyond a terminal cursor")
				}
				last = max(last, event.Seq)
				plan.RunnerEvents++
				if event.Ts.Nanosecond()%1000 != 0 {
					plan.RunnerEventPrecisionGaps++
				}
				plan.observeWidth("runner_task_events.task_id", state.id)
				plan.observeWidth("runner_task_events.type", event.Type)
			}
			if last != state.eventCursor {
				return errors.New("ScyllaDB reverse reconciliation is missing the terminal Runner event cursor")
			}
			plan.observeWidth("runner_tasks.id", state.id)
			plan.observeWidth("runner_tasks.runner_id", runner.ID)
			seenTasks[state.id] = true
		}
		seenRunners[runner.ID] = true
		plan.observeWidth("runners.id", runner.ID)
		plan.TerminalRunIDs = append(plan.TerminalRunIDs, id)
		plan.ReleasedQueueTickets++
		plan.NodeApprovals += len(reverseChainApprovals(item.script, item.approval))
	}
	if len(seenRunners) != len(e.runners) || len(seenTasks) != len(e.tasks) || len(e.tickets) != len(e.runs) {
		return errors.New("ScyllaDB reverse reconciliation contains detached Runner identities or task authorities")
	}
	for id := range e.events {
		if !seenTasks[id] {
			return errors.New("ScyllaDB reverse reconciliation contains detached Runner event history")
		}
	}
	plan.DormantRunners, plan.TerminalRunnerTasks = len(seenRunners), len(seenTasks)
	return nil
}

func (plan *ScyllaMySQLReconciliationPlan) observeWidth(field, value string) {
	plan.RequiredTextWidths[field] = max(plan.RequiredTextWidths[field], utf8.RuneCountInString(value))
}

func verifyScyllaReconciliationSQL(ctx context.Context, tx *sql.Tx, e scyllaReconciliationEvidence, plan *ScyllaMySQLReconciliationPlan) error {
	for _, field := range slices.Sorted(maps.Keys(plan.RequiredTextWidths)) {
		table, column, _ := strings.Cut(field, ".")
		var capacity int
		if err := tx.QueryRowContext(ctx, `SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME=?`, table, column).Scan(&capacity); err != nil {
			return errors.New("ScyllaDB reverse reconciliation could not audit the target Runner text widths")
		}
		if need := plan.RequiredTextWidths[field]; capacity < need {
			plan.NarrowTargetColumns[field] = need
		}
	}
	if plan.RunnerEvents != 0 {
		var limit int64
		if err := tx.QueryRowContext(ctx, `SELECT CHARACTER_OCTET_LENGTH FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='runner_task_events' AND COLUMN_NAME='data'`).Scan(&limit); err != nil || limit <= 0 {
			return errors.New("ScyllaDB reverse reconciliation could not audit the target Runner event text capacity")
		}
		for _, events := range e.events {
			for _, event := range events {
				if int64(len(event.Data)) > limit {
					plan.RunnerEventDataOverflow++
				}
			}
		}
	}
	for _, id := range plan.TerminalRunIDs {
		item := e.runs[id]
		if err := checkScyllaReconciliationRunSQL(ctx, tx, item, plan); err != nil {
			return err
		}
		for _, span := range item.spans {
			timeline := span.timeline(item.run)
			for _, event := range e.events[span.taskID] {
				if err := checkScyllaReconciliationEventSQL(ctx, tx, timeline, event); err != nil {
					return err
				}
				plan.ObservedRunTimelineEvents++
			}
		}
	}
	return nil
}

func checkScyllaReconciliationRunSQL(ctx context.Context, tx *sql.Tx, item scyllaReconciliationRun, plan *ScyllaMySQLReconciliationPlan) error {
	var created, updated, queued, cleaned sql.NullTime
	var status, admission, owner string
	var lease sql.NullTime
	var generation, logCursor, telemetryCursor int64
	err := tx.QueryRowContext(ctx, `SELECT status,admission_state,owner_instance_id,lease_until,execution_generation,log_sequence,telemetry_sequence,
		created_at,updated_at,queue_entered_at,workspace_cleaned_at FROM runs WHERE BINARY id=?`, item.run.ID).
		Scan(&status, &admission, &owner, &lease, &generation, &logCursor, &telemetryCursor, &created, &updated, &queued, &cleaned)
	if err != nil || status != item.run.Status || admission != FixedAdmissionReleased || owner != "" || lease.Valid || generation != int64(item.run.Generation) ||
		logCursor != item.cursor || telemetryCursor != logCursor {
		return errors.New("ScyllaDB reverse reconciliation SQL Run lost its terminal ownership, release or event cursor")
	}
	for _, pair := range []struct {
		name   string
		sql    sql.NullTime
		native time.Time
	}{{"created_at", created, item.run.CreatedAt}, {"updated_at", updated, item.run.UpdatedAt},
		{"queue_entered_at", queued, item.run.QueueEnteredAt}, {"workspace_cleaned_at", cleaned, item.run.WorkspaceCleanedAt}} {
		if err := checkScyllaReconciliationDate(plan, "runs."+pair.name, pair.native, pair.sql); err != nil {
			return err
		}
	}
	if err := checkScyllaReconciliationDispatchSQL(ctx, tx, item, plan); err != nil {
		return err
	}
	if item.neverLeased != nil {
		var nodeStatus string
		var attempt int
		var payload []byte
		node := item.run.Nodes[item.script.NodeID]
		expected, err := json.Marshal(node)
		if cleaned.Valid || node == nil || err != nil || tx.QueryRowContext(ctx,
			`SELECT status,attempt,payload FROM run_nodes WHERE BINARY run_id=? AND BINARY node_id=?`, item.run.ID, item.script.NodeID).
			Scan(&nodeStatus, &attempt, &payload) != nil || nodeStatus != node.Status || attempt != node.Attempt || !sameMySQLScyllaJSON(payload, expected) {
			return errors.New("ScyllaDB reverse reconciliation SQL history changed a never-leased cancellation")
		}
	}
	chain := isChainTask(item.script.TaskID)
	if chain {
		if err := checkScyllaReconciliationChainNodes(ctx, tx, item.run); err != nil {
			return err
		}
	}
	if err := checkScyllaReconciliationEventsAndArtifacts(ctx, tx, item.run, plan, chain || item.neverLeased != nil || len(item.script.Reworks) != 0); err != nil {
		return err
	}
	for _, approval := range reverseChainApprovals(item.script, item.approval) {
		var body []byte
		var node domain.NodeRun
		if err := tx.QueryRowContext(ctx, `SELECT payload FROM run_nodes WHERE BINARY run_id=? AND BINARY node_id=?`, item.run.ID, approval.NodeID).
			Scan(&body); err != nil || json.Unmarshal(body, &node) != nil || node.Approval == nil || *node.Approval != approval.Decision.Approver {
			return errors.New("ScyllaDB reverse reconciliation SQL node lost its exact approval authority")
		}
		if chain {
			var login string
			if err := tx.QueryRowContext(ctx, `SELECT login_name FROM users WHERE id=?`, approval.Decision.Approver.UserID).Scan(&login); err != nil {
				return errors.New("ScyllaDB reverse reconciliation lost the original MySQL Shell chain approver")
			}
			stored, valid := accountLogin(login)
			expected, _ := accountLogin(approval.Decision.Approver.Login)
			if !valid || stored != expected {
				return errors.New("ScyllaDB reverse reconciliation changed the original MySQL Shell chain approver")
			}
		}
		artifact := approval.artifact(item.run.ID)
		var blobID, digest string
		var size int64
		if err := tx.QueryRowContext(ctx, `SELECT blob_id,sha256,size_bytes FROM run_artifacts WHERE BINARY id=? AND BINARY run_id=? AND BINARY node_id=?`,
			artifact.ID, artifact.RunID, artifact.NodeID).Scan(&blobID, &digest, &size); err != nil || blobID != artifact.BlobID || digest != artifact.SHA256 || size != artifact.Size {
			return errors.New("ScyllaDB reverse reconciliation SQL history lost the linked approval artifact")
		}
	}
	for _, past := range item.script.Reworks {
		var login string
		if err := tx.QueryRowContext(ctx, `SELECT login_name FROM users WHERE id=?`, past.Decision.UserID).Scan(&login); err != nil {
			return errors.New("ScyllaDB reverse reconciliation lost the original MySQL rejection actor")
		}
		stored, valid := accountLogin(login)
		expected, _ := accountLogin(past.Decision.Login)
		if !valid || stored != expected {
			return errors.New("ScyllaDB reverse reconciliation changed the original MySQL rejection actor")
		}
	}
	return nil
}

func checkScyllaReconciliationChainNodes(ctx context.Context, tx *sql.Tx, run domain.Run) error {
	rows, err := tx.QueryContext(ctx, `SELECT node_id,status,attempt,payload FROM run_nodes WHERE BINARY run_id=?`, run.ID)
	if err != nil {
		return err
	}
	defer rows.Close()
	var count int
	for rows.Next() {
		var id, status string
		var attempt int
		var body []byte
		if err := rows.Scan(&id, &status, &attempt, &body); err != nil {
			return err
		}
		node := run.Nodes[id]
		expected, err := json.Marshal(node)
		if node == nil || status != node.Status || attempt != node.Attempt || err != nil || !sameMySQLScyllaJSON(body, expected) {
			return errors.New("ScyllaDB reverse reconciliation changed a Shell chain node")
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count != len(run.Nodes) {
		return errors.New("ScyllaDB reverse reconciliation lost Shell chain nodes")
	}
	return nil
}

func checkScyllaReconciliationDispatchSQL(ctx context.Context, tx *sql.Tx, item scyllaReconciliationRun, plan *ScyllaMySQLReconciliationPlan) error {
	if item.issue != nil {
		return checkScyllaReconciliationIssueDispatchSQL(ctx, tx, item)
	}
	var fingerprint, runID string
	var dispatchCreated sql.NullTime
	if err := tx.QueryRowContext(ctx, `SELECT fingerprint,run_id,created_at FROM run_dispatch_keys WHERE BINARY project_id=? AND BINARY dispatch_key=?`,
		plan.Source.ProjectID, item.key).Scan(&fingerprint, &runID, &dispatchCreated); err != nil || fingerprint != item.fingerprint || runID != item.run.ID {
		return errors.New("ScyllaDB reverse reconciliation SQL history lost its closed dispatch identity")
	}
	return checkScyllaReconciliationDate(plan, "run_dispatch_keys.created_at", item.run.CreatedAt, dispatchCreated)
}

func checkScyllaReconciliationIssueDispatchSQL(ctx context.Context, tx *sql.Tx, item scyllaReconciliationRun) error {
	receipt := *item.issue
	task, reservation := scyllaReverseSQLIssueTask(receipt, item.run)
	var published bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM run_dispatch_keys
		WHERE BINARY run_id=? OR (BINARY project_id=? AND BINARY dispatch_key=?))`,
		item.run.ID, receipt.Intent.ProjectID, item.key).Scan(&published); err != nil || published {
		return errors.New("ScyllaDB reverse reconciliation found a public SQL key for a private Issue dispatch")
	}
	expectedTask, err := json.Marshal(task)
	if err != nil {
		return err
	}
	var issueID, runID, status string
	var payload []byte
	var updated sql.NullTime
	if err := tx.QueryRowContext(ctx, `SELECT issue_id,run_id,status,payload,updated_at FROM tasks WHERE BINARY id=?`, task.ID).
		Scan(&issueID, &runID, &status, &payload, &updated); err != nil || issueID != task.IssueID ||
		runID != task.RunID || status != task.Status || !sameMySQLScyllaJSON(payload, expectedTask) ||
		!updated.Valid || !updated.Time.Equal(task.UpdatedAt.Truncate(time.Microsecond)) {
		return errors.New("ScyllaDB reverse reconciliation SQL history lost the exact settled Issue Task")
	}
	expectedReservation, err := json.Marshal(reservation)
	if err != nil {
		return err
	}
	var sequence, actor int64
	var projectID, workflowID, state, reason, finished string
	if err := tx.QueryRowContext(ctx, `SELECT issue_id,issue_sequence,project_id,workflow_id,state,run_id,actor_id,reason,finished_at,reservation
		FROM issue_dispatch_attempts WHERE BINARY task_id=? AND generation=?`, task.ID, task.DispatchGeneration).
		Scan(&issueID, &sequence, &projectID, &workflowID, &state, &runID, &actor, &reason, &finished, &payload); err != nil ||
		issueID != task.IssueID || sequence <= 0 || projectID != receipt.Intent.ProjectID || workflowID != task.WorkflowID ||
		state != "started" || runID != task.RunID || actor != 0 || reason != "" ||
		finished != item.run.CreatedAt.UTC().Format(time.RFC3339Nano) || !sameMySQLScyllaJSON(payload, expectedReservation) {
		return errors.New("ScyllaDB reverse reconciliation SQL history lost the exact native Issue dispatch attempt")
	}
	return nil
}

func checkScyllaReconciliationDate(plan *ScyllaMySQLReconciliationPlan, field string, native time.Time, stored sql.NullTime) error {
	if !stored.Valid && native.IsZero() || stored.Valid && stored.Time.Equal(native) {
		return nil
	}
	if !stored.Valid || !stored.Time.Equal(native.Truncate(time.Microsecond)) {
		return fmt.Errorf("ScyllaDB reverse reconciliation SQL timestamp %s differs from its exact projection", field)
	}
	plan.RunTimePrecisionGaps[field]++
	return nil
}

func checkScyllaReconciliationEventsAndArtifacts(ctx context.Context, tx *sql.Tx, run domain.Run, plan *ScyllaMySQLReconciliationPlan, verifyPayload bool) error {
	rows, err := tx.QueryContext(ctx, `SELECT seq,event_id,ts,node_id,type,message,payload FROM run_events WHERE BINARY run_id=? ORDER BY seq`, run.ID)
	if err != nil {
		return err
	}
	defer rows.Close()
	var count int
	for rows.Next() {
		var seq int
		var id string
		var node, kind, message sql.NullString
		var payload []byte
		var at sql.NullTime
		if err := rows.Scan(&seq, &id, &at, &node, &kind, &message, &payload); err != nil || count >= len(run.Events) || seq != count || id != run.Events[count].ID {
			return errors.New("ScyllaDB reverse reconciliation SQL audit event order differs from native Run history")
		}
		if verifyPayload {
			event := run.Events[count]
			expected, err := json.Marshal(event)
			if err != nil || !node.Valid || node.String != event.NodeID || !kind.Valid || kind.String != event.Type ||
				!message.Valid || message.String != event.Message || !sameMySQLScyllaJSON(payload, expected) {
				return errors.New("ScyllaDB reverse reconciliation SQL audit changed the original native event")
			}
		}
		if err := checkScyllaReconciliationDate(plan, "run_events.ts", run.Events[count].Timestamp, at); err != nil {
			return err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	if count != len(run.Events) {
		return errors.New("ScyllaDB reverse reconciliation SQL history lost a native audit event")
	}
	for _, artifact := range run.Artifacts {
		var at sql.NullTime
		var blob string
		var node, digest sql.NullString
		var attempt, size sql.NullInt64
		if err := tx.QueryRowContext(ctx, `SELECT created_at,blob_id,node_id,attempt,sha256,size_bytes FROM run_artifacts WHERE BINARY id=? AND BINARY run_id=?`, artifact.ID, run.ID).
			Scan(&at, &blob, &node, &attempt, &digest, &size); err != nil || artifact.BlobID != blob ||
			verifyPayload && (node != (sql.NullString{String: artifact.NodeID, Valid: true}) ||
				attempt != (sql.NullInt64{Int64: int64(artifact.Attempt), Valid: true}) ||
				digest != (sql.NullString{String: artifact.SHA256, Valid: true}) ||
				size != (sql.NullInt64{Int64: artifact.Size, Valid: true})) {
			return errors.New("ScyllaDB reverse reconciliation SQL history lost a native artifact identity")
		}
		if err := checkScyllaReconciliationDate(plan, "run_artifacts.created_at", artifact.CreatedAt, at); err != nil {
			return err
		}
	}
	return nil
}

func checkScyllaReconciliationEventSQL(ctx context.Context, tx *sql.Tx, timeline nativeRunTimeline, event domain.RunnerTaskEvent) error {
	var table string
	var expected any
	if log, ok := nativeRunnerLog(timeline, event); ok {
		table, expected = "run_logs", log
	} else if telemetry, ok := nativeRunnerObservation(timeline, event); ok {
		table, expected = "run_telemetry", telemetry
	} else {
		return errors.New("ScyllaDB reverse reconciliation found an unsupported native Run event kind")
	}
	body, err := json.Marshal(expected)
	if err != nil {
		return err
	}
	var stored []byte
	query := "SELECT payload FROM " + table + " WHERE BINARY run_id=? AND seq=?"
	cursor := timeline.offset + event.Seq
	if err := tx.QueryRowContext(ctx, query, timeline.run.ID, cursor).Scan(&stored); err != nil || !sameMySQLScyllaJSON(stored, body) {
		return fmt.Errorf("ScyllaDB reverse reconciliation found changed SQL timeline data at cursor %d", cursor)
	}
	return nil
}
