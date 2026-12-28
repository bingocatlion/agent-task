// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"time"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	fixedNativeCleanupTaskPrefix    = "rt-scc-"
	fixedRecoverableCleanupAttempts = 2
)

var ErrFixedNativeCleanupPending = errors.New("ScyllaDB has not received the native workspace cleanup confirmation")

type fixedNativeCleanupEvidence struct {
	Held               FixedAdmissionTicket       `json:"held"`
	Source             fixedNativeScriptResult    `json:"source"`
	RunRevision        int                        `json:"runRevision"`
	TaskID             string                     `json:"taskId"`
	WorkspaceIdentity  string                     `json:"workspaceIdentity"`
	PreparedMS         int64                      `json:"preparedMs"`
	RecoveryGeneration int                        `json:"recoveryGeneration,omitempty"`
	Receipt            *fixedNativeCleanupReceipt `json:"receipt,omitempty"`
}

type fixedNativeCleanupReceipt struct {
	TaskVersion             int64      `json:"taskVersion"`
	TaskOperation           gocql.UUID `json:"taskOperation"`
	CompletedMS             int64      `json:"completedMs"`
	ReleaseOperation        gocql.UUID `json:"releaseOperation"`
	WorkspaceCleanupWitness string     `json:"workspaceCleanupWitness,omitempty"`
}

func nativeCleanupTaskID(held FixedAdmissionTicket, originalTaskID string) string {
	digest := sha256.Sum256([]byte(held.RunID + "/" + held.OperationID.String() + "/" + originalTaskID))
	return fixedNativeCleanupTaskPrefix + hex.EncodeToString(digest[:])
}

func nativeCleanupReleaseOperation(evidence fixedNativeCleanupEvidence, operation gocql.UUID) gocql.UUID {
	return admissionOperation(evidence.Held.RunID, evidence.Held.Epoch, "native-cleanup-release/"+evidence.TaskID+"/"+operation.String())
}

func (e fixedNativeCleanupEvidence) runnerTask() domain.RunnerTask {
	return boundNativeCleanupTask(e.Held, e.TaskID, e.WorkspaceIdentity, e.RecoveryGeneration, e.PreparedMS)
}

func boundNativeCleanupTask(held FixedAdmissionTicket, taskID, identity string, generation int, preparedMS int64) domain.RunnerTask {
	attempts := 1
	if generation != 0 {
		attempts = fixedRecoverableCleanupAttempts
	}
	return domain.RunnerTask{
		ID: taskID, RunID: held.RunID, RunnerID: held.RunnerID, Provider: "terminal",
		Action: domain.RunnerTaskActionCleanupRun, Workspace: "runs/" + held.RunID,
		ExpectedWorkspaceIdentity: identity, WorkspaceCleanupGeneration: generation,
		Status: domain.RunnerTaskQueued, MaxAttempts: attempts,
		CreatedAt: time.UnixMilli(preparedMS).UTC(),
	}
}

func (e fixedNativeCleanupEvidence) authorizesReleased(ticket FixedAdmissionTicket) bool {
	return e.Receipt != nil && verifyRunTicket(ticket, FixedAdmissionReleased) &&
		relatedRunTicket(e.Held, ticket, 1) && ticket.OperationID == e.Receipt.ReleaseOperation
}

func decodeFixedNativeCleanup(payload []byte, command runCommand) (*fixedNativeCleanupEvidence, error) {
	var evidence fixedNativeCleanupEvidence
	if len(payload) > 4096 || json.Unmarshal(payload, &evidence) != nil {
		return nil, ErrFixedRunAdmissionConflict
	}
	script, admission, run := command.nativeScript, command.fixedAdmission, command.run
	if admission == nil || admission.Held == nil || evidence.Held != *admission.Held ||
		script == nil || script.Result == nil || evidence.Source != *script.Result ||
		!hasNativeCleanupSource(run, script) || run.OwnerInstanceID != "" ||
		!run.LeaseUntil.IsZero() || !domain.TerminalRunStatus(run.Status) || evidence.RunRevision <= 0 ||
		evidence.TaskID != nativeCleanupTaskID(evidence.Held, script.TaskID) || evidence.PreparedMS <= 0 ||
		!domain.ValidRunnerWorkspaceIdentity(evidence.WorkspaceIdentity) || len(script.Prior) > 0 && evidence.WorkspaceIdentity != script.Identity || evidence.RecoveryGeneration < 0 ||
		evidence.RecoveryGeneration != 0 && evidence.RecoveryGeneration != evidence.Source.Generation {
		return nil, ErrFixedRunAdmissionConflict
	}
	if receipt := evidence.Receipt; receipt != nil {
		if receipt.CompletedMS <= 0 || receipt.TaskVersion <= 0 ||
			receipt.TaskOperation == (gocql.UUID{}) || receipt.ReleaseOperation != nativeCleanupReleaseOperation(evidence, receipt.TaskOperation) ||
			evidence.RecoveryGeneration != 0 && !domain.ValidRunnerWorkspaceIdentity(receipt.WorkspaceCleanupWitness) ||
			evidence.RecoveryGeneration == 0 && receipt.WorkspaceCleanupWitness != "" {
			return nil, ErrFixedRunAdmissionConflict
		}
	}
	if admission.Settled != nil {
		if !evidence.authorizesReleased(*admission.Settled) ||
			run.Revision > 0 && (run.Revision <= evidence.RunRevision || run.WorkspaceCleanedAt.UnixMilli() != evidence.Receipt.CompletedMS) {
			return nil, ErrFixedRunAdmissionConflict
		}
	} else if command.state != commandActive || !run.WorkspaceCleanedAt.IsZero() ||
		run.Revision > 0 && run.Revision != evidence.RunRevision {
		return nil, ErrFixedRunAdmissionConflict
	}
	return &evidence, nil
}

func (r *RunsRepo) readNativeCleanupCommand(ctx context.Context, runID string) (runCommand, error) {
	if !r.nativeCleanup {
		return runCommand{}, ErrFixedAdmissionCleanupRequired
	}
	address, err := commandAddress(runID)
	if err != nil {
		return runCommand{}, err
	}
	return r.readCommand(ctx, address)
}

func (r *RunsRepo) validateNativeCleanupTasks(tasks *RunnerTasksRepo) error {
	if tasks == nil || tasks.session != r.session ||
		tasks.authority != strings.TrimSuffix(r.table, runCommandTable)+taskAuthorityTable {
		return ErrFixedRunAdmissionConflict
	}
	return nil
}

func (r *RunsRepo) prepareNativeCleanup(ctx context.Context, runID string, tasks *RunnerTasksRepo) (fixedNativeCleanupEvidence, error) {
	if err := r.validateNativeCleanupTasks(tasks); err != nil {
		return fixedNativeCleanupEvidence{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range fixedNativeScriptCASAttempts {
		command, err := r.readNativeCleanupCommand(ctx, runID)
		if err != nil {
			return fixedNativeCleanupEvidence{}, err
		}
		if command.workspaceCleanup != nil {
			return *command.workspaceCleanup, nil
		}
		run, script, admission := command.run, command.nativeScript, command.fixedAdmission
		if command.state != commandActive || admission == nil || admission.Held == nil || admission.Settled != nil ||
			run.AdmissionState != FixedAdmissionHeld || !domain.TerminalRunStatus(run.Status) || !fixedRunDrained(command) ||
			!run.WorkspaceCleanedAt.IsZero() || script == nil || script.Result == nil ||
			!hasNativeCleanupSource(run, script) {
			return fixedNativeCleanupEvidence{}, ErrFixedAdmissionCleanupRequired
		}
		identity, err := tasks.confirmNativeWorkspaceReceipt(ctx, runID, *script, run.Status == "cancelled")
		if err != nil {
			return fixedNativeCleanupEvidence{}, err
		}
		intent := fixedNativeCleanupEvidence{
			Held: *admission.Held, RunRevision: run.Revision, Source: *script.Result, WorkspaceIdentity: identity,
			TaskID: nativeCleanupTaskID(*admission.Held, script.TaskID), PreparedMS: command.serverNow.UnixMilli(),
		}
		registration, err := tasks.registry.readRunner(ctx, intent.Held.RunnerID, true)
		if err != nil {
			return fixedNativeCleanupEvidence{}, err
		}
		if registration.state == runnerRegistryActive && registration.runner().SupportsRecoverableWorkspaceCleanup() {
			intent.RecoveryGeneration = intent.Source.Generation
		}
		if applied, err := r.writeFixedNativeCleanup(ctx, command, intent); err != nil || applied {
			return intent, err
		}
	}
	return fixedNativeCleanupEvidence{}, ErrFixedRunAdmissionConflict
}

func hasNativeCleanupSource(run domain.Run, script *fixedNativeScriptEvidence) bool {
	source := script.Result
	if source.RunnerLeaseExpired {
		return false
	}
	if run.Status == "cancelled" {
		return source.RunnerAttempt == fixedNativeScriptAttempt || source.RunnerAttempt == 0 && (len(script.Reworks) > 0 || len(script.Prior) > 0)
	}
	if run.Status == "failed" && script.AgentChain && len(script.Prior) > 0 && source.RunnerAttempt == fixedNativeScriptAttempt {
		task, err := script.task(run.ID)
		if err == nil && task.Action == domain.RunnerTaskActionContinueAgent {
			return true
		}
	}
	return script.StartedAttempt == fixedNativeScriptAttempt && source.RunnerAttempt == fixedNativeScriptAttempt
}

func (r *RunnerTasksRepo) confirmNativeScriptWorkspace(ctx context.Context, runID string, script fixedNativeScriptEvidence) (string, error) {
	return r.confirmNativeWorkspaceReceipt(ctx, runID, script, false)
}

// A Runner can bind its workspace before Start loses to cancellation.
// Still require the exact live-lease completion and the bound identity.
func (r *RunnerTasksRepo) confirmNativeWorkspaceReceipt(ctx context.Context, runID string, script fixedNativeScriptEvidence, cancelled bool) (string, error) {
	row, err := r.readTask(ctx, script.TaskID, true)
	if err != nil {
		return "", err
	}
	source := *script.Result
	failedAgent := script.AgentChain && len(script.Prior) > 0 && row.provider == "codex" && row.status == domain.RunnerTaskFailed
	if !row.terminal() || row.leaseExpired || row.id != script.TaskID || row.run != runID || row.runner != script.RunnerID ||
		row.node != script.NodeID || row.version != source.TaskVersion || row.operation != source.TaskOperation ||
		row.attempt != source.RunnerAttempt || row.eventCursor != source.EventCursor || !cancelled && !failedAgent && row.started <= 0 || row.completed <= 0 ||
		!bytes.Equal(row.input, script.Input) {
		return "", ErrFixedAdmissionCleanupRequired
	}
	task, err := row.task()
	if err != nil {
		return "", err
	}
	if failedAgent || cancelled && row.attempt == 0 && row.started == 0 && row.status == domain.RunnerTaskCanceled && len(script.Prior) > 0 {
		// A continuation does not create a workspace. Recover custody from
		// its successful predecessor when it lacks its own success receipt.
		previous, err := r.confirmNativeScriptWorkspace(ctx, runID, script.Prior[len(script.Prior)-1])
		if err != nil {
			return "", err
		}
		if previous != script.Identity {
			return "", ErrFixedAdmissionCleanupRequired
		}
		return previous, nil
	}
	if cancelled && row.attempt == 0 && row.started == 0 && row.status == domain.RunnerTaskCanceled && len(script.Reworks) > 0 {
		// A queued rework has no new workspace. Its decision already binds
		// the previous Runner receipt and the exact same workspace.
		return script.Reworks[len(script.Reworks)-1].Decision.WorkspaceIdentity, nil
	}
	if row.attempt != fixedNativeScriptAttempt || task.Invocation == nil || !task.Invocation.RequireWorkspaceIdentity || task.Outputs == nil ||
		(len(script.Reworks) > 0 || len(script.Prior) > 0) && task.Outputs.WorkspaceIdentity != task.ExpectedWorkspaceIdentity ||
		!domain.ValidRunnerWorkspaceIdentity(task.Outputs.WorkspaceIdentity) {
		return "", ErrFixedAdmissionCleanupRequired
	}
	return task.Outputs.WorkspaceIdentity, nil
}

func (r *RunsRepo) confirmNativeCleanup(ctx context.Context, runID string, tasks *RunnerTasksRepo) (fixedNativeCleanupEvidence, error) {
	if err := r.validateNativeCleanupTasks(tasks); err != nil {
		return fixedNativeCleanupEvidence{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range fixedNativeScriptCASAttempts {
		command, err := r.readNativeCleanupCommand(ctx, runID)
		if err != nil {
			return fixedNativeCleanupEvidence{}, err
		}
		if command.workspaceCleanup == nil {
			return fixedNativeCleanupEvidence{}, ErrFixedAdmissionCleanupRequired
		}
		intent := *command.workspaceCleanup
		if intent.Receipt != nil {
			return intent, nil
		}
		receipt, err := tasks.nativeWorkspaceCleanupReceipt(ctx, intent)
		if err != nil {
			return fixedNativeCleanupEvidence{}, err
		}
		intent.Receipt = &receipt
		if applied, err := r.writeFixedNativeCleanup(ctx, command, intent); err != nil || applied {
			return intent, err
		}
	}
	return fixedNativeCleanupEvidence{}, ErrFixedRunAdmissionConflict
}

func (r *RunnerTasksRepo) nativeWorkspaceCleanupReceipt(ctx context.Context, intent fixedNativeCleanupEvidence) (fixedNativeCleanupReceipt, error) {
	receipt, err := r.workspaceCleanupTaskReceipt(ctx, intent.runnerTask())
	if err == nil {
		receipt.ReleaseOperation = nativeCleanupReleaseOperation(intent, receipt.TaskOperation)
	}
	return receipt, err
}

func (r *RunnerTasksRepo) workspaceCleanupTaskReceipt(ctx context.Context, expected domain.RunnerTask) (fixedNativeCleanupReceipt, error) {
	row, err := r.readTask(ctx, expected.ID, true)
	if err != nil {
		return fixedNativeCleanupReceipt{}, err
	}
	return row.workspaceCleanupReceipt(expected)
}

func (row scyllaTaskRow) workspaceCleanupReceipt(expected domain.RunnerTask) (fixedNativeCleanupReceipt, error) {
	if !row.terminal() {
		return fixedNativeCleanupReceipt{}, ErrFixedNativeCleanupPending
	}
	payload, err := encodeTaskInput(expected)
	if err != nil {
		return fixedNativeCleanupReceipt{}, err
	}
	if row.status != domain.RunnerTaskSuccess || row.leaseExpired || row.attempt < 1 || row.attempt > expected.MaxAttempts ||
		row.maxAttempts != expected.MaxAttempts ||
		row.started <= 0 || row.completed <= 0 || row.runner != expected.RunnerID || row.run != expected.RunID ||
		row.node != "" || !bytes.Equal(row.input, payload) {
		return fixedNativeCleanupReceipt{}, ErrFixedAdmissionCleanupRequired
	}
	task, err := row.task()
	if err != nil {
		return fixedNativeCleanupReceipt{}, err
	}
	if !validNativeCleanupSuccess(expected, task.ExitCode, task.Outputs) {
		return fixedNativeCleanupReceipt{}, ErrFixedAdmissionCleanupRequired
	}
	return fixedNativeCleanupReceipt{TaskVersion: row.version, TaskOperation: row.operation, CompletedMS: row.completed,
		WorkspaceCleanupWitness: task.Outputs.WorkspaceCleanupWitness}, nil
}

func validNativeCleanupSuccess(task domain.RunnerTask, exitCode *int, outputs *domain.RunnerTaskOutputs) bool {
	if exitCode == nil || *exitCode != 0 || outputs == nil || outputs.WorkspaceIdentity != task.ExpectedWorkspaceIdentity {
		return false
	}
	if task.WorkspaceCleanupGeneration == 0 {
		return outputs.WorkspaceCleanupWitness == ""
	}
	return domain.ValidRunnerWorkspaceIdentity(outputs.WorkspaceCleanupWitness)
}

func (r *RunsRepo) writeFixedNativeCleanup(ctx context.Context, command runCommand, evidence fixedNativeCleanupEvidence) (bool, error) {
	if command.version == math.MaxInt64 {
		return false, ErrFixedRunAdmissionConflict
	}
	payload, err := json.Marshal(evidence)
	if err != nil {
		return false, err
	}
	if _, err := decodeFixedNativeCleanup(payload, command); err != nil {
		return false, err
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	applied, err := r.cas(ctx, "UPDATE "+r.table+" SET command_version = ?, operation_id = ?, native_cleanup = ?"+
		" WHERE command_id = ? IF command_version = ?", command.version+1, op, payload, command.address, command.version)
	if err == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	read, readErr := r.readNativeCleanupCommand(proof, evidence.Held.RunID)
	if readErr == nil && read.workspaceCleanup != nil && reflect.DeepEqual(evidence, *read.workspaceCleanup) {
		return true, nil
	}
	return false, errors.Join(ErrRunCommitUnknown, err)
}
