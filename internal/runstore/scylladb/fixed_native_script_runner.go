// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

var errNativeTaskNotEligible = fmt.Errorf("%w: Runner task has no current matching dispatch", ErrFixedNativeScriptConflict)

// AuthorizeFixedNativeScriptTask validates a queue request for a marked run
// against the exact stored bytes. The reserved task ID requires an intent.
func (r *RunsRepo) AuthorizeFixedNativeScriptTask(ctx context.Context, task domain.RunnerTask) (bool, error) {
	payload, err := encodeTaskInput(task)
	if err != nil {
		return false, err
	}
	_, managed, err := r.authorizedFixedNativeScriptInput(ctx, task.RunID, task.ID, task.RunnerID, task.NodeID, task.MaxAttempts, payload)
	return managed, err
}

func (r *RunsRepo) checkedNativeTaskCommand(ctx context.Context, runID, taskID string) (runCommand, bool, error) {
	reserved := strings.HasPrefix(taskID, fixedNativeScriptTaskPrefix)
	if !r.nativeScripts {
		if reserved {
			return runCommand{}, true, ErrFixedNativeScriptUnsupported
		}
		return runCommand{}, false, nil
	}
	command, err := r.readFixedNativeScriptCommand(ctx, runID)
	if err == nil && command.nativeScript != nil && command.nativeScript.AgentChain {
		command, err = r.readCommandProjectionWithNative(ctx, command.address, "run_payload", true)
	}
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || err == nil && command.fixedAdmission == nil {
		if reserved {
			return runCommand{}, true, errNativeTaskNotEligible
		}
		return runCommand{}, false, nil
	}
	return command, true, err
}

func (r *RunsRepo) authorizedFixedNativeScriptInput(ctx context.Context, runID, taskID, runnerID, nodeID string,
	maxAttempts int, payload []byte,
) (runCommand, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, managed, err := r.checkedNativeTaskCommand(ctx, runID, taskID)
	if err != nil || !managed {
		return runCommand{}, managed, err
	}
	if !matchesFixedNativeTaskInput(command, taskID, runnerID, nodeID, maxAttempts, payload) {
		return runCommand{}, true, errNativeTaskNotEligible
	}
	return command, true, nil
}

func (r *RunnerTasksRepo) authorizeNativeTaskInput(ctx context.Context, runID, taskID, runnerID, nodeID string,
	maxAttempts int, payload []byte,
) error {
	command, managed, err := r.nativeRuns.authorizedFixedNativeScriptInput(ctx, runID, taskID, runnerID, nodeID, maxAttempts, payload)
	if err != nil || !managed {
		return err
	}
	return r.AuthorizeNativeAgentRunner(ctx, command.run)
}

func matchesFixedNativeTaskInput(command runCommand, taskID, runnerID, nodeID string, maxAttempts int, payload []byte) bool {
	return !command.run.CancelRequested && matchesNativeDispatch(command, taskID, runnerID, nodeID, maxAttempts, payload)
}

// A late success can acknowledge a previously authorized process even
// after cancellation. It cannot authorize publication, claim or Start.
func matchesNativeDispatch(command runCommand, taskID, runnerID, nodeID string, maxAttempts int, payload []byte) bool {
	intent := command.nativeScript
	if intent == nil {
		return false
	}
	gate := intent.lastPassedChainGate()
	return command.state == commandActive && command.run.Status == "running" &&
		!command.run.PauseRequested && command.fixedAdmission != nil && command.fixedAdmission.Settled == nil &&
		(gate == nil || command.run.Generation > gate.Source.Generation) &&
		intent.Result == nil && intent.TaskID == taskID && intent.RunnerID == runnerID && intent.NodeID == nodeID &&
		maxAttempts == fixedNativeScriptAttempt && bytes.Equal(intent.Input, payload)
}

// startFixedNativeScriptTask records the exact live Runner lease observed by
// the task repository. Its own Start CAS must still succeed before spawn.
func (r *RunnerTasksRepo) startFixedNativeScriptTask(ctx context.Context, row scyllaTaskRow) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range fixedNativeScriptCASAttempts {
		command, managed, err := r.nativeRuns.checkedNativeTaskCommand(ctx, row.run, row.id)
		if err != nil || !managed {
			return managed, err
		}
		if !matchesFixedNativeTaskInput(command, row.id, row.runner, row.node, row.maxAttempts, row.input) ||
			row.attempt != fixedNativeScriptAttempt || row.desired != "" || !row.hasLease(row.runner, row.attempt) {
			return true, runstore.ErrRunLeaseLost
		}
		if err := r.AuthorizeNativeAgentRunner(ctx, command.run); err != nil {
			return true, err
		}
		intent := *command.nativeScript
		if intent.StartedAttempt == row.attempt {
			return true, nil
		}
		intent.StartedAttempt = row.attempt
		if applied, err := r.nativeRuns.writeFixedNativeScript(ctx, command, intent, nil, nil, noLeaseCondition); err != nil || applied {
			return true, err
		}
	}
	return true, ErrFixedNativeScriptConflict
}
