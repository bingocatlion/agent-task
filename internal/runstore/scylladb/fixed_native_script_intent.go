// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func (r *RunsRepo) readFixedNativeScriptCommand(ctx context.Context, runID string) (runCommand, error) {
	address, err := commandAddress(runID)
	if err != nil {
		return runCommand{}, err
	}
	return r.readCommandProjectionWithNative(ctx, address, "run_header", true)
}

func (r *RunsRepo) ReadFixedNativeScript(ctx context.Context, runID string) (FixedNativeScript, bool, error) {
	if !r.nativeScripts {
		return FixedNativeScript{}, false, ErrFixedNativeScriptUnsupported
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, err := r.readFixedNativeScriptCommand(ctx, runID)
	if err == nil && command.nativeScript != nil && isChainTask(command.nativeScript.TaskID) {
		command, err = r.readCommandProjectionWithNative(ctx, command.address, "run_payload", true)
	}
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || err == nil && command.nativeScript == nil {
		return FixedNativeScript{}, false, nil
	}
	if err != nil {
		return FixedNativeScript{}, false, err
	}
	script, err := command.nativeScript.snapshot(runID)
	script.CancelRequested = command.run.CancelRequested
	return script, err == nil, err
}

// PrepareFixedNativeScript persists the exact queue request and its logical
// node transition before any Runner task can be published.
func (r *RunsRepo) PrepareFixedNativeScript(ctx context.Context, fence FixedWorkerLeaseFence,
	proposed domain.RunnerTask,
) (FixedNativeScript, error) {
	if !r.nativeScripts || proposed.RunID != fence.FirstClaim.RunID {
		return FixedNativeScript{}, ErrFixedNativeScriptConflict
	}
	payload, err := encodeTaskInput(proposed)
	if err != nil {
		return FixedNativeScript{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range fixedNativeScriptCASAttempts {
		command, err := r.loadFixedWorkerLeaseCommand(ctx, fence.FirstClaim, true)
		if err != nil {
			return FixedNativeScript{}, err
		}
		if err := validateFixedWorkerLeaseCommand(command, fence); err != nil {
			return FixedNativeScript{}, err
		}
		if err := validateFixedNativeScriptInput(command.run, proposed); err != nil {
			return FixedNativeScript{}, err
		}
		var approval domain.WorkflowNode
		var intermediateGate bool
		var chainApprovals *fixedNativeChainApprovals
		if isChainTask(proposed.ID) {
			scripts, gates, chainErr := nativeChain(command.run)
			err = chainErr
			chainApprovals = newNativeChainApprovals(len(scripts), gates)
			if len(gates) > 0 {
				approval = gates[0].WorkflowNode
				intermediateGate = chainApprovals == nil && gates[0].after < len(scripts)
			}
			if !r.nativeCleanup {
				return FixedNativeScript{}, ErrFixedNativeScriptUnsupported
			}
			if command.nativeScript == nil {
				for _, n := range command.run.Nodes {
					if !freshChainNode(n) {
						return FixedNativeScript{}, ErrFixedNativeScriptConflict
					}
				}
			}
		} else {
			_, approval, err = fixedNativeWorkflowNodes(command.run)
		}
		if err != nil {
			return FixedNativeScript{}, err
		}
		if approval.ID != "" && (!r.nativeApprovals || !r.nativeCleanup || !proposed.Invocation.RequireWorkspaceIdentity) {
			return FixedNativeScript{}, ErrFixedNativeScriptUnsupported
		}
		if planned := command.nativeScript; planned != nil {
			if !bytes.Equal(payload, planned.Input) {
				return FixedNativeScript{}, ErrFixedNativeScriptConflict
			}
			script, err := planned.snapshot(proposed.RunID)
			script.CancelRequested = command.run.CancelRequested
			return script, err
		}
		if r.nativeCleanup && (proposed.Invocation == nil || !proposed.Invocation.RequireWorkspaceIdentity) {
			return FixedNativeScript{}, ErrFixedNativeScriptConflict
		}
		run := command.run
		node := run.Nodes[proposed.NodeID]
		if proposed.Action != "" || run.Status != "running" || run.PauseRequested || node.Status != "pending" || node.Attempt != 0 ||
			node.ReworkCount != 0 || !node.StartedAt.IsZero() || !node.FinishedAt.IsZero() || node.ChildRunID != "" {
			return FixedNativeScript{}, ErrFixedNativeScriptConflict
		}
		intent := fixedNativeScriptEvidence{TaskID: proposed.ID, RunnerID: proposed.RunnerID, NodeID: proposed.NodeID,
			PreparedMS: command.serverNow.UnixMilli(), Input: payload, AgentChain: len(run.NativeAgentRoles) != 0,
			IntermediateGate: intermediateGate, ChainApprovals: chainApprovals}
		node.Status, node.Attempt, node.StartedAt = "running", fixedNativeScriptAttempt, command.serverNow
		node.Provider = "terminal"
		if run.CancelRequested {
			appendFixedNativeScriptEvent(&run, intent, command.serverNow, "node.cancelling", "正在取消尚未发布的脚本")
		} else {
			appendFixedNativeScriptEvent(&run, intent, command.serverNow, "node.started", "脚本已排入执行机器")
		}
		if applied, err := r.writeFixedNativeScript(ctx, command, intent, &run, nil, liveLease); err != nil {
			return FixedNativeScript{}, err
		} else if applied {
			script, err := intent.snapshot(run.ID)
			script.CancelRequested = run.CancelRequested
			return script, err
		}
	}
	return FixedNativeScript{}, ErrFixedNativeScriptConflict
}

func appendFixedNativeScriptEvent(run *domain.Run, intent fixedNativeScriptEvidence, now time.Time, kind, message string) {
	run.Revision++
	run.UpdatedAt = laterTime(run.UpdatedAt, now)
	run.Events = append(run.Events, domain.RunEvent{ID: kind + ":" + intent.TaskID, RunID: run.ID, NodeID: intent.NodeID,
		Type: kind, Message: message, Timestamp: run.UpdatedAt})
}

func (r *RunsRepo) writeFixedNativeScript(ctx context.Context, current runCommand, intent fixedNativeScriptEvidence,
	graph *domain.Run, approval *fixedNativeApprovalEvidence, condition leaseCondition,
) (bool, error) {
	if current.version == math.MaxInt64 {
		return false, ErrFixedNativeScriptConflict
	}
	encoded, err := encodeFixedNativeScriptEvidence(intent)
	if err != nil {
		return false, err
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	fields := `command_version = ?, operation_id = ?, native_script = ?`
	args := []any{current.version + 1, op, encoded}
	if approval != nil {
		data, err := json.Marshal(approval)
		if !r.nativeApprovals || err != nil || len(data) > fixedNativeApprovalMaxEvidence {
			return false, ErrFixedNativeScriptConflict
		}
		fields += `, native_approval = ?`
		args = append(args, data)
	}
	if graph != nil {
		payload, err := encodeRunGraph(*graph)
		if err != nil {
			return false, err
		}
		header, err := encodeRunHeader(*graph)
		if err != nil {
			return false, err
		}
		fields += `, run_status = ?, run_payload = ?, run_header = ?`
		args = append(args, graph.Status, payload, header)
		if intent.Result != nil {
			fields += `, lease_owner = '', lease_until_ms = 0`
		}
	}
	where := ` WHERE command_id = ? IF command_version = ?` + string(condition)
	applied, err := r.cas(ctx, `UPDATE `+r.table+` SET `+fields+where, append(args, current.address, current.version)...)
	if err == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	read, readErr := r.readCommandProjectionWithNative(proof, current.address, "", true)
	if readErr == nil && read.nativeScript != nil && reflect.DeepEqual(*read.nativeScript, intent) {
		if approval == nil || read.nativeApproval != nil && read.nativeApproval.NodeID == approval.NodeID &&
			read.nativeApproval.Source == approval.Source && read.nativeApproval.PendingMS == approval.PendingMS {
			return true, nil
		}
	}
	return false, errors.Join(ErrRunCommitUnknown, err)
}
