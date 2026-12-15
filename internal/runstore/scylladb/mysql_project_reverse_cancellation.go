// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"errors"

	"agentflow/internal/domain"
)

// Recheck the archived command with the same admission, Worker and script
// decoders as the live reader. A missing cleanup row alone proves nothing.
func checkScyllaReverseCancellation(run domain.Run, row ScyllaMySQLReverseNativeRow) error {
	invalid := errors.New("ScyllaDB reverse history cannot prove a never-leased cancellation")
	if run.Status != "cancelled" || run.AdmissionState != FixedAdmissionReleased || run.CancelRequested || run.PauseRequested ||
		run.OwnerInstanceID != "" || !run.LeaseUntil.IsZero() || !run.WorkspaceCleanedAt.IsZero() ||
		run.WorkspaceHost != "" || run.WorkspaceRoot != "" || run.WorkspaceEditorID != 0 || !run.WorkspaceEditUntil.IsZero() ||
		!run.WorkspaceCleanupNotBefore.IsZero() || run.SandboxID != "" || run.ArtifactCount != 0 || len(run.Artifacts) != 0 ||
		len(row.cell("native_cleanup")) != 0 || len(row.cell("native_approval")) != 0 || len(row.cell("native_checkpoint")) != 0 {
		return invalid
	}
	cmd := runCommand{run: run, state: commandActive}
	var err error
	cmd.fixedAdmission, err = decodeFixedRunAdmission(row.cell("fixed_admission"), cmd, true)
	if err != nil || cmd.fixedAdmission == nil || cmd.fixedAdmission.Auto != nil || cmd.fixedAdmission.Held == nil || cmd.fixedAdmission.Settled == nil ||
		cmd.fixedAdmission.Settled.OperationID != noWorkspaceRelease(*cmd.fixedAdmission.Held) {
		return invalid
	}
	cmd.workerClaim, err = decodeWorkerClaimEvidence(row.cell("worker_claim"), row.number("worker_claim_until_ms"), cmd)
	if err != nil || cmd.workerClaim == nil || cmd.workerClaim.State != FixedWorkerClaimGranted {
		return invalid
	}
	copy(cmd.workerTakeoverID[:], row.cell("worker_takeover_id"))
	copy(cmd.workerSurrenderID[:], row.cell("worker_surrender_id"))
	if validateFixedWorkerLeaseEvidence(cmd) != nil {
		return invalid
	}
	cmd.nativeScript, err = decodeFixedNativeScriptEvidence(row.cell("native_script"), cmd, true)
	if err != nil || !cancelledWithoutWorkspace(cmd) || run.Generation == 1 && cmd.nativeScript.Result.WorkerID != cmd.workerClaim.WorkerID {
		return invalid
	}
	task, err := cmd.nativeScript.task(run.ID)
	if err != nil || task.Invocation == nil || !task.Invocation.RequireWorkspaceIdentity || task.Action != "" {
		return invalid
	}
	node := run.Nodes[task.NodeID]
	if node.Provider != "terminal" || node.StartedAt.UnixMilli() != cmd.nativeScript.PreparedMS || node.FinishedAt.IsZero() {
		return invalid
	}
	var requested, cancelled, released bool
	for _, event := range run.Events {
		if event.RunID != run.ID {
			return invalid
		}
		switch event.Type {
		case "run.cancel_requested":
			requested = event.ID == "admission:run.cancel_requested:"+cmd.fixedAdmission.Held.OperationID.String()
		case "node.cancelled":
			cancelled = requested && event.NodeID == task.NodeID && event.ID == "node.cancelled:"+task.ID
		case "run.admission_released":
			released = cancelled && event.ID == "admission:run.admission_released:"+cmd.fixedAdmission.Settled.OperationID.String()
		}
	}
	if !released {
		return invalid
	}
	for id, node := range run.Nodes {
		if node == nil || node.Approval != nil || node.Output != "" || id != task.NodeID && (node.Attempt != 0 || !node.StartedAt.IsZero()) {
			return invalid
		}
	}
	return nil
}

// cancelTask persists exactly {} for an unleased terminal cancellation.
// The caller also binds the immutable input and version/operation to the
// script result and checks the full queue ticket against its partition.
func (row scyllaTaskRow) neverLeasedCancellation() bool {
	return row.status == domain.RunnerTaskCanceled && row.provider == "terminal" &&
		row.attempt == 0 && row.maxAttempts == fixedNativeScriptAttempt && row.started == 0 &&
		row.owner == "" && row.lease == 0 && !row.leaseExpired && row.desired == "" && row.eventCursor == 0 &&
		row.version >= 2 && row.created > 0 && row.completed >= row.created && row.updated >= row.completed &&
		bytes.Equal(row.result, []byte("{}"))
}
