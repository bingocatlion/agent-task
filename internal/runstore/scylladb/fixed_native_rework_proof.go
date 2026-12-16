// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const fixedNativeReworkBlobPrefix = "native-rework-"

type fixedNativeReworkProof struct {
	Checkpoint *nativeWorkspaceCheckpointEvidence `json:"checkpoint,omitempty"`
	Script     fixedNativeScriptEvidence          `json:"script"`
	Gate       fixedNativeApprovalEvidence        `json:"gate"`
	Decision   fixedNativeReworkDecision          `json:"decision"`
}

type fixedNativeReworkDecision struct {
	UserID            int64               `json:"userId"`
	Login             string              `json:"login"`
	DecidedMS         int64               `json:"decidedMs"`
	Operation         gocql.UUID          `json:"operationId"`
	Blob              domain.ArtifactBlob `json:"blob"`
	WorkspaceIdentity string              `json:"workspaceIdentity"`
	Reason            string              `json:"reason,omitempty"`
	Context           string              `json:"context,omitempty"`
}

func (p fixedNativeReworkProof) artifact(runID string, attempt int) domain.Artifact {
	d := p.Decision
	return domain.Artifact{ID: "artifact-sc-" + d.Blob.ID, RunID: runID, NodeID: p.Gate.NodeID, Attempt: attempt,
		Name: "decision", Path: "decision.md", MediaType: "text/markdown", BlobID: d.Blob.ID, Size: d.Blob.Size,
		SHA256: d.Blob.SHA256, CreatedAt: time.UnixMilli(d.DecidedMS).UTC()}
}

func (d fixedNativeReworkDecision) feedback() string {
	return strings.TrimSpace(d.Reason + "\n\n" + d.Context)
}

func (d fixedNativeReworkDecision) body(nodeID string, attempt int) string {
	body := fmt.Sprintf("# Rework\n\nRejected by %q (user %d).\n\nAttempt: %d\nReturn to: %s\n",
		d.Login, d.UserID, attempt, nodeID)
	if note := d.feedback(); note != "" {
		body += "\n" + note + "\n"
	}
	return body
}

func validFixedNativeReworkNotes(reason, context string) bool {
	return len(reason) <= fixedNativeApprovalNoteLimit && len(context) <= fixedNativeApprovalNoteLimit-len(reason) &&
		utf8.ValidString(reason) && utf8.ValidString(context) && !strings.ContainsRune(reason, 0) && !strings.ContainsRune(context, 0)
}

func validateFixedNativeReworkHistory(command runCommand, evidence fixedNativeScriptEvidence, graph bool) error {
	if len(evidence.Reworks) == 0 {
		return nil
	}
	var priorGeneration int
	var checkpointGeneration int64
	checkpointIDs := map[gocql.UUID]bool{}
	var priorDecided, cursor int64
	for index, past := range evidence.Reworks {
		attempt := index + 1
		script, gate, decision := past.Script, past.Gate, past.Decision
		expected, err := FixedNativeScriptTaskID(command.run.ID, evidence.NodeID, attempt)
		_, login := accountLogin(decision.Login)
		if err != nil || len(script.Reworks) != 0 || script.TaskID != expected || script.NodeID != evidence.NodeID ||
			script.RunnerID != evidence.RunnerID || script.StartedAttempt != fixedNativeScriptAttempt ||
			script.Result == nil || script.Result.RunnerLeaseExpired || script.Result.RunnerAttempt != fixedNativeScriptAttempt ||
			script.Result.TaskVersion <= 0 || script.Result.TaskOperation == (gocql.UUID{}) || script.Result.EventCursor < 0 ||
			script.Result.EventCursor > math.MaxInt64-cursor || script.Result.Generation <= priorGeneration ||
			!validWorkerClaimOwner(script.Result.WorkerID) || script.PreparedMS <= 0 || script.PreparedMS < priorDecided ||
			len(script.Input) == 0 || len(script.Input) > taskSnapshotLimit || gate.TaskID != script.TaskID ||
			gate.NodeID == "" || gate.NodeID == script.NodeID || gate.Decision != nil || gate.Source != *script.Result ||
			gate.PendingMS < script.PreparedMS || decision.DecidedMS < gate.PendingMS || decision.Operation == (gocql.UUID{}) ||
			decision.UserID <= 0 || decision.UserID > maxAccountID || !login || !validFixedNativeReworkNotes(decision.Reason, decision.Context) ||
			!domain.ValidRunnerWorkspaceIdentity(decision.WorkspaceIdentity) || decision.Blob.Size <= 0 ||
			decision.Blob.Size > fixedNativeApprovalNoteLimit+1024 || !validMySQLHistorySHA256(decision.Blob.SHA256) ||
			decision.Blob.ID != fixedNativeReworkBlobPrefix+decision.Blob.SHA256 {
			return ErrFixedNativeScriptConflict
		}
		if checkpoint := past.Checkpoint; checkpoint != nil {
			if checkpoint.Generation <= checkpointGeneration || checkpointIDs[checkpoint.ID] || !past.validCheckpoint() {
				return ErrFixedNativeReworkCheckpoint
			}
			checkpointGeneration = checkpoint.Generation
			checkpointIDs[checkpoint.ID] = true
		}
		if index > 0 {
			prior := evidence.Reworks[index-1].Decision
			task, err := script.task(command.run.ID)
			if err != nil || !matchesFixedNativeReworkInput(task, prior) || decision.WorkspaceIdentity != prior.WorkspaceIdentity {
				return ErrFixedNativeScriptConflict
			}
		}
		if graph {
			_, approval, err := fixedNativeWorkflowNodes(command.run)
			if err != nil || approval.ID != gate.NodeID || approval.RejectTo != script.NodeID ||
				!containsNativeReworkArtifact(command.run, past.artifact(command.run.ID, attempt)) {
				return ErrFixedNativeScriptConflict
			}
		}
		priorGeneration, priorDecided = script.Result.Generation, decision.DecidedMS
		cursor += script.Result.EventCursor
	}
	currentTask, err := evidence.task(command.run.ID)
	latest := evidence.Reworks[len(evidence.Reworks)-1].Decision
	if err != nil || !matchesFixedNativeReworkInput(currentTask, latest) || evidence.PreparedMS != priorDecided ||
		command.run.Generation < priorGeneration || command.run.OwnerInstanceID != "" && command.run.Generation == priorGeneration ||
		evidence.Result != nil && (evidence.Result.Generation <= priorGeneration || evidence.Result.EventCursor > math.MaxInt64-cursor) {
		return ErrFixedNativeScriptConflict
	}
	return nil
}

func matchesFixedNativeReworkInput(task domain.RunnerTask, decision fixedNativeReworkDecision) bool {
	return validBoundScriptReworkTask(task) && task.ExpectedWorkspaceIdentity == decision.WorkspaceIdentity &&
		task.Invocation.HumanContext == decision.feedback()
}

func containsNativeReworkArtifact(run domain.Run, expected domain.Artifact) bool {
	for _, artifact := range run.Artifacts {
		if artifact == expected {
			return true
		}
	}
	return false
}

func (e fixedNativeScriptEvidence) lastReworkCheckpoint() *nativeWorkspaceCheckpointEvidence {
	for i := len(e.Reworks) - 1; i >= 0; i-- {
		if checkpoint := e.Reworks[i].Checkpoint; checkpoint != nil {
			return checkpoint
		}
	}
	return nil
}

// Only a terminal capture can belong to a rejected gate. Bind the archive to
// the exact Runner receipt and workspace that authorized this successor.
func (p fixedNativeReworkProof) validCheckpoint() bool {
	c := p.Checkpoint
	if c == nil || p.Script.Result == nil || c.Operation != NativeWorkspaceCapture || c.DeadlineMS != 0 || c.WorkspaceIdentity != p.Decision.WorkspaceIdentity ||
		c.ChangedMS > p.Decision.DecidedMS || c.State == nativeCheckpointFailed && c.Archive != nil || c.State == nativeCheckpointSaved && c.SavedMS != c.ChangedMS {
		return false
	}
	return c.validFor(runCommand{run: domain.Run{Generation: p.Script.Result.Generation}, nativeScript: &p.Script, nativeApproval: &p.Gate}, 0)
}
