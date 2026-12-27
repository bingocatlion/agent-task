// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	fixedNativeApprovalNoteLimit   = 16 << 10
	fixedNativeApprovalMaxEvidence = 4 << 10
	fixedNativeApprovalBlobPrefix  = "native-approval-"
)

var (
	ErrFixedNativeApprovalInvalid = errors.New("ScyllaDB approval requires an authenticated actor, node and expected decision, with at most 16 KiB of UTF-8 notes")
	ErrFixedNativeApprovalScope   = errors.New("ScyllaDB approval requires current write access to the run project")
)

// FixedNativeApprovalActor is derived from the authenticated API request.
// AllowlistedAdmin represents only the server's configured login allowlist.
type FixedNativeApprovalActor struct {
	UserID           int64
	Login            string
	AllowlistedAdmin bool
}

type fixedNativeApprovalEvidence struct {
	NodeID         string                       `json:"nodeId"`
	TaskID         string                       `json:"taskId"`
	Source         fixedNativeScriptResult      `json:"source"`
	PendingMS      int64                        `json:"pendingMs"`
	ResumeIdentity string                       `json:"resumeIdentity,omitempty"`
	Decision       *fixedNativeApprovalDecision `json:"decision,omitempty"`
}

type fixedNativeApprovalDecision struct {
	Rejected  bool                `json:"rejected,omitempty"`
	Approver  domain.NodeApproval `json:"approver"`
	Decided   int64               `json:"decidedMs"`
	Blob      domain.ArtifactBlob `json:"blob"`
	Operation gocql.UUID          `json:"operationId"`
	Authority string              `json:"authority,omitempty"`
}

func (e fixedNativeApprovalEvidence) artifact(runID string) domain.Artifact {
	decision := e.Decision
	return domain.Artifact{ID: "artifact-sc-" + decision.Blob.ID, RunID: runID, NodeID: e.NodeID,
		Attempt: decision.Approver.Attempt, Name: "decision", Path: "decision.md", MediaType: "text/markdown",
		BlobID: decision.Blob.ID, Size: decision.Blob.Size, SHA256: decision.Blob.SHA256,
		CreatedAt: time.UnixMilli(decision.Decided).UTC()}
}

func decodeFixedNativeApproval(data []byte, command runCommand) (*fixedNativeApprovalEvidence, error) {
	var e fixedNativeApprovalEvidence
	if len(data) > fixedNativeApprovalMaxEvidence || json.Unmarshal(data, &e) != nil ||
		e.NodeID == "" || len(e.NodeID) > 191 || e.TaskID == "" || e.PendingMS <= 0 ||
		command.fixedAdmission == nil || command.fixedAdmission.Held == nil ||
		command.workerClaim == nil || command.workerClaim.State != FixedWorkerClaimGranted ||
		command.run.OwnerInstanceID != "" || !command.run.LeaseUntil.IsZero() || command.run.Generation != e.Source.Generation {
		return nil, ErrFixedNativeScriptConflict
	}
	if e.Decision == nil {
		if command.run.Status == "cancelled" {
			return &e, nil
		}
		if command.state != commandActive || command.run.Status != "waiting" || command.fixedAdmission.Settled != nil {
			return nil, ErrFixedNativeScriptConflict
		}
		return &e, nil
	}
	d := e.Decision
	if (d.Rejected && command.run.Status != "failed" || !d.Rejected && command.run.Status != "succeeded") || !e.validDecision() {
		return nil, ErrFixedNativeScriptConflict
	}
	return &e, nil
}

func (e fixedNativeApprovalEvidence) validDecision() bool {
	d := e.Decision
	_, validLogin := accountLogin(d.Approver.Login)
	return d.Approver.UserID > 0 && d.Approver.UserID <= maxAccountID && validLogin && d.Approver.Attempt >= 1 &&
		d.Approver.ReworkCount == 0 && d.Decided >= e.PendingMS && d.Operation != (gocql.UUID{}) &&
		d.Blob.Size > 0 && d.Blob.Size <= fixedNativeApprovalNoteLimit+1024 &&
		d.Blob.SHA256 != "" && canonicalSHA256(d.Blob.SHA256) == d.Blob.SHA256 &&
		d.Blob.ID == fixedNativeApprovalBlobPrefix+d.Blob.SHA256
}

func (e fixedNativeApprovalEvidence) validSource(script fixedNativeScriptEvidence) bool {
	return e.NodeID != "" && len(e.NodeID) <= 191 && script.Result != nil && script.TaskID == e.TaskID && script.NodeID != e.NodeID &&
		e.Source == *script.Result && !e.Source.RunnerLeaseExpired && e.Source.RunnerAttempt == fixedNativeScriptAttempt &&
		script.StartedAttempt == fixedNativeScriptAttempt && e.PendingMS >= script.PreparedMS &&
		(e.Decision == nil || e.Decision.Approver.Attempt == script.nodeAttempt())
}

func validateFixedNativeApproval(command runCommand, graph bool) error {
	e, script := command.nativeApproval, command.nativeScript
	if script == nil || !e.validSource(*script) {
		return ErrFixedNativeScriptConflict
	}
	resumes := script.resumesCurrentGate()
	if resumes && (!domain.ValidRunnerWorkspaceIdentity(e.ResumeIdentity) || len(script.Prior) > 0 && e.ResumeIdentity != script.Identity) ||
		!resumes && e.ResumeIdentity != "" {
		return ErrFixedNativeScriptConflict
	}
	if e.Decision != nil && (e.Decision.Rejected && !isChainTask(script.TaskID) ||
		script.ChainApprovals == nil && e.Decision.Authority != "") {
		return ErrFixedNativeScriptConflict
	}
	if !graph {
		return nil
	}
	var approval domain.WorkflowNode
	var err error
	if isChainTask(script.TaskID) {
		var gates nativeChainGates
		_, gates, err = nativeChain(command.run)
		approval = gates.at(len(script.Prior) + 1).WorkflowNode
	} else {
		_, approval, err = fixedNativeWorkflowNodes(command.run)
	}
	if err != nil || command.run.CancelRequested || command.run.PauseRequested ||
		!validFixedNativeApprovalNode(command.run, approval.ID, *e, script.nodeAttempt()) {
		return ErrFixedNativeScriptConflict
	}
	return nil
}

func validFixedNativeApprovalNode(run domain.Run, approvalID string, e fixedNativeApprovalEvidence, attempt int) bool {
	node := run.Nodes[e.NodeID]
	if approvalID != e.NodeID || node == nil || node.Attempt != attempt || node.ReworkCount != 0 || node.StartedAt.UnixMilli() != e.PendingMS {
		return false
	}
	if e.Decision == nil {
		if run.Status == "cancelled" {
			return node.Status == "cancelled" && !node.FinishedAt.Before(node.StartedAt) && node.Approval == nil
		}
		return run.Status == "waiting" && node.Status == "waiting_approval" && node.FinishedAt.IsZero() && node.Approval == nil
	}
	if node.FinishedAt.UnixMilli() != e.Decision.Decided {
		return false
	}
	if e.Decision.Rejected {
		if node.Status != "failed" || node.Approval != nil || node.Error != "人工门禁已拒绝" {
			return false
		}
	} else if node.Status != "succeeded" || node.Approval == nil || *node.Approval != e.Decision.Approver {
		return false
	}
	expected := e.artifact(run.ID)
	for _, artifact := range run.Artifacts {
		if artifact == expected {
			return true
		}
	}
	return false
}

func appendFixedNativeApprovalEvent(run *domain.Run, e fixedNativeApprovalEvidence, now time.Time, kind, message string) {
	run.Revision++
	run.UpdatedAt = laterTime(run.UpdatedAt, now)
	run.Events = append(run.Events, domain.RunEvent{ID: kind + ":" + e.TaskID, RunID: run.ID, NodeID: e.NodeID,
		Type: kind, Message: message, Timestamp: run.UpdatedAt})
}

const (
	nativeApprovalProjectOwner     = "project_owner"
	nativeApprovalPlatformAdmin    = "platform_admin"
	nativeApprovalAllowlistedAdmin = "allowlisted_admin"
)

func validNativeApprovalAuthority(role string) bool {
	switch role {
	case nativeApprovalProjectOwner, nativeApprovalPlatformAdmin, nativeApprovalAllowlistedAdmin,
		domain.ProjectRoleMaintainer, domain.ProjectRoleMember:
		return true
	default:
		return false
	}
}

func (r *RunsRepo) requireFixedNativeApprovalActor(ctx context.Context, projectID string, actor FixedNativeApprovalActor) (string, error) {
	prefix := strings.TrimSuffix(r.table, runCommandTable)
	accounts := AccountsRepo{session: r.session, table: prefix + accountsTable}
	row, err := accounts.readAccount(ctx, actor.UserID, false)
	if err != nil {
		return "", err
	}
	login, _ := accountLogin(actor.Login)
	if row.state != accountActive || row.canonical != login {
		return "", ErrFixedNativeApprovalScope
	}
	projects := ProjectsRepo{session: r.session, projects: prefix + projectTable}
	project, found, err := projects.readMembership(ctx, projectID)
	if err != nil {
		return "", err
	}
	if !found || project.ArchivedAt != nil {
		return "", ErrFixedNativeApprovalScope
	}
	switch {
	case actor.AllowlistedAdmin:
		return nativeApprovalAllowlistedAdmin, nil
	case domain.IsPlatformAdmin(row.identity()):
		return nativeApprovalPlatformAdmin, nil
	case project.OwnerID == actor.UserID:
		return nativeApprovalProjectOwner, nil
	}
	for _, member := range project.Members {
		if member.UserID == actor.UserID {
			role, valid := domain.NormalizeProjectMemberRole(member.Role)
			if valid && role != domain.ProjectRoleViewer {
				return role, nil
			}
		}
	}
	return "", ErrFixedNativeApprovalScope
}

// ApproveFixedNativeRun transitions a waiting gate under the command
// CAS. Blob contents are immutable, and only the winning decision publishes
// an artifact reference into the run. Current project authorization is read
// separately from the run LWT, as the two authorities have separate partitions.
func (r *RunsRepo) ApproveFixedNativeRun(ctx context.Context, runID, projectID string, decision domain.HumanDecision,
	actor FixedNativeApprovalActor, artifacts *ArtifactsRepo,
) (domain.Run, error) {
	return r.decideFixedNativeRun(ctx, runID, projectID, decision, actor, artifacts, false)
}

func (r *RunsRepo) decideFixedNativeRun(ctx context.Context, runID, projectID string, decision domain.HumanDecision,
	actor FixedNativeApprovalActor, artifacts *ArtifactsRepo, reject bool,
) (domain.Run, error) {
	if !r.nativeApprovals || artifacts == nil || artifacts.runs == nil || artifacts.runs.session != r.session || artifacts.runs.table != r.table {
		return domain.Run{}, ErrFixedNativeScriptUnsupported
	}
	_, validLogin := accountLogin(actor.Login)
	if actor.UserID <= 0 || actor.UserID > maxAccountID || !validLogin || strings.TrimSpace(actor.Login) != actor.Login ||
		!validProjectID(projectID) || decision.Expected == nil || decision.NodeID == "" || len(decision.NodeID) > 191 ||
		len(decision.Context) > fixedNativeApprovalNoteLimit || len(decision.Reason) > fixedNativeApprovalNoteLimit-len(decision.Context) ||
		!utf8.ValidString(decision.Context) || !utf8.ValidString(decision.Reason) {
		return domain.Run{}, ErrFixedNativeApprovalInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if r.familyHandoff && validFamilyChildID(runID) {
		return r.decideFamilyGate(ctx, runID, projectID, decision, actor, artifacts, reject)
	}
	address, err := commandAddress(runID)
	if err != nil {
		return domain.Run{}, err
	}
	var blob domain.ArtifactBlob
	op, err := gocql.RandomUUID()
	if err != nil {
		return domain.Run{}, err
	}
	for range fixedNativeScriptCASAttempts {
		command, err := r.readCommand(ctx, address)
		if errors.Is(err, ErrRunFamilyOwnsExecution) {
			return r.decideFamilyGate(ctx, runID, projectID, decision, actor, artifacts, reject)
		}
		if err != nil {
			return domain.Run{}, err
		}
		if command.state != commandActive {
			return domain.Run{}, runstore.ErrRunDispatchNotFound
		}
		if command.projectID != projectID {
			return domain.Run{}, ErrFixedNativeApprovalScope
		}
		authority, err := r.requireFixedNativeApprovalActor(ctx, projectID, actor)
		if err != nil {
			return domain.Run{}, err
		}
		pending := command.nativeApproval
		if command.run.Status != "waiting" || pending == nil || pending.Decision != nil || pending.NodeID != decision.NodeID ||
			decision.Expected.Status != "waiting_approval" || decision.Expected.Attempt != command.nativeScript.nodeAttempt() ||
			decision.Expected.ReworkCount != 0 {
			return domain.Run{}, runstore.ErrRunDecisionStale
		}
		if reject && !isChainTask(command.nativeScript.TaskID) {
			return domain.Run{}, ErrFixedNativeReworkTarget
		}
		checkpoint := command.nativeCheckpoint
		if checkpoint != nil && checkpoint.activeAt(command.serverNow) {
			return domain.Run{}, ErrNativeWorkspaceCheckpointInUse
		}
		if blob.ID == "" {
			body := fmt.Sprintf("# Approval\n\nApproved by a human gate.\n\nApprover: %q (user %d)\n\nAttempt: %d\nRework count: 0\n",
				actor.Login, actor.UserID, command.nativeScript.nodeAttempt())
			if reject {
				body = fmt.Sprintf("# Rejection\n\nRejected by %q (user %d).\n\nAttempt: %d\nRework count: 0\n", actor.Login, actor.UserID, command.nativeScript.nodeAttempt())
			}
			if command.nativeScript.ChainApprovals != nil {
				body += "\nSource task: " + pending.TaskID + "\n"
			}
			if decision.Reason != "" {
				body += "\n## Reason\n\n" + decision.Reason + "\n"
			}
			if decision.Context != "" {
				body += "\n## Note\n\n" + decision.Context + "\n"
			}
			digest := artifactDigest([]byte(body))
			blob, err = artifacts.SaveArtifactBlob(ctx, runID, fixedNativeApprovalBlobPrefix+digest, strings.NewReader(body))
			if err != nil {
				return domain.Run{}, err
			}
			if blob.ID != fixedNativeApprovalBlobPrefix+digest || blob.SHA256 != digest || blob.Size != int64(len(body)) {
				return domain.Run{}, ErrFixedNativeScriptConflict
			}
			// Blob publication is separate from the decision. Reread authorization
			// and the run before linking the immutable bytes.
			continue
		}
		pending.Decision = &fixedNativeApprovalDecision{
			Rejected: reject, Approver: domain.NodeApproval{UserID: actor.UserID, Login: actor.Login, Attempt: command.nativeScript.nodeAttempt()},
			Decided: max(command.serverNow.UnixMilli(), pending.PendingMS), Blob: blob, Operation: op,
		}
		if command.nativeScript.ChainApprovals != nil {
			pending.Decision.Authority = authority
		}
		run := command.run
		node := run.Nodes[pending.NodeID]
		now := time.UnixMilli(pending.Decision.Decided).UTC()
		node.Status, node.FinishedAt, node.Approval = "succeeded", now, &pending.Decision.Approver
		run.Status = "succeeded"
		count := max(run.ArtifactCount, len(run.Artifacts))
		if command.version == math.MaxInt64 || count == math.MaxInt {
			return domain.Run{}, ErrFixedNativeScriptConflict
		}
		run.Artifacts = append(run.Artifacts, pending.artifact(run.ID))
		run.ArtifactCount = count + 1
		if reject {
			run.Status, node.Status, node.Error, node.Approval = "failed", "failed", "人工门禁已拒绝", nil
			appendFixedNativeApprovalEvent(&run, *pending, now, "gate.rejected", node.Error)
		} else {
			appendFixedNativeApprovalEvent(&run, *pending, now, "gate.approved", "人工门禁已通过")
		}
		var successor []byte
		if pending.ResumeIdentity != "" && !reject {
			if command.run.Generation == math.MaxInt || checkpoint != nil {
				return domain.Run{}, ErrFixedNativeScriptConflict
			}
			nodes, _, err := nativeChain(run)
			if err != nil {
				return domain.Run{}, err
			}
			predecessor := *command.nativeScript
			predecessor.retainChainDecision(pending)
			next, err := advanceNativeChain(&run, nodes, predecessor, pending.ResumeIdentity, now)
			if err != nil {
				return domain.Run{}, err
			}
			successor, err = encodeFixedNativeScriptEvidence(next)
			if err != nil {
				return domain.Run{}, err
			}
		}
		payload, err := encodeRunGraph(run)
		if err != nil {
			return domain.Run{}, err
		}
		header, err := encodeRunHeader(run)
		if err != nil {
			return domain.Run{}, err
		}
		set := "command_version = ?, operation_id = ?, run_status = ?, run_payload = ?, run_header = ?"
		args := []any{command.version + 1, op, run.Status, payload, header}
		if successor != nil {
			// The decision itself authorizes an immediate Worker generation
			// takeover. The old gate and first admission grant cannot republish it.
			set += ", native_script = ?, native_approval = null, worker_surrender_id = ?"
			args = append(args, successor, op)
		} else {
			evidence, err := json.Marshal(pending)
			if err != nil || len(evidence) > fixedNativeApprovalMaxEvidence {
				return domain.Run{}, ErrFixedNativeScriptConflict
			}
			set += ", native_approval = ?"
			args = append(args, evidence)
		}
		var checkpointGuard string
		if checkpoint != nil && checkpoint.inFlight() {
			// An expired capture cannot regain authority when approval changes
			// the run status. Retire it in the same conditional decision.
			closed := *checkpoint
			closed.State, closed.DeadlineMS, closed.Abandoned = nativeCheckpointFailed, 0, true
			closed.ChangedMS = max(command.serverNow.UnixMilli(), closed.ChangedMS)
			checkpoint, err := encodeNativeWorkspaceCheckpoint(closed)
			if err != nil {
				return domain.Run{}, err
			}
			set += ", native_checkpoint = ?, native_checkpoint_until_ms = 0"
			args = append(args, checkpoint)
			checkpointGuard = nativeCheckpointExpiredLWT
		}
		args = append(args, address, command.version)
		applied, err := r.cas(ctx, "UPDATE "+r.table+" SET "+set+" WHERE command_id = ? IF command_version = ?"+
			" AND run_status = 'waiting' AND lease_owner = '' AND lease_until_ms = 0"+checkpointGuard, args...)
		if err != nil {
			proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer stop()
			found, readErr := r.readCommand(proof, address)
			if readErr == nil {
				if actual := found.chainDecision(pending.NodeID, pending.TaskID); actual != nil {
					if *actual == *pending.Decision {
						return found.run, nil
					}
					return domain.Run{}, runstore.ErrRunDecisionStale
				}
			}
			return domain.Run{}, errors.Join(ErrRunCommitUnknown, err)
		}
		if applied {
			return run, nil
		}
	}
	return domain.Run{}, runstore.ErrRunDecisionStale
}
