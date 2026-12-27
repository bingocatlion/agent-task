// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func (r *RunsRepo) rejectFamilyGate(ctx context.Context, runID, projectID string, req domain.RejectRequest,
	actor FixedNativeApprovalActor, artifacts *ArtifactsRepo,
) (domain.Run, error) {
	if req.TargetID != "" {
		return domain.Run{}, ErrFixedNativeReworkTarget
	}
	decision := domain.HumanDecision{NodeID: req.NodeID, Expected: req.Expected, Reason: req.Reason, Context: req.Context}
	return r.decideFamilyGate(ctx, runID, projectID, decision, actor, artifacts, true)
}

// decideFamilyGate writes the decision under the root partition's current
// version. This is a human control action and does not require a live Worker.
func (r *RunsRepo) decideFamilyGate(ctx context.Context, runID, projectID string, decision domain.HumanDecision,
	actor FixedNativeApprovalActor, artifacts *ArtifactsRepo, reject bool,
) (domain.Run, error) {
	root := runID
	if validFamilyChildID(runID) {
		locator, err := r.families.readChildLocator(ctx, runID)
		if err != nil {
			return domain.Run{}, err
		}
		if locator.Project != projectID {
			return domain.Run{}, ErrFixedNativeApprovalScope
		}
		root = locator.Root
	}
	source, handoff, err := r.readRunFamilyHandoff(ctx, root)
	if err != nil {
		return domain.Run{}, err
	}
	if source.project != projectID {
		return domain.Run{}, ErrFixedNativeApprovalScope
	}
	if _, err := r.families.readHandoffRoot(ctx, handoff); err != nil {
		return domain.Run{}, err
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return domain.Run{}, err
	}
	kind, message := "gate.approved", "人工门禁已通过"
	if reject {
		kind, message = "gate.rejected", "人工门禁已拒绝"
	}
	eventID := kind + ":family:" + op.String()
	var blob domain.ArtifactBlob
	for range workerClaimCASAttempts {
		head, run, err := r.families.readFamilyGate(ctx, root, runID, projectID, decision)
		if err != nil {
			return domain.Run{}, err
		}
		authority, err := r.requireFixedNativeApprovalActor(ctx, projectID, actor)
		if err != nil {
			return domain.Run{}, err
		}
		if blob.ID == "" {
			authorize := func() error {
				if _, _, err := r.families.readFamilyGate(ctx, root, runID, projectID, decision); err != nil {
					return err
				}
				_, err := r.requireFixedNativeApprovalActor(ctx, projectID, actor)
				return err
			}
			body := familyGateDecisionMarkdown(decision, actor, reject)
			digest := artifactDigest([]byte(body))
			id := fixedNativeApprovalBlobPrefix + digest
			blob, err = artifacts.saveArtifactBlob(ctx, runID, id, strings.NewReader(body), authorize)
			if err != nil {
				return domain.Run{}, err
			}
			if blob.ID != id || blob.SHA256 != digest || blob.Size != int64(len(body)) {
				return domain.Run{}, ErrFixedNativeScriptConflict
			}
			continue
		}
		node := run.Nodes[decision.NodeID]
		run.Status, node.Status, node.Activity = "running", "succeeded", ""
		node.FinishedAt = head.now
		approval := domain.NodeApproval{UserID: actor.UserID, Login: actor.Login, Attempt: node.Attempt, ReworkCount: node.ReworkCount}
		node.Approval = &approval
		if reject {
			run.Status, node.Status, node.Error, node.Approval = "failed", "failed", message, nil
		}
		run.ArtifactCount = max(run.ArtifactCount, len(run.Artifacts)) + 1
		run.Artifacts = append(run.Artifacts, domain.Artifact{
			ID: "artifact-sc-" + blob.ID, RunID: run.ID, NodeID: decision.NodeID, Attempt: node.Attempt,
			Name: "decision", Path: "decision.md", MediaType: "text/markdown", BlobID: blob.ID,
			Size: blob.Size, SHA256: blob.SHA256, CreatedAt: head.now,
		})
		run.Revision++
		run.UpdatedAt = laterTime(run.UpdatedAt, head.now)
		run.Events = append(run.Events, domain.RunEvent{ID: eventID, RunID: run.ID, NodeID: decision.NodeID,
			Type: kind, Message: fmt.Sprintf("%s (%s, user %d)", message, authority, actor.UserID), Timestamp: run.UpdatedAt})
		payload, err := encodeRunGraphPayload(run, false, true)
		if err != nil {
			return domain.Run{}, err
		}
		batch := r.families.batch(ctx)
		batch.Query("UPDATE "+r.families.table+" SET version=?,operation_id=? WHERE root_id=? AND kind=? AND entry_id=? IF version=?",
			head.version+1, op, head.root, runFamilyHeadKind, runFamilyHeadKey, head.version)
		r.families.updateGraph(batch, root, run.ID, payload)
		applied, err := r.families.apply(batch)
		if err != nil {
			proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			observed, readErr := r.loadRun(proof, run.ID)
			cancel()
			if readErr == nil && slices.ContainsFunc(observed.Events, func(event domain.RunEvent) bool { return event.ID == eventID }) {
				return observed, nil
			}
			return domain.Run{}, errors.Join(ErrRunCommitUnknown, err, readErr)
		}
		if applied {
			assignLease(&run, runstore.Lease{})
			return run, nil
		}
	}
	return domain.Run{}, ErrRunCommitUnknown
}

func (s runFamilyAuthority) readFamilyGate(ctx context.Context, root, runID, projectID string, decision domain.HumanDecision) (runFamilyHead, domain.Run, error) {
	head, err := s.readHead(ctx, root)
	if err != nil {
		return head, domain.Run{}, err
	}
	if head.project != projectID {
		return head, domain.Run{}, ErrFixedNativeApprovalScope
	}
	branch, err := s.lineage(ctx, head, runID)
	if errors.Is(err, runstore.ErrRunChildConflict) || errors.Is(err, gocql.ErrNotFound) {
		return head, domain.Run{}, runstore.ErrRunDecisionStale
	}
	if err != nil {
		return head, domain.Run{}, err
	}
	run := branch[0]
	node := run.Nodes[decision.NodeID]
	expected := decision.Expected
	if head.version == math.MaxInt64 || run.Revision == math.MaxInt || run.ArtifactCount == math.MaxInt ||
		run.Status != "waiting" || node == nil || node.Status != "waiting_approval" || node.Status != expected.Status ||
		node.Attempt != expected.Attempt || node.ReworkCount != expected.ReworkCount || node.Approval != nil {
		return head, domain.Run{}, runstore.ErrRunDecisionStale
	}
	if !slices.ContainsFunc(run.WorkflowSnapshot.Nodes, func(definition domain.WorkflowNode) bool {
		return definition.ID == decision.NodeID && definition.Type == "approval" && validFixedNativeApprovalDefinition(definition) && definition.RejectTo == ""
	}) {
		return head, domain.Run{}, runstore.ErrRunDecisionStale
	}
	return head, run, nil
}

func familyGateDecisionMarkdown(decision domain.HumanDecision, actor FixedNativeApprovalActor, reject bool) string {
	action := "Approval"
	if reject {
		action = "Rejection"
	}
	body := fmt.Sprintf("# %s\n\nApprover: %q (user %d)\n\nNode: %q\nAttempt: %d\nRework count: %d\n",
		action, actor.Login, actor.UserID, decision.NodeID, decision.Expected.Attempt, decision.Expected.ReworkCount)
	if decision.Reason != "" {
		body += "\n## Reason\n\n" + decision.Reason + "\n"
	}
	if decision.Context != "" {
		body += "\n## Note\n\n" + decision.Context + "\n"
	}
	return body
}
