// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func runFamilyChildNode(parent domain.Run, attempt runFamilyAttempt, workflow string) (*domain.NodeRun, bool) {
	if attempt.Parent != parent.ID || attempt.Node == "" || attempt.Number < 1 {
		return nil, false
	}
	node := parent.Nodes[attempt.Node]
	if node == nil || node.NodeID != attempt.Node || node.Attempt != attempt.Number || node.Status != "running" {
		return nil, false
	}
	for _, definition := range parent.WorkflowSnapshot.Nodes {
		if definition.ID == attempt.Node {
			return node, definition.Type == "sop" && strings.TrimSpace(definition.SOPWorkflowID) == workflow
		}
	}
	return nil, false
}

func childFamilyScopeMatches(head runFamilyHead, parent, child domain.Run) bool {
	a, b := parent.ExecutionContext, child.ExecutionContext
	return b.ParentRunID == parent.ID && b.WorkspaceRunID == head.root && b.ProjectID == head.project &&
		b.ExecutionRunnerID == head.runner && b.ResponsibleUserID == a.ResponsibleUserID && b.TraceID == a.TraceID &&
		b.ExecutionMode == a.ExecutionMode && b.ExecutionPool == a.ExecutionPool && b.ExecutionPinned == a.ExecutionPinned &&
		b.RunnerWorkspaceLayout == a.RunnerWorkspaceLayout && b.IssueID == a.IssueID && b.TaskID == a.TaskID &&
		child.WorkflowSnapshot.SandboxProfileID == parent.WorkflowSnapshot.SandboxProfileID &&
		reflect.DeepEqual(child.WorkflowSnapshot.SandboxSnapshot, parent.WorkflowSnapshot.SandboxSnapshot)
}

func (s runFamilyAuthority) readFamilyChild(ctx context.Context, head runFamilyHead, parent domain.Run,
	attempt runFamilyAttempt, id, workflow string,
) (domain.Run, error) {
	if id != attempt.childID() {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	record, err := s.readReceipt(ctx, head.root, id)
	if err != nil {
		return domain.Run{}, err
	}
	if record.Sealed || record.Attempt != attempt || record.Workflow != workflow {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	child, err := s.readGraph(ctx, head, id)
	if err != nil {
		return domain.Run{}, err
	}
	if child.WorkflowID != workflow || child.ExecutionContext.ParentNodeID != attempt.Node ||
		!childFamilyScopeMatches(head, parent, child) || child.ConcurrencyExempt != parent.ConcurrencyExempt ||
		!slices.Equal(child.RepositoryContexts(), parent.RepositoryContexts()) ||
		s.children != "" && (record.Reference == nil) != child.WorkflowSnapshot.Generic {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	return child, nil
}

// lineage uses only the anchored graph and receipt in the known root
// partition. Its reader must check the family version again before relying on
// the result, or use the version in the conditional batch for a mutation.
func (s runFamilyAuthority) lineage(ctx context.Context, head runFamilyHead, id string) ([]domain.Run, error) {
	return s.readFamilyLineage(ctx, head, id, false)
}

func (s runFamilyAuthority) readFamilyLineage(ctx context.Context, head runFamilyHead, id string, allowCancellingRoot bool) ([]domain.Run, error) {
	reversed := make([]domain.Run, 0, runstore.NativeRunnerChildMaxLineage)
	seen := make(map[string]bool, runstore.NativeRunnerChildMaxLineage)
	for currentID := id; currentID != ""; {
		if len(reversed) > runstore.NativeRunnerChildMaxLineage || seen[currentID] {
			return nil, runstore.ErrRunChildConflict
		}
		seen[currentID] = true
		current, err := s.readGraph(ctx, head, currentID)
		if err != nil {
			return nil, err
		}
		if !activeRunStatus(current.Status) || current.PauseRequested ||
			current.CancelRequested && !(allowCancellingRoot && current.ID == head.root) {
			return nil, runstore.ErrRunChildConflict
		}
		if n := len(reversed); n > 0 {
			child := reversed[n-1]
			record, err := s.readReceipt(ctx, head.root, child.ID)
			if err != nil {
				return nil, err
			}
			node, ok := runFamilyChildNode(current, record.Attempt, child.WorkflowID)
			if !ok || record.Sealed || node.ChildRunID != child.ID || record.Workflow != child.WorkflowID ||
				record.Attempt.Node != child.ExecutionContext.ParentNodeID || !childFamilyScopeMatches(head, current, child) ||
				child.ConcurrencyExempt != current.ConcurrencyExempt || !slices.Equal(child.RepositoryContexts(), current.RepositoryContexts()) {
				return nil, runstore.ErrRunChildConflict
			}
		}
		reversed = append(reversed, current)
		if current.ID == head.root && validFamilyRoot(current) {
			return reversed, nil
		}
		currentID = current.ExecutionContext.ParentRunID
	}
	return nil, runstore.ErrRunChildConflict
}

func prepareRunFamilyChild(head runFamilyHead, branch []domain.Run, attempt runFamilyAttempt, draft domain.Run) (domain.Run, error) {
	parent, root := branch[0], branch[len(branch)-1]
	if len(branch) > runstore.NativeRunnerChildMaxLineage || !childFamilyScopeMatches(head, parent, draft) ||
		draft.Status != "running" || draft.IsWorkspace() || draft.WorkflowID == "" ||
		draft.WorkflowID != draft.WorkflowSnapshot.ID || draft.WorkflowSnapshot.Status == "archived" ||
		!draft.WorkflowSnapshot.Generic && !domain.CatalogVisible(draft.WorkflowSnapshot.ProjectID, draft.WorkflowSnapshot.Shared, head.project) ||
		slices.ContainsFunc(branch, func(run domain.Run) bool { return run.WorkflowID == draft.WorkflowID }) {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	for _, node := range draft.Nodes {
		if node == nil || node.Status != "pending" || node.Attempt != 0 || node.ChildRunID != "" {
			return domain.Run{}, runstore.ErrRunChildConflict
		}
	}
	draft.ID = attempt.childID()
	draft.ExecutionContext.RunID = draft.ID
	draft.ExecutionContext.WorkflowID, draft.ExecutionContext.WorkflowVersion = draft.WorkflowID, draft.WorkflowSnapshot.Version
	draft.Revision, draft.CreatedAt, draft.UpdatedAt = 1, head.now, head.now
	draft.Repository, draft.Repositories = root.Repository, slices.Clone(root.Repositories)
	draft.WorkspaceHost, draft.WorkspaceRoot, draft.WorkspaceCleanedAt, draft.SandboxID = "", "", time.Time{}, ""
	draft.WorkspaceEditorID, draft.WorkspaceEditUntil, draft.WorkspaceCleanupNotBefore = 0, time.Time{}, time.Time{}
	draft.PauseRequested, draft.CancelRequested = false, false
	draft.AdmissionState, draft.QueueEnteredAt, draft.ConcurrencyExempt = "", time.Time{}, root.ConcurrencyExempt
	draft.Events, draft.Artifacts = slices.Clone(draft.Events), slices.Clone(draft.Artifacts)
	for i := range draft.Events {
		draft.Events[i].RunID = draft.ID
	}
	for i := range draft.Artifacts {
		draft.Artifacts[i].RunID = draft.ID
	}
	assignLease(&draft, head.lease)
	return draft, nil
}

func (s runFamilyAuthority) attach(ctx context.Context, root string, draft domain.Run, owner string,
	generation, attemptNumber int,
) (domain.Run, bool, error) {
	attempt := runFamilyAttempt{Parent: draft.ExecutionContext.ParentRunID, Node: draft.ExecutionContext.ParentNodeID, Number: attemptNumber}
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, root)
		if err != nil {
			return domain.Run{}, false, err
		}
		if err := runFamilyLive(head, owner, generation); err != nil {
			return domain.Run{}, false, err
		}
		branch, err := s.lineage(ctx, head, attempt.Parent)
		if err != nil {
			return domain.Run{}, false, err
		}
		parent := branch[0]
		node, ok := runFamilyChildNode(parent, attempt, draft.WorkflowID)
		if !ok || parent.Revision == math.MaxInt || head.version == math.MaxInt64 || !childFamilyScopeMatches(head, parent, draft) {
			return domain.Run{}, false, runstore.ErrRunChildConflict
		}
		if node.ChildRunID != "" {
			child, err := s.readFamilyChild(ctx, head, parent, attempt, node.ChildRunID, draft.WorkflowID)
			if err != nil {
				return domain.Run{}, false, err
			}
			current, err := s.canReplay(ctx, head, owner, generation)
			if err != nil {
				return domain.Run{}, false, err
			}
			if current {
				return child, false, nil
			}
			continue
		}
		child, err := prepareRunFamilyChild(head, branch, attempt, draft)
		if err != nil {
			return domain.Run{}, false, err
		}
		ref, err := s.reserveChildReference(ctx, familyChildLocator{Root: root, Project: head.project, Attempt: attempt}, draft.WorkflowSnapshot)
		if err != nil {
			return domain.Run{}, false, err
		}
		node.ChildRunID, node.Activity = child.ID, "正在执行子 LOOP "+child.WorkflowID
		parent.Revision++
		parent.UpdatedAt = laterTime(parent.UpdatedAt, head.now)
		parent.Events = append(parent.Events, domain.RunEvent{ID: "sop-started-" + child.ID,
			RunID: parent.ID, NodeID: node.NodeID, Type: "sop.started", Message: "启动子 LOOP " + child.WorkflowID, Timestamp: parent.UpdatedAt})
		stored, applied, err := s.publish(ctx, head, parent, child, attempt, ref)
		if err != nil {
			return domain.Run{}, false, err
		}
		if applied {
			return stored, true, nil
		}
	}
	return domain.Run{}, false, ErrRunCommitUnknown
}

func (s runFamilyAuthority) publish(ctx context.Context, head runFamilyHead, parent, child domain.Run,
	attempt runFamilyAttempt, ref *familyChildReference,
) (domain.Run, bool, error) {
	parentBody, err := encodeRunGraphPayload(parent, false, true)
	if err != nil {
		return domain.Run{}, false, err
	}
	childBody, err := encodeRunGraphPayload(child, false, true)
	if err != nil {
		return domain.Run{}, false, err
	}
	// Return the persisted graph representation. It owns its node map and
	// cannot mutate the submitter's draft when the Worker advances a node.
	var stored domain.Run
	if err := decodeRunGraph(childBody, &stored); err != nil {
		return domain.Run{}, false, err
	}
	assignLease(&stored, head.lease)
	op, err := gocql.RandomUUID()
	if err != nil {
		return domain.Run{}, false, err
	}
	receipt, err := json.Marshal(runFamilyReceipt{Attempt: attempt, Workflow: child.WorkflowID, Operation: op, Reference: ref})
	if err != nil {
		return domain.Run{}, false, err
	}
	batch := s.batch(ctx)
	s.guard(batch, head, op)
	s.updateGraph(batch, head.root, parent.ID, parentBody)
	s.insertPayload(batch, head.root, runFamilyGraphKind, child.ID, childBody)
	s.insertPayload(batch, head.root, runFamilyReceiptKind, child.ID, receipt)
	applied, err := s.apply(batch)
	if err == nil {
		return stored, applied, nil
	}
	// The root may already have advanced again. The immutable same-partition
	// receipt can recover this exact publication even after a lost response.
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, readErr := s.readReceipt(proof, head.root, child.ID)
	if readErr == nil && observed.Attempt == attempt && observed.Workflow == child.WorkflowID {
		if observed.Sealed {
			return domain.Run{}, false, errWorkflowReferenceStale
		}
		// If another request won the same attempt, return its graph on the
		// next iteration instead of returning our uncommitted draft.
		return stored, observed.Operation == op, nil
	}
	return domain.Run{}, false, errors.Join(ErrRunCommitUnknown, err, readErr)
}

func (s runFamilyAuthority) updateGraph(batch *gocql.Batch, root, id string, payload []byte) {
	batch.Query("UPDATE "+s.table+" SET payload=? WHERE root_id=? AND kind=? AND entry_id=?", payload, root, runFamilyGraphKind, id)
}

func (s runFamilyAuthority) writeGraph(ctx context.Context, root string, next domain.Run, owner string, generation int) error {
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, root)
		if err != nil {
			return err
		}
		if err := runFamilyLive(head, owner, generation); err != nil {
			return err
		}
		branch, err := s.lineage(ctx, head, next.ID)
		if err != nil {
			return err
		}
		current := branch[0]
		if next.Revision != current.Revision || current.Revision == math.MaxInt || head.version == math.MaxInt64 {
			return runstore.ErrRunDecisionStale
		}
		if !sameRunGraphIdentity(current, next) || !preservesRunEvidence(current, next) || !validRunStatus(next.Status) || next.Status == "queued" {
			return runstore.ErrRunChildConflict
		}
		for id, node := range next.Nodes {
			old := current.Nodes[id]
			if node == nil || old == nil || node.ChildRunID != "" && node.ChildRunID != old.ChildRunID {
				return runstore.ErrRunChildConflict
			}
		}
		next := next
		next.Revision++
		next.UpdatedAt = laterTime(current.UpdatedAt, head.now)
		body, err := encodeRunGraphPayload(next, false, true)
		if err != nil {
			return err
		}
		op, err := gocql.RandomUUID()
		if err != nil {
			return err
		}
		batch := s.batch(ctx)
		s.guard(batch, head, op)
		s.updateGraph(batch, root, next.ID, body)
		applied, err := s.apply(batch)
		if err != nil {
			proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			observed, readErr := s.readHead(proof, root)
			cancel()
			if readErr == nil && observed.operation == op {
				return nil
			}
			return errors.Join(ErrRunCommitUnknown, err, readErr)
		}
		if applied {
			return nil
		}
	}
	return ErrRunCommitUnknown
}

func (s runFamilyAuthority) readAttached(ctx context.Context, root string, attempt runFamilyAttempt,
	childID, owner string, generation int,
) (domain.Run, error) {
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, root)
		if err != nil {
			return domain.Run{}, err
		}
		if err := runFamilyLive(head, owner, generation); err != nil {
			return domain.Run{}, err
		}
		branch, err := s.lineage(ctx, head, attempt.Parent)
		if err != nil {
			return domain.Run{}, err
		}
		parent := branch[0]
		receipt, err := s.readReceipt(ctx, root, childID)
		if err != nil {
			return domain.Run{}, err
		}
		node, ok := runFamilyChildNode(parent, attempt, receipt.Workflow)
		if !ok || node.ChildRunID != childID {
			return domain.Run{}, runstore.ErrRunChildConflict
		}
		child, err := s.readFamilyChild(ctx, head, parent, attempt, childID, receipt.Workflow)
		if err != nil {
			return domain.Run{}, err
		}
		current, err := s.canReplay(ctx, head, owner, generation)
		if err != nil {
			return domain.Run{}, err
		}
		if current {
			return child, nil
		}
	}
	return domain.Run{}, ErrRunCommitUnknown
}
