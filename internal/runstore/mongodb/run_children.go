// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	runChildren     = "execution_run_children"
	nestedRunPrefix = "run-sop-"
	maxSOPLineage   = 6
)

var _ runstore.ChildLifecycle = (*FixedTargetLifecycle)(nil)

type childAttemptKey struct {
	ParentID string `bson:"parent_run_id"`
	NodeID   string `bson:"parent_node_id"`
	Attempt  int    `bson:"attempt"`
}

type childRunReceipt struct {
	ID          childAttemptKey `bson:"_id"`
	ChildID     string          `bson:"child_run_id"`
	WorkflowID  string          `bson:"workflow_id"`
	WorkspaceID string          `bson:"workspace_run_id"`
	ProjectID   string          `bson:"project_id"`
	CreatedAt   time.Time       `bson:"created_at"`
}

type childRunResult struct {
	run     domain.Run
	created bool
}

type childAncestor struct {
	run      domain.Run
	snapshot runSnapshot
}

func isNestedRunID(id string) bool { return strings.HasPrefix(id, nestedRunPrefix) }

func (key childAttemptKey) runID() string {
	digest := sha256.Sum256(fmt.Appendf(nil, "%q/%q/%d", key.ParentID, key.NodeID, key.Attempt))
	return fmt.Sprintf("%s%x", nestedRunPrefix, digest[:20])
}

// matchesNativeChild binds a receipt to the immutable identity of a child
// created here. An imported Run can retain lineage without acquiring a native
// attempt identity.
func (receipt childRunReceipt) matchesNativeChild(child domain.Run) bool {
	scope := child.ExecutionContext
	return receipt.ID.ParentID != "" && receipt.ID.NodeID != "" && receipt.ID.Attempt > 0 &&
		receipt.ID.ParentID == scope.ParentRunID && receipt.ID.NodeID == scope.ParentNodeID &&
		receipt.ChildID == child.ID && receipt.ID.runID() == child.ID && scope.RunID == child.ID &&
		receipt.WorkflowID != "" && receipt.WorkflowID == child.WorkflowID &&
		receipt.ProjectID != "" && receipt.ProjectID == scope.ProjectID &&
		receipt.WorkspaceID != "" && receipt.WorkspaceID == scope.WorkspaceRunID &&
		!receipt.CreatedAt.IsZero() && receipt.CreatedAt.Equal(child.CreatedAt)
}

func decodeNativeChildHeader(snapshot runSnapshot) (domain.Run, error) {
	child, err := snapshot.decodeHeader()
	if err != nil {
		return domain.Run{}, err
	}
	scope := child.ExecutionContext
	if snapshot.ParentRunID == "" || snapshot.ParentRunID != scope.ParentRunID ||
		snapshot.WorkspaceRunID == "" || snapshot.WorkspaceRunID != scope.WorkspaceRunID {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	return child, nil
}

// CreateOrAttachChildRun commits the new graph and the canonical pointer under
// the parent's live generation. The attempt receipt also fences retries after
// a child was deleted or its node link explicitly reset.
func (r *FixedTargetLifecycle) CreateOrAttachChildRun(ctx context.Context, proposed domain.Run, parentOwner string, parentGeneration, parentAttempt int) (domain.Run, bool, error) {
	key := childAttemptKey{ParentID: proposed.ExecutionContext.ParentRunID, NodeID: proposed.ExecutionContext.ParentNodeID, Attempt: parentAttempt}
	if parentOwner == "" || parentGeneration <= 0 {
		return domain.Run{}, false, runstore.ErrRunLeaseLost
	}
	if key.ParentID == "" || key.NodeID == "" || key.Attempt <= 0 || !validChildProposal(proposed) {
		return domain.Run{}, false, runstore.ErrRunChildConflict
	}
	result, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (childRunResult, error) {
		var zero childRunResult
		ancestors, err := r.readChildAncestors(ctx, key.ParentID, true)
		if err != nil {
			return zero, err
		}
		parent, root := ancestors[len(ancestors)-1], ancestors[0].run
		now := parent.snapshot.LeaseState.LeaseReadAt
		if !runstore.Lease(parent.snapshot.LeaseState.Lease).HeldBy(parentOwner, parentGeneration, now) {
			return zero, runstore.ErrRunLeaseLost
		}
		definition, row, node, err := r.activeChildNode(ctx, parent, key.NodeID, proposed.WorkflowID)
		if err != nil {
			return zero, err
		}
		if node.Attempt != key.Attempt || !childMatchesWorkspace(root, proposed) || seenChildWorkflow(ancestors, proposed.WorkflowID) {
			return zero, runstore.ErrRunChildConflict
		}
		if node.ChildRunID != "" {
			existing, err := r.readLinkedChild(ctx, root, parent.run, node)
			if err != nil {
				return zero, err
			}
			if existing.WorkflowID != proposed.WorkflowID {
				return zero, runstore.ErrRunChildConflict
			}
			return childRunResult{run: existing}, nil
		}
		if err := r.lockChildWorkflow(ctx, proposed.WorkflowSnapshot, root.ExecutionContext.ProjectID); err != nil {
			return zero, err
		}
		receipts := r.db.Collection(runChildren)
		if err := receipts.FindOne(ctx, idFilter(key), options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err(); !errors.Is(err, mongo.ErrNoDocuments) {
			if err == nil {
				err = runstore.ErrRunChildConflict
			}
			return zero, err
		}
		child := initializeStoredChild(proposed, root, key, now)
		receipt := childRunReceipt{ID: key, ChildID: child.ID, ProjectID: root.ExecutionContext.ProjectID,
			WorkflowID: child.WorkflowID, WorkspaceID: root.ID, CreatedAt: now}
		if _, err := receipts.InsertOne(ctx, receipt); err != nil {
			return zero, err
		}
		if err := r.insertChildProjection(ctx, child); err != nil {
			return zero, err
		}
		node.ChildRunID = child.ID
		node.Activity = "正在执行子 LOOP " + child.WorkflowID
		if err := r.publishChildLink(ctx, parent, row, node, definition.Name, child.WorkflowID); err != nil {
			return zero, err
		}
		return childRunResult{run: child, created: true}, nil
	})
	return result.run, result.created, err
}

// ReadAttachedChildRun verifies the published receipt and the parent's live
// lease. Worker recovery can follow an existing child without the workflow's
// current catalog entry and without granting authority to archived links.
func (r *FixedTargetLifecycle) ReadAttachedChildRun(ctx context.Context, parentID, nodeID, childID, parentOwner string,
	parentGeneration, parentAttempt int,
) (domain.Run, error) {
	if parentOwner == "" || parentGeneration <= 0 {
		return domain.Run{}, runstore.ErrRunLeaseLost
	}
	if parentID == "" || nodeID == "" || childID == "" || parentAttempt <= 0 {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Run, error) {
		ancestors, err := r.readChildAncestors(ctx, parentID, true)
		if err != nil {
			return domain.Run{}, err
		}
		parent, root := ancestors[len(ancestors)-1], ancestors[0].run
		lease := runstore.Lease(parent.snapshot.LeaseState.Lease)
		if !lease.HeldBy(parentOwner, parentGeneration, parent.snapshot.LeaseState.LeaseReadAt) {
			return domain.Run{}, runstore.ErrRunLeaseLost
		}
		_, node, err := r.readParentNode(ctx, parent, nodeID)
		if err != nil {
			return domain.Run{}, err
		}
		if node.Attempt != parentAttempt || node.Status != "running" || node.ChildRunID != childID {
			return domain.Run{}, runstore.ErrRunChildConflict
		}
		if !slices.ContainsFunc(parent.run.WorkflowSnapshot.Nodes, func(definition domain.WorkflowNode) bool {
			return definition.ID == nodeID && definition.Type == "sop"
		}) {
			return domain.Run{}, runstore.ErrRunChildConflict
		}
		return r.readLinkedChild(ctx, root, parent.run, node)
	})
}

// Use the catalog's generic precedence and write fence only for a new child.
// Reattaching already published work stays on its original frozen definition.
func (r *RunsRepo) lockChildWorkflow(ctx context.Context, proposed domain.WorkflowDefinition, projectID string) error {
	catalog := WorkflowsRepo{db: r.db}
	observed, err := catalog.resolveWorkflowDoc(ctx, proposed.ID)
	if err != nil {
		return childLookupError(err)
	}
	locked, err := catalog.lockWorkflowDoc(ctx, observed.ID)
	if err != nil {
		return childLookupError(err)
	}
	current, err := locked.definition()
	if err != nil {
		return childLookupError(err)
	}
	if current.Status == "archived" || !current.Generic && !domain.CatalogVisible(current.ProjectID, current.Shared, projectID) ||
		current.Generic != proposed.Generic || current.Version != proposed.Version || current.Revision != proposed.Revision ||
		!current.UpdatedAt.Equal(proposed.UpdatedAt) {
		return runstore.ErrRunChildConflict
	}
	return nil
}

func validChildProposal(run domain.Run) bool {
	wf, scope := run.WorkflowSnapshot, run.ExecutionContext.ProjectID
	if run.IsWorkspace() || run.Status != "running" || run.WorkflowID == "" || run.WorkflowID == domain.FreeCollaborationWorkflowID ||
		wf.ID != run.WorkflowID || !wf.Shared && !wf.Generic && wf.ProjectID != "" && wf.ProjectID != scope ||
		len(run.Nodes) != len(wf.Nodes) || len(run.Logs) != 0 || len(run.Telemetry) != 0 {
		return false
	}
	for _, definition := range wf.Nodes {
		node := run.Nodes[definition.ID]
		if node == nil || node.NodeID != definition.ID || node.Attempt != 0 || node.ChildRunID != "" || node.Status != "pending" {
			return false
		}
	}
	return true
}

func initializeStoredChild(run, root domain.Run, key childAttemptKey, now time.Time) domain.Run {
	run.ID = key.runID()
	run.ExecutionContext.RunID, run.ExecutionContext.TraceID = run.ID, root.ExecutionContext.TraceID
	run.OwnerInstanceID, run.Generation, run.LeaseUntil = "", 0, time.Time{}
	run.WorkspaceHost, run.WorkspaceRoot, run.WorkspaceCleanedAt, run.SandboxID = "", "", time.Time{}, ""
	run.WorkspaceEditorID, run.WorkspaceEditUntil, run.WorkspaceCleanupNotBefore = 0, time.Time{}, time.Time{}
	run.CancelRequested, run.PauseRequested = false, false
	run.AdmissionState, run.QueueEnteredAt, run.ConcurrencyExempt = "", time.Time{}, root.ConcurrencyExempt
	run.Revision, run.CreatedAt, run.UpdatedAt = 1, now, now
	run.Repository, run.Repositories = root.Repository, root.Repositories
	run.Events = slices.Clone(run.Events)
	for i := range run.Events {
		run.Events[i].RunID = run.ID
	}
	run.Artifacts = slices.Clone(run.Artifacts)
	for i := range run.Artifacts {
		run.Artifacts[i].RunID = run.ID
	}
	return run
}

func (r *RunsRepo) insertChildProjection(ctx context.Context, child domain.Run) error {
	if err := r.insertRun(ctx, child, ""); err != nil {
		return err
	}
	if len(child.Artifacts) == 0 {
		return nil
	}
	count, err := r.appendArtifacts(ctx, r.db.Collection(runEntries), child.ID, 0, child.Artifacts)
	if err != nil {
		return err
	}
	_, err = r.db.Collection(runSnapshots).UpdateOne(ctx, idFilter(child.ID), setFields(bson.D{{Key: "artifact_count", Value: count}}))
	return err
}

// Collect IDs with a lightweight projection, then lock root to parent. Root
// cleanup, cancellation and a conflicting parent decision all serialize here.
func (r *RunsRepo) readChildAncestors(ctx context.Context, parentID string, lock bool) ([]childAncestor, error) {
	var snapshots []runSnapshot
	seen := make(map[string]bool, maxSOPLineage)
	currentID := parentID
	opts := options.FindOne()
	if lock {
		opts.SetProjection(bson.D{{Key: "parent_run_id", Value: 1}})
	}
	for currentID != "" {
		if len(snapshots) == maxSOPLineage || seen[currentID] {
			return nil, runstore.ErrRunChildConflict
		}
		seen[currentID] = true
		var snapshot runSnapshot
		if err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(currentID), opts).Decode(&snapshot); err != nil {
			return nil, childLookupError(err)
		}
		snapshots = append(snapshots, snapshot)
		currentID = snapshot.ParentRunID
	}
	slices.Reverse(snapshots)
	ancestry := make([]childAncestor, 0, len(snapshots))
	lastID := ""
	for _, snapshot := range snapshots {
		id := snapshot.ID
		if lock {
			if err := r.lockRun(ctx, id, nil, &snapshot); err != nil {
				return nil, childLookupError(err)
			}
		}
		run, err := snapshot.decodeHeader()
		if err != nil {
			return nil, err
		}
		if snapshot.ParentRunID != lastID || run.ExecutionContext.ParentRunID != lastID || !liveStatus(run.Status) ||
			run.IsWorkspace() || run.CancelRequested {
			return nil, runstore.ErrRunChildConflict
		}
		if run.PauseRequested || !run.WorkspaceCleanedAt.IsZero() {
			return nil, runstore.ErrRunTargetUnavailable
		}
		if lastID == "" {
			if !validFixedBucket(snapshot.AdmissionBucket) || run.AdmissionState != "held" ||
				snapshot.WorkspaceRunID != "" || run.ExecutionContext.WorkspaceRunID != "" || !run.ExecutionContext.ExecutionPinned ||
				run.ExecutionContext.ExecutionMode != domain.ExecutionModeRunner || run.ExecutionContext.ExecutionRunnerID == "" ||
				run.ExecutionContext.RunnerWorkspaceLayout != domain.RunnerWorkspaceLayoutShared {
				return nil, runstore.ErrRunChildConflict
			}
		} else {
			root := ancestry[0].run
			if snapshot.AdmissionBucket != "" || snapshot.WorkspaceRunID != root.ID || !childMatchesWorkspace(root, run) {
				return nil, runstore.ErrRunChildConflict
			}
			if err := r.checkCanonicalChildNode(ctx, ancestry[len(ancestry)-1], run); err != nil {
				return nil, err
			}
		}
		ancestry = append(ancestry, childAncestor{run, snapshot})
		lastID = id
	}
	return ancestry, nil
}

func childMatchesWorkspace(root, child domain.Run) bool {
	parent, target := root.ExecutionContext, child.ExecutionContext
	return root.ID == target.WorkspaceRunID && parent.ProjectID == target.ProjectID && parent.ResponsibleUserID == target.ResponsibleUserID &&
		parent.IssueID == target.IssueID && parent.IssueNumber == target.IssueNumber && parent.TaskID == target.TaskID &&
		parent.TraceID == target.TraceID && parent.Purpose == target.Purpose && parent.EvolutionReplayID == target.EvolutionReplayID &&
		parent.SharedScheduleID == target.SharedScheduleID && parent.SharedScheduleVersion == target.SharedScheduleVersion && parent.ScheduleJobID == target.ScheduleJobID &&
		parent.ExecutionPinned == target.ExecutionPinned && parent.ExecutionMode == target.ExecutionMode && parent.ExecutionPool == target.ExecutionPool &&
		parent.ExecutionRunnerID == target.ExecutionRunnerID && parent.RunnerWorkspaceLayout == target.RunnerWorkspaceLayout &&
		root.WorkflowSnapshot.SandboxProfileID == child.WorkflowSnapshot.SandboxProfileID &&
		reflect.DeepEqual(root.WorkflowSnapshot.SandboxSnapshot, child.WorkflowSnapshot.SandboxSnapshot) &&
		slices.Equal(root.RepositoryContexts(), child.RepositoryContexts())
}

func seenChildWorkflow(ancestors []childAncestor, workflowID string) bool {
	return len(ancestors) >= maxSOPLineage || slices.ContainsFunc(ancestors, func(a childAncestor) bool { return a.run.WorkflowID == workflowID })
}

func childLookupError(err error) error {
	if errors.Is(err, mongo.ErrNoDocuments) {
		return runstore.ErrRunChildConflict
	}
	return err
}

func (r *RunsRepo) activeChildNode(ctx context.Context, parent childAncestor, nodeID, workflowID string) (domain.WorkflowNode, runEntry, domain.NodeRun, error) {
	var definition domain.WorkflowNode
	if parent.run.Status != "running" {
		return definition, runEntry{}, domain.NodeRun{}, runstore.ErrRunChildConflict
	}
	for _, candidate := range parent.run.WorkflowSnapshot.Nodes {
		if candidate.ID == nodeID && candidate.Type == "sop" && strings.TrimSpace(candidate.SOPWorkflowID) == workflowID {
			definition = candidate
			break
		}
	}
	if definition.ID == "" {
		return definition, runEntry{}, domain.NodeRun{}, runstore.ErrRunChildConflict
	}
	row, node, err := r.readParentNode(ctx, parent, nodeID)
	if err == nil && node.Status != "running" {
		err = runstore.ErrRunChildConflict
	}
	return definition, row, node, err
}

func (r *RunsRepo) readParentNode(ctx context.Context, parent childAncestor, nodeID string) (runEntry, domain.NodeRun, error) {
	var row runEntry
	var node domain.NodeRun
	filter := append(runKindFilter(parent.run.ID, nodeEntry), bson.E{Key: "key", Value: nodeID})
	if err := r.db.Collection(runEntries).FindOne(ctx, filter).Decode(&row); err != nil {
		return row, node, childLookupError(err)
	}
	if err := json.Unmarshal(row.Payload, &node); err != nil {
		return row, node, err
	}
	if node.NodeID != nodeID || row.Position < 0 || row.Position >= int64(parent.snapshot.NodeCount) {
		return row, node, runstore.ErrRunChildConflict
	}
	return row, node, nil
}

func (r *RunsRepo) checkCanonicalChildNode(ctx context.Context, parent childAncestor, child domain.Run) error {
	_, node, err := r.readParentNode(ctx, parent, child.ExecutionContext.ParentNodeID)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(parent.run.WorkflowSnapshot.Nodes, func(definition domain.WorkflowNode) bool {
		return definition.ID == node.NodeID && definition.Type == "sop" && strings.TrimSpace(definition.SOPWorkflowID) == child.WorkflowID
	}) {
		return runstore.ErrRunChildConflict
	}
	// Parent recovery may momentarily restore this node to pending while its
	// previously linked child is still independently executable.
	return r.checkCurrentChildReceipt(ctx, parent.run.ID, node, child)
}

func (r *RunsRepo) checkStoredChildAttachment(ctx context.Context, child domain.Run, lock bool) error {
	parentID := child.ExecutionContext.ParentRunID
	if parentID == "" {
		return runstore.ErrRunChildConflict
	}
	ancestors, err := r.readChildAncestors(ctx, parentID, lock)
	if err != nil {
		return err
	}
	root, parent := ancestors[0].run, ancestors[len(ancestors)-1]
	if !childMatchesWorkspace(root, child) {
		return runstore.ErrRunChildConflict
	}
	return r.checkCanonicalChildNode(ctx, parent, child)
}

func (r *RunsRepo) readLinkedChild(ctx context.Context, root, parent domain.Run, node domain.NodeRun) (domain.Run, error) {
	var snapshot runSnapshot
	if err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(node.ChildRunID)).Decode(&snapshot); err != nil {
		return domain.Run{}, childLookupError(err)
	}
	child, err := decodeNativeChildHeader(snapshot)
	if err != nil {
		return domain.Run{}, err
	}
	if snapshot.ParentRunID != parent.ID || child.ExecutionContext.ParentNodeID != node.NodeID ||
		!childMatchesWorkspace(root, child) {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	if err := r.checkCurrentChildReceipt(ctx, parent.ID, node, child); err != nil {
		return domain.Run{}, err
	}
	if err := r.loadRunEntries(ctx, &child, snapshot, nodesOnly); err != nil {
		return domain.Run{}, err
	}
	return child, nil
}

func (r *RunsRepo) checkCurrentChildReceipt(ctx context.Context, parentID string, node domain.NodeRun, child domain.Run) error {
	if node.ChildRunID != child.ID || node.Attempt <= 0 {
		return runstore.ErrRunChildConflict
	}
	var receipt childRunReceipt
	if err := r.db.Collection(runChildren).FindOne(ctx, bson.D{{Key: "child_run_id", Value: child.ID}}).Decode(&receipt); err != nil {
		return childLookupError(err)
	}
	// Resuming a parent can advance the node counter while keeping its child.
	// The receipt continues to identify the original publication attempt.
	if receipt.ID.ParentID != parentID || receipt.ID.NodeID != node.NodeID || receipt.ID.Attempt > node.Attempt ||
		!receipt.matchesNativeChild(child) {
		return runstore.ErrRunChildConflict
	}
	return nil
}

func (r *RunsRepo) publishChildLink(ctx context.Context, parent childAncestor, row runEntry, node domain.NodeRun, nodeName, workflowID string) error {
	run := parent.run
	next, err := encodeNode(run.ID, node.NodeID, row.Position, &node)
	if err != nil {
		return err
	}
	entries := r.db.Collection(runEntries)
	filter := append(runKindFilter(run.ID, nodeEntry), bson.E{Key: "position", Value: row.Position})
	update := setFields(bson.D{{Key: "payload", Value: next.Payload}, {Key: "stream_node", Value: next.StreamNode}})
	updated, err := entries.UpdateOne(ctx, filter, update)
	if err != nil {
		return err
	}
	if updated.MatchedCount != 1 {
		return runstore.ErrRunChildConflict
	}
	run.Revision++
	run.UpdatedAt = parent.snapshot.LeaseState.LeaseReadAt
	event := domain.RunEvent{ID: "sop-" + bson.NewObjectID().Hex(), RunID: run.ID, NodeID: node.NodeID,
		Type: "sop.started", Message: nodeName + " 启动子流程 " + workflowID, Timestamp: run.UpdatedAt}
	entry, err := encodeEntry(run.ID, eventEntry, int64(parent.snapshot.EventCount), event.ID, event)
	if err != nil {
		return err
	}
	if _, err := entries.InsertOne(ctx, entry); err != nil {
		return err
	}
	return r.writeSnapshot(ctx, run, bson.D{{Key: "write_revision", Value: run.Revision},
		{Key: "event_count", Value: parent.snapshot.EventCount + 1}, {Key: "has_event_list", Value: true}})
}

func (r *RunsRepo) ensureChildCanQueue(ctx context.Context, task domain.RunnerTask) error {
	if task.ExecutionLeaseOwner == "" || task.ExecutionLeaseGeneration <= 0 || task.ExecutionNodeAttempt <= 0 ||
		task.Invocation == nil || task.Invocation.RunID != task.RunID || task.Invocation.NodeID != task.NodeID {
		return runnertaskstore.ErrTaskConflict
	}
	var observed runSnapshot
	if err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(task.RunID)).Decode(&observed); err != nil {
		return childTaskConflict(err)
	}
	child, err := decodeNativeChildHeader(observed)
	if err != nil {
		return childTaskConflict(err)
	}
	workspaceID := child.ExecutionContext.WorkspaceRunID
	if strings.ContainsAny(workspaceID, "/\\") || task.Workspace != "runs/"+workspaceID+"/workspace" ||
		child.ExecutionContext.ExecutionRunnerID != task.RunnerID {
		return runnertaskstore.ErrTaskConflict
	}
	if err := r.checkStoredChildAttachment(ctx, child, true); err != nil {
		return childTaskConflict(err)
	}
	var snapshot runSnapshot
	if err := r.lockRun(ctx, task.RunID, nil, &snapshot); err != nil {
		return childTaskConflict(err)
	}
	lease := runstore.Lease(snapshot.LeaseState.Lease)
	if snapshot.LeaseState.Status != "running" || !lease.HeldBy(task.ExecutionLeaseOwner, task.ExecutionLeaseGeneration, snapshot.LeaseState.LeaseReadAt) ||
		snapshot.Control != nil && (snapshot.Control.Cancel || snapshot.Control.Pause) {
		return runnertaskstore.ErrTaskConflict
	}
	_, node, err := r.readParentNode(ctx, childAncestor{child, snapshot}, task.NodeID)
	if err != nil {
		return childTaskConflict(err)
	}
	if node.Attempt != task.ExecutionNodeAttempt || (node.Status != "running" && node.Status != "pending_input") {
		return runnertaskstore.ErrTaskConflict
	}
	return nil
}

func childTaskConflict(err error) error {
	if errors.Is(err, mongo.ErrNoDocuments) || errors.Is(err, runstore.ErrRunChildConflict) || errors.Is(err, runstore.ErrRunTargetUnavailable) {
		return runnertaskstore.ErrTaskConflict
	}
	return err
}

// Called under the workspace owner's write fence. Runner queue insertion
// takes that same fence and cannot create work after this ceases to be live.
func (r *RunsRepo) childWorkspaceBusy(ctx context.Context, workspaceID string) (bool, error) {
	if live, err := r.hasWorkspaceConsumers(ctx, workspaceID, false, "running", "waiting", "queued"); live || err != nil {
		return live, err
	}
	filter := bson.D{{Key: "workspace_run_id", Value: workspaceID}}
	opts := options.Find().SetProjection(bson.D{{Key: "child_run_id", Value: 1}, {Key: "_id", Value: 0}}).SetBatchSize(64)
	rows, err := r.db.Collection(runChildren).Find(ctx, filter, opts)
	if err != nil {
		return false, err
	}
	defer rows.Close(ctx)
	ids := make([]string, 0, 64)
	for rows.Next(ctx) {
		var receipt childRunReceipt
		if err := rows.Decode(&receipt); err != nil {
			return false, err
		}
		ids = append(ids, receipt.ChildID)
		if len(ids) == cap(ids) {
			if busy, err := outstandingChildRunnerWork(ctx, r.db, ids); busy || err != nil {
				return busy, err
			}
			ids = ids[:0]
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	return outstandingChildRunnerWork(ctx, r.db, ids)
}

func outstandingChildRunnerWork(ctx context.Context, db *mongo.Database, ids []string) (bool, error) {
	if len(ids) == 0 {
		return false, nil
	}
	return outstandingRunnerWork(ctx, db, bson.E{Key: "run_id", Value: bson.D{{Key: "$in", Value: ids}}})
}
