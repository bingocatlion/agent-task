// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"strings"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/gitwork"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// DiscoverMRPage returns candidates, never ledger entries. The remote server
// must confirm the MR and original work branch before RecordMRPoll claims it.
func (r *DeliveryRepo) DiscoverMRPage(ctx context.Context, after string, limit int) ([]deliverystore.PollClaim, string, error) {
	if limit <= 0 || limit > projectReadBatchSize {
		return nil, "", errors.New("invalid discovery page size")
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := bson.M{"run_id": bson.M{"$gt": after}, "progress.status": "completed", "actor_id": bson.M{"$gt": 0}}
	cursor, err := r.db.Collection(issueDispatchReceipts).Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "run_id", Value: 1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, "", err
	}
	defer cursor.Close(ctx)
	var docs []issueDispatchReceipt
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, "", err
	}
	var out []deliverystore.PollClaim
	for _, d := range docs {
		candidates, err := r.dispatchedMRs(ctx, d)
		if errors.Is(err, mongo.ErrNoDocuments) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		for _, candidate := range candidates {
			key := domain.MRDeliveryKey{Project: candidate.Row.MRProject, IID: candidate.Row.MRIID}
			err = r.db.Collection(mrDeliveryStates).FindOne(ctx, idFilter(key)).Err()
			if errors.Is(err, mongo.ErrNoDocuments) {
				out = append(out, candidate)
			} else if err != nil {
				return nil, "", err
			}
		}
	}
	if len(docs) == limit {
		return out, docs[len(docs)-1].RunID, nil
	}
	return out, "", nil
}

func (r *DeliveryRepo) dispatchedMRs(ctx context.Context, d issueDispatchReceipt) ([]deliverystore.PollClaim, error) {
	refs, err := r.dispatchedMRReferences(ctx, d)
	// Managed Gongfeng links have checkout identity but no fixed Worker poller.
	return slices.DeleteFunc(refs, func(ref deliverystore.PollClaim) bool {
		return pollRepositoryURL(ref.Row.MRProject) == ""
	}), err
}

// dispatchedMRReferences reads exact checkout and attempt output from the
// frozen dispatch. A reference still needs a scoped provider observation.
func (r *DeliveryRepo) dispatchedMRReferences(ctx context.Context, d issueDispatchReceipt) ([]deliverystore.PollClaim, error) {
	var zero []deliverystore.PollClaim
	if d.ImportedFrom != nil || d.Progress == nil || d.Progress.Status != "completed" ||
		d.Task.TriggerOrigin != "manual" || d.ActorID <= 0 ||
		d.Task.RunID != d.RunID || d.Task.ID != d.TaskID ||
		d.Task.IssueID != d.ID.IssueID || d.Task.WorkflowID != d.WorkflowID {
		return zero, nil
	}
	var snap runSnapshot
	if err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(d.RunID)).Decode(&snap); err != nil {
		return zero, err
	}
	run, err := snap.decodeHeader()
	if err != nil {
		return zero, err
	}
	ec := run.ExecutionContext
	if snap.IssueDeletionID != "" || snap.ArtifactCount == 0 || run.Status != "succeeded" || run.Revision != d.Progress.RunRevision ||
		run.WorkflowID != d.WorkflowID || run.IsWorkspace() || isNestedRunID(run.ID) ||
		ec.ParentRunID != "" || ec.WorkspaceRunID != "" || ec.ProjectID != d.ProjectID ||
		ec.TaskID != d.TaskID || ec.IssueID != d.ID.IssueID || ec.ResponsibleUserID != d.ActorID ||
		ec.ExecutionMode != "runner" || ec.ExecutionRunnerID == "" || !ec.ExecutionPinned {
		return zero, nil
	}
	bindings := d.deliveryBindings()
	byDir := d.checkedDeliveryDirectories(run)
	if byDir == nil {
		return nil, nil
	}
	runs := RunsRepo{db: r.db}
	if err := runs.loadRunEntries(ctx, &run, snap, nodesOnly); err != nil {
		return zero, err
	}
	node := run.Nodes["mr"]
	if node == nil || node.Status != "succeeded" || node.NodeID != "mr" || node.Attempt <= 0 {
		return zero, nil
	}
	// Only the latest explicit MR output is eligible. Never scan a patch,
	// description, arbitrary log, or quoted URL for a trusted destination.
	cursor, err := r.db.Collection(runEntries).Find(ctx, runKindFilter(run.ID, artifactEntry), options.Find().SetSort(bson.D{{Key: "position", Value: -1}}))
	if err != nil {
		return zero, err
	}
	defer cursor.Close(ctx)
	seen := map[string]bool{}
	claims := map[string]deliverystore.PollClaim{}
	for cursor.Next(ctx) {
		var entry runEntry
		if err := cursor.Decode(&entry); err != nil {
			return zero, err
		}
		a, err := decodeArtifact(entry)
		if err != nil {
			return zero, err
		}
		if a.Name != "mr-body" || a.NodeID != "mr" || domain.MRArtifactPriority(a.Name, a.Path, a.NodeID) <= 0 {
			continue
		}
		dir := a.RepositoryDir
		if dir == "" && len(bindings) == 1 {
			dir = bindings[0].WorkspaceDir
		}
		repo, ok := byDir[dir]
		if !ok || repo.Excluded || seen[dir] {
			continue
		}
		// Never fall back to an older output when this checkout's latest one is invalid.
		seen[dir] = true
		if a.Attempt != node.Attempt || a.Size > 8192 {
			continue
		}
		if err := runs.hydrateArtifact(ctx, &a); err != nil {
			return nil, err
		}
		raw := strings.TrimSpace(a.Content)
		project, iid, canonical, ok := domain.ParseDeliveryMRURL(raw)
		clone, _, err := gitwork.GitHTTPRepositoryURL(repo.CloneURL)
		if !ok || canonical != raw || err != nil || reviewRepositoryURL(project) != strings.TrimSuffix(clone, ".git") {
			continue
		}
		claims[dir] = deliverystore.PollClaim{ProjectID: d.ProjectID, RepositoryID: repo.RepositoryID, RunID: run.ID, WorkBranch: repo.WorkBranch, Row: domain.MRDeliveryState{MRProject: project, MRIID: iid, MRURL: canonical, IssueID: d.ID.IssueID, RegisteredBy: d.ActorID}}
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	var out []deliverystore.PollClaim
	for _, b := range bindings {
		if claim, ok := claims[b.WorkspaceDir]; ok {
			out = append(out, claim)
		}
	}
	return out, nil
}

func reviewRepositoryURL(project string) string {
	if remote := pollRepositoryURL(project); remote != "" {
		return remote
	}
	if repo, ok := domain.ParseGongfengRepoURL(project); ok && repo.Project == project {
		return repo.WebURL
	}
	return ""
}

// A legacy receipt only proves one checkout. Always compare the entire
// ordered Run snapshot, even when the Issue has no explicit repository IDs.
func (d issueDispatchReceipt) checkedDeliveryDirectories(run domain.Run) map[string]deliveryBinding {
	if d.RunID != run.ID || d.Progress == nil || d.Progress.Status != "completed" || d.Progress.RunRevision != run.Revision || run.Status != "succeeded" {
		return nil
	}
	bindings := d.deliveryBindings()
	contexts := run.RepositoryContexts()
	if len(contexts) != len(bindings) || !bindings[0].matches(d.Task.Repository) || !bindings[0].matches(run.Repository) {
		return nil
	}
	byDir := map[string]deliveryBinding{}
	seenIDs := map[string]bool{}
	seenRemotes := map[string]bool{}
	for i, b := range bindings {
		_, dup := byDir[b.WorkspaceDir]
		if !b.matches(contexts[i]) || dup || b.RepositoryID == "" || seenIDs[b.RepositoryID] || len(bindings) > 1 && b.WorkspaceDir == "" {
			return nil
		}
		seenIDs[b.RepositoryID] = true
		byDir[b.WorkspaceDir] = b
		if b.Excluded {
			continue
		}
		clone, _, err := gitwork.GitHTTPRepositoryURL(b.CloneURL)
		remote := strings.ToLower(strings.TrimSuffix(clone, ".git"))
		if err != nil || b.WorkBranch == "" || seenRemotes[remote] {
			return nil
		}
		seenRemotes[remote] = true
	}
	return byDir
}
