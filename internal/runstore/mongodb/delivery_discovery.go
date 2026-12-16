// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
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
		candidate, err := r.dispatchedMR(ctx, d)
		if errors.Is(err, mongo.ErrNoDocuments) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		if candidate.RunID == "" {
			continue
		}
		key := domain.MRDeliveryKey{Project: candidate.Row.MRProject, IID: candidate.Row.MRIID}
		err = r.db.Collection(mrDeliveryStates).FindOne(ctx, idFilter(key)).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			out = append(out, candidate)
		} else if err != nil {
			return nil, "", err
		}
	}
	if len(docs) == limit {
		return out, docs[len(docs)-1].RunID, nil
	}
	return out, "", nil
}

func (r *DeliveryRepo) dispatchedMR(ctx context.Context, d issueDispatchReceipt) (deliverystore.PollClaim, error) {
	var zero deliverystore.PollClaim
	repo := d.Task.Repository
	if d.ImportedFrom != nil || d.Progress == nil || d.Progress.Status != "completed" ||
		d.Task.TriggerOrigin != "manual" || d.ActorID <= 0 || repo.RepositoryID == "" || repo.ReadOnly || repo.WorkBranch == "" ||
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
	if run.Repository.RepositoryID != repo.RepositoryID || run.Repository.WorkBranch != repo.WorkBranch || run.Repository.CloneURL != repo.CloneURL || run.Repository.ReadOnly {
		return zero, nil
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
		if a.Attempt != node.Attempt || a.Size > 8192 || a.RepositoryDir != "" && a.RepositoryDir != repo.WorkspaceDir {
			return zero, nil
		}
		if err := runs.hydrateArtifact(ctx, &a); err != nil {
			return zero, err
		}
		raw := strings.TrimSpace(a.Content)
		project, iid, canonical, ok := domain.ParseDeliveryMRURL(raw)
		if !ok || canonical != raw {
			return zero, nil
		}
		clone, _, err := gitwork.GitHTTPRepositoryURL(repo.CloneURL)
		if err != nil || !strings.HasPrefix(canonical, strings.TrimSuffix(clone, ".git")+"/") {
			return zero, nil
		}
		return deliverystore.PollClaim{ProjectID: d.ProjectID, RepositoryID: repo.RepositoryID, RunID: run.ID, WorkBranch: repo.WorkBranch, Row: domain.MRDeliveryState{MRProject: project, MRIID: iid, MRURL: canonical, IssueID: d.ID.IssueID, RegisteredBy: d.ActorID}}, nil
	}
	return zero, cursor.Err()
}
