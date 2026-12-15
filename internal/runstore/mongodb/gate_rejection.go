// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

var _ runstore.GateRejections = (*FixedTargetLifecycle)(nil)

func (r *FixedTargetLifecycle) PutGateRejectionAtRevision(run domain.Run, revision int, rejection runstore.GateRejection) error {
	return r.writeRun(run, &revision, &rejection)
}

func (r *RunsRepo) guardGateRejection(ctx context.Context, snapshot runSnapshot, run domain.Run, rejection runstore.GateRejection) error {
	// Admission and workspace cleanup use the same locked snapshot. A
	// capability read made before cleanup or slot release cannot authorize rework.
	if !validFixedBucket(snapshot.AdmissionBucket) || snapshot.ParentRunID != "" || snapshot.WorkspaceRunID != "" {
		return runstore.ErrRunDecisionStale
	}
	var entry runEntry
	filter := append(runKindFilter(run.ID, nodeEntry), bson.E{Key: "key", Value: rejection.NodeID})
	err := r.db.Collection(runEntries).FindOne(ctx, filter).Decode(&entry)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return runstore.ErrRunDecisionStale
	}
	if err != nil {
		return err
	}
	var node domain.NodeRun
	if err := json.Unmarshal(entry.Payload, &node); err != nil {
		return err
	}
	if !rejection.Matches(run, &node) || rejection.Target(run.WorkflowSnapshot) == "" {
		return runstore.ErrRunDecisionStale
	}

	// Project membership and stored administrator roles can change while the
	// control request is in flight. Fence that authority in the same write.
	denied := apperr.New(apperr.Forbidden, "只有项目成员、项目 Owner 或平台管理员可以退回该运行")
	if rejection.ActorID <= 0 || run.ExecutionContext.ProjectID == "" {
		return denied
	}
	projects := ProjectsRepo{db: r.db}
	projection := append(projectMembershipProjection(), bson.E{Key: "archived_at_ns", Value: 1})
	project, err := projects.lockProject(ctx, run.ExecutionContext.ProjectID, projection)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && project.ArchivedAtNS != nil {
		return denied
	}
	if err != nil {
		return err
	}
	if project.membership().HasWritableMember(rejection.ActorID) || rejection.AllowlistedAdmin {
		return nil
	}
	var account accountDoc
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "write_guard", Value: 1}}}}
	err = r.db.Collection(accountEntries).FindOneAndUpdate(ctx, idFilter(rejection.ActorID), update).Decode(&account)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && !domain.IsPlatformAdmin(account.user()) {
		return denied
	}
	return err
}
