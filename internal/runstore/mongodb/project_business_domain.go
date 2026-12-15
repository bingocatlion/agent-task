// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const projectBusinessDomainHistory = "execution_project_business_domain_history"

type projectBusinessDomainDoc struct {
	ID           int64  `bson:"_id"`
	ProjectID    string `bson:"project_id"`
	FromDomainID string `bson:"from_domain_id"`
	ToDomainID   string `bson:"to_domain_id"`
	ActorID      int64  `bson:"actor_user_id"`
	Reason       string `bson:"reason"`
	CreatedAtNS  int64  `bson:"created_at_ns"`
}

func (r *ProjectsRepo) SetProjectBusinessDomain(projectID, expectedID, targetID string, actorID int64, reason string, ownerOnly bool) error {
	reason = strings.TrimSpace(reason)
	if utf8.RuneCountInString(reason) > 500 {
		return apperr.New(apperr.Invalid, "归属调整原因不能超过 500 字")
	}
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		projection := bson.D{{Key: "_id", Value: 1}, {Key: "owner_user_id", Value: 1}, {Key: "business_domain_id", Value: 1}}
		project, err := r.lockProject(ctx, projectID, projection)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, apperr.New(apperr.NotFound, "项目或业务域不存在")
		}
		if err != nil {
			return struct{}{}, err
		}
		if ownerOnly && (actorID <= 0 || project.OwnerID != actorID || project.BusinessDomainID != "") {
			return struct{}{}, apperr.New(apperr.Forbidden, "项目 Owner 或归属已变化，当前用户不能设置首次归属")
		}
		if project.BusinessDomainID != expectedID {
			return struct{}{}, apperr.New(apperr.Conflict, "项目归属已变化，请刷新后重试")
		}
		if expectedID == targetID {
			return struct{}{}, nil
		}
		if targetID != "" {
			target, err := lockBusinessDomain(ctx, r.db, targetID)
			if errors.Is(err, mongo.ErrNoDocuments) {
				return struct{}{}, apperr.New(apperr.NotFound, "项目或业务域不存在")
			}
			if err != nil {
				return struct{}{}, err
			}
			if !target.Active {
				return struct{}{}, apperr.New(apperr.Invalid, "已停用的业务域不能接收项目")
			}
		}
		id, err := nextProjectSequence(ctx, r.db, projectBusinessDomainHistory)
		if err != nil {
			return struct{}{}, err
		}
		now := time.Now().UnixNano()
		fields := bson.D{{Key: "business_domain_id", Value: targetID}, {Key: "updated_at_ns", Value: now}}
		if _, err := r.db.Collection(projectEntries).UpdateOne(ctx, idFilter(projectID), bson.D{{Key: "$set", Value: fields}}); err != nil {
			return struct{}{}, err
		}
		doc := projectBusinessDomainDoc{
			ID: id, ProjectID: projectID, FromDomainID: expectedID, ToDomainID: targetID, ActorID: actorID, Reason: reason, CreatedAtNS: now,
		}
		_, err = r.db.Collection(projectBusinessDomainHistory).InsertOne(ctx, doc)
		return struct{}{}, err
	})
	return err
}

func (r *ProjectsRepo) ProjectBusinessDomainHistory(projectID string) ([]domain.BusinessDomainAssignment, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := bson.D{{Key: "project_id", Value: projectID}}
	opts := options.Find().SetSort(bson.D{{Key: "_id", Value: -1}}).SetLimit(100)
	rows, err := r.db.Collection(projectBusinessDomainHistory).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var docs []projectBusinessDomainDoc
	if err := rows.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := make([]domain.BusinessDomainAssignment, 0, len(docs))
	for _, doc := range docs {
		out = append(out, domain.BusinessDomainAssignment{
			ID: doc.ID, ProjectID: doc.ProjectID, FromDomainID: doc.FromDomainID, ToDomainID: doc.ToDomainID,
			ActorID: doc.ActorID, Reason: doc.Reason, CreatedAt: time.Unix(0, doc.CreatedAtNS).UTC(),
		})
	}
	return out, nil
}
