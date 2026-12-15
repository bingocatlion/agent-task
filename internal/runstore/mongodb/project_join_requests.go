// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"time"
	"unicode/utf8"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const projectJoinRequests = "execution_project_join_requests"

type projectJoinRequestDoc struct {
	ID           int64  `bson:"_id"`
	ProjectID    string `bson:"project_id"`
	UserID       int64  `bson:"user_id"`
	Role         string `bson:"role"`
	Reason       string `bson:"reason"`
	Status       string `bson:"status"`
	ReviewerID   int64  `bson:"reviewer_user_id,omitempty"`
	CreatedAtNS  int64  `bson:"created_at_ns"`
	UpdatedAtNS  int64  `bson:"updated_at_ns"`
	ReviewedAtNS *int64 `bson:"reviewed_at_ns,omitempty"`
}

func (doc projectJoinRequestDoc) request() domain.ProjectJoinRequest {
	return domain.ProjectJoinRequest{
		ID: doc.ID, ProjectID: doc.ProjectID, UserID: doc.UserID, Role: doc.Role, Reason: doc.Reason,
		Status: doc.Status, ReviewerID: doc.ReviewerID, ReviewedAt: timeFromUnixNS(doc.ReviewedAtNS),
		CreatedAt: time.Unix(0, doc.CreatedAtNS).UTC(), UpdatedAt: time.Unix(0, doc.UpdatedAtNS).UTC(),
	}
}

func (r *ProjectsRepo) lockJoinProject(ctx context.Context, id string) (projectDoc, error) {
	projection := append(projectMembershipProjection(), bson.E{Key: "archived_at_ns", Value: 1})
	project, err := r.lockProject(ctx, id, projection)
	if errors.Is(err, mongo.ErrNoDocuments) || project.ArchivedAtNS != nil {
		return projectDoc{}, apperr.New(apperr.NotFound, "项目不存在或已删除")
	}
	return project, err
}

func (r *ProjectsRepo) CreateProjectJoinRequest(projectID string, userID int64, role, reason string) (domain.ProjectJoinRequest, error) {
	if userID <= 0 {
		return domain.ProjectJoinRequest{}, apperr.New(apperr.Invalid, "申请用户无效")
	}
	role, valid := domain.NormalizeProjectMemberRole(role)
	if !valid {
		return domain.ProjectJoinRequest{}, apperr.New(apperr.Invalid, "角色只能是 maintainer、member 或 viewer")
	}
	if utf8.RuneCountInString(reason) > domain.ProjectJoinReasonMaxRunes {
		return domain.ProjectJoinRequest{}, apperr.New(apperr.Invalid, "申请理由不能超过 500 字")
	}
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.ProjectJoinRequest, error) {
		var zero domain.ProjectJoinRequest
		project, err := r.lockJoinProject(ctx, projectID)
		if err != nil {
			return zero, err
		}
		if project.OwnerID == userID {
			return zero, apperr.New(apperr.Conflict, "你已经是该项目的 Owner")
		}
		if project.membership().HasMember(userID) {
			return zero, apperr.New(apperr.Conflict, "你已经是该项目的成员")
		}
		collection := r.db.Collection(projectJoinRequests)
		filter := bson.D{
			{Key: "project_id", Value: projectID}, {Key: "user_id", Value: userID}, {Key: "status", Value: domain.JoinRequestPending},
		}
		var pending projectJoinRequestDoc
		opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
		if err := collection.FindOne(ctx, filter, opts).Decode(&pending); err == nil {
			return zero, apperr.New(apperr.Conflict, "已有待审批的申请，请等待处理").With("requestId", pending.ID)
		} else if !errors.Is(err, mongo.ErrNoDocuments) {
			return zero, err
		}
		id, err := nextProjectSequence(ctx, r.db, projectJoinRequests)
		if err != nil {
			return zero, err
		}
		now := time.Now().UnixNano()
		doc := projectJoinRequestDoc{
			ID: id, ProjectID: projectID, UserID: userID, Role: role, Reason: reason,
			Status: domain.JoinRequestPending, CreatedAtNS: now, UpdatedAtNS: now,
		}
		if _, err := collection.InsertOne(ctx, doc); err != nil {
			if mongo.IsDuplicateKeyError(err) {
				return zero, errWriteRace
			}
			return zero, err
		}
		return doc.request(), nil
	})
}

func (r *ProjectsRepo) ProjectJoinRequest(id int64) (domain.ProjectJoinRequest, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	var doc projectJoinRequestDoc
	if err := r.db.Collection(projectJoinRequests).FindOne(ctx, idFilter(id)).Decode(&doc); err != nil {
		return domain.ProjectJoinRequest{}, false
	}
	return doc.request(), true
}

func (r *ProjectsRepo) ProjectJoinRequests(projectIDs []string, userID int64, status string) ([]domain.ProjectJoinRequest, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := bson.D{}
	if len(projectIDs) != 0 {
		filter = append(filter, bson.E{Key: "project_id", Value: bson.D{{Key: "$in", Value: projectIDs}}})
	}
	if userID > 0 {
		filter = append(filter, bson.E{Key: "user_id", Value: userID})
	}
	if status != "" {
		filter = append(filter, bson.E{Key: "status", Value: status})
	}
	opts := options.Find().SetSort(bson.D{{Key: "_id", Value: -1}})
	rows, err := r.db.Collection(projectJoinRequests).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var docs []projectJoinRequestDoc
	if err := rows.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := make([]domain.ProjectJoinRequest, 0, len(docs))
	for _, doc := range docs {
		out = append(out, doc.request())
	}
	return out, nil
}

func (r *ProjectsRepo) ReviewProjectJoinRequest(id, reviewerID int64, admin, approve bool, role string) (domain.ProjectJoinRequest, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.ProjectJoinRequest, error) {
		var zero domain.ProjectJoinRequest
		doc, err := r.readJoinRequest(ctx, idFilter(id))
		if err != nil {
			return zero, err
		}
		if doc.Status != domain.JoinRequestPending {
			return zero, apperr.New(apperr.Conflict, "申请已处理，请刷新后查看")
		}
		project, err := r.lockJoinProject(ctx, doc.ProjectID)
		if err != nil {
			return zero, err
		}
		membership := project.membership()
		if reviewerID <= 0 || !admin && !domain.CanReviewProjectJoin(membership, reviewerID) {
			return zero, apperr.New(apperr.Forbidden, "只有项目 Owner、维护者或平台管理员可以审批加入申请")
		}
		now := time.Now().UnixNano()
		doc.Status, doc.ReviewerID, doc.ReviewedAtNS, doc.UpdatedAtNS = domain.JoinRequestRejected, reviewerID, &now, now
		if approve {
			grantedRole, valid := domain.NormalizeProjectMemberRole(role)
			if !valid {
				return zero, apperr.New(apperr.Invalid, "角色只能是 maintainer、member 或 viewer")
			}
			if grantedRole == domain.ProjectRoleMaintainer && !admin && membership.OwnerID != reviewerID {
				return zero, apperr.New(apperr.Forbidden, "只有项目 Owner 或平台管理员可以授予维护者角色")
			}
			if doc.UserID <= 0 {
				return zero, apperr.New(apperr.Invalid, "申请用户无效")
			}
			if membership.HasMember(doc.UserID) {
				return zero, apperr.New(apperr.Conflict, "申请人已是项目 Owner 或成员，请刷新后查看")
			}
			membership.Members = append(membership.Members, domain.ProjectMember{UserID: doc.UserID, Role: grantedRole})
			roster, err := sortedProjectMembers(membership.Members)
			if err != nil {
				return zero, err
			}
			fields := bson.D{
				{Key: "members", Value: roster}, {Key: "member_count", Value: len(roster)}, {Key: "updated_at_ns", Value: now},
			}
			if _, err := r.db.Collection(projectEntries).UpdateOne(ctx, idFilter(project.ID), bson.D{{Key: "$set", Value: fields}}); err != nil {
				return zero, err
			}
			doc.Status, doc.Role = domain.JoinRequestApproved, grantedRole
		}
		return doc.request(), r.writeJoinDecision(ctx, doc)
	})
}

func (r *ProjectsRepo) WithdrawProjectJoinRequest(id, userID int64) (domain.ProjectJoinRequest, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.ProjectJoinRequest, error) {
		filter := append(idFilter(id), bson.E{Key: "user_id", Value: userID})
		doc, err := r.readJoinRequest(ctx, filter)
		if err != nil {
			return domain.ProjectJoinRequest{}, err
		}
		if doc.Status != domain.JoinRequestPending {
			return domain.ProjectJoinRequest{}, apperr.New(apperr.Conflict, "申请已处理，无法撤回")
		}
		doc.Status, doc.UpdatedAtNS = domain.JoinRequestWithdrawn, time.Now().UnixNano()
		return doc.request(), r.writeJoinDecision(ctx, doc)
	})
}

func (r *ProjectsRepo) readJoinRequest(ctx context.Context, filter bson.D) (projectJoinRequestDoc, error) {
	var doc projectJoinRequestDoc
	err := r.db.Collection(projectJoinRequests).FindOne(ctx, filter).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return projectJoinRequestDoc{}, apperr.New(apperr.NotFound, "申请不存在")
	}
	return doc, err
}

func (r *ProjectsRepo) writeJoinDecision(ctx context.Context, doc projectJoinRequestDoc) error {
	filter := append(idFilter(doc.ID), bson.E{Key: "status", Value: domain.JoinRequestPending})
	result, err := r.db.Collection(projectJoinRequests).ReplaceOne(ctx, filter, doc)
	if err == nil && result.MatchedCount == 0 {
		return errWriteRace
	}
	return err
}
