// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

// ReviewProjectJoinRequest settles an approval and its membership grant in
// one project-row LWT, including the reviewer and roster authority observed.
func (r *ProjectsRepo) ReviewProjectJoinRequest(id, reviewerID int64, admin, approve bool, role string) (domain.ProjectJoinRequest, error) {
	return retryProjectJoin(func(ctx context.Context) (domain.ProjectJoinRequest, error) {
		current, requests, index, err := r.readJoinForChange(ctx, id)
		if err != nil {
			return domain.ProjectJoinRequest{}, err
		}
		request := requests[index]
		if request.Status != domain.JoinRequestPending {
			return domain.ProjectJoinRequest{}, apperr.New(apperr.Conflict, "申请已处理，请刷新后查看")
		}
		if !current.archived.IsZero() {
			return domain.ProjectJoinRequest{}, joinProjectUnavailable()
		}
		membership := current.membership()
		if reviewerID <= 0 || !admin && !domain.CanReviewProjectJoin(membership, reviewerID) {
			return domain.ProjectJoinRequest{}, apperr.New(apperr.Forbidden, "只有项目 Owner、维护者或平台管理员可以审批加入申请")
		}
		next := current
		now := projectJoinDecisionTime(request.UpdatedAt)
		request.Status, request.ReviewerID, request.ReviewedAt, request.UpdatedAt = domain.JoinRequestRejected, reviewerID, &now, now
		if approve {
			next, request, err = approveProjectJoin(current, request, membership, reviewerID, admin, role)
			if err != nil {
				return domain.ProjectJoinRequest{}, err
			}
		}
		requests[index] = request
		return request, r.writeProjectJoinState(ctx, current, next, requests)
	})
}

func approveProjectJoin(current projectRecord, request domain.ProjectJoinRequest, membership domain.Project,
	reviewerID int64, admin bool, role string,
) (projectRecord, domain.ProjectJoinRequest, error) {
	role, valid := domain.NormalizeProjectMemberRole(role)
	if !valid {
		return projectRecord{}, domain.ProjectJoinRequest{}, apperr.New(apperr.Invalid, "角色只能是 maintainer、member 或 viewer")
	}
	if role == domain.ProjectRoleMaintainer && !admin && membership.OwnerID != reviewerID {
		return projectRecord{}, domain.ProjectJoinRequest{}, apperr.New(apperr.Forbidden, "只有项目 Owner 或平台管理员可以授予维护者角色")
	}
	if membership.HasMember(request.UserID) {
		return projectRecord{}, domain.ProjectJoinRequest{}, apperr.New(apperr.Conflict, "申请人已是项目 Owner 或成员，请刷新后查看")
	}
	if current.rosterVersion == math.MaxInt64 {
		return projectRecord{}, domain.ProjectJoinRequest{}, errors.New("ScyllaDB execution roster version is exhausted")
	}
	next := current
	var err error
	next.members, err = normalizeProjectMembers(append(slices.Clone(current.members), domain.ProjectMember{UserID: request.UserID, Role: role}))
	if err != nil {
		return projectRecord{}, domain.ProjectJoinRequest{}, err
	}
	next.rosterVersion++
	at := request.UpdatedAt.Truncate(time.Millisecond)
	if at.After(next.updated) {
		next.updated = at
	}
	request.Role, request.Status = role, domain.JoinRequestApproved
	return next, request, nil
}

func (r *ProjectsRepo) WithdrawProjectJoinRequest(id, userID int64) (domain.ProjectJoinRequest, error) {
	return retryProjectJoin(func(ctx context.Context) (domain.ProjectJoinRequest, error) {
		current, requests, index, err := r.readJoinForChange(ctx, id)
		if err != nil {
			return domain.ProjectJoinRequest{}, err
		}
		request := requests[index]
		if request.UserID != userID {
			return domain.ProjectJoinRequest{}, joinRequestUnavailable()
		}
		if request.Status != domain.JoinRequestPending {
			return domain.ProjectJoinRequest{}, apperr.New(apperr.Conflict, "申请已处理，无法撤回")
		}
		request.Status, request.UpdatedAt = domain.JoinRequestWithdrawn, projectJoinDecisionTime(request.UpdatedAt)
		requests[index] = request
		return request, r.writeProjectJoinState(ctx, current, current, requests)
	})
}

func (r *ProjectsRepo) readJoinForChange(ctx context.Context, id int64) (projectRecord, []domain.ProjectJoinRequest, int, error) {
	projectID, found, err := r.projectForJoinID(ctx, id)
	if err != nil {
		return projectRecord{}, nil, -1, err
	}
	if !found {
		return projectRecord{}, nil, -1, joinRequestUnavailable()
	}
	row, found, err := r.readRecordWith(ctx, projectID, projectJoinRequestsColumn|r.workerClaims.projectColumns())
	if err != nil {
		return projectRecord{}, nil, -1, err
	}
	if !found {
		return projectRecord{}, nil, -1, joinRequestUnavailable()
	}
	requests, err := decodeProjectJoinState(row)
	if err != nil {
		return projectRecord{}, nil, -1, err
	}
	index := projectJoinIndex(requests, id)
	if index < 0 {
		return projectRecord{}, nil, -1, joinRequestUnavailable()
	}
	return row, requests, index, nil
}

func projectJoinDecisionTime(previous time.Time) time.Time {
	now := time.Now().UTC()
	if now.Before(previous) {
		return previous
	}
	return now
}
