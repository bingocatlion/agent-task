// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const (
	maxProjectJoinID        = (1 << 53) - 1
	maxProjectJoinPayload   = 4 << 20
	maxProjectJoinIDRetries = 8
	// A pending request may gain a reviewer ID/time and a longer role or
	// status. Hold space so a full journal can always settle pending decisions.
	projectJoinDecisionReserve = 128
)

var errProjectJoinRace = errors.New("ScyllaDB execution project changed during join request")

func (r *ProjectsRepo) CreateProjectJoinRequest(projectID string, userID int64, role, reason string) (domain.ProjectJoinRequest, error) {
	if userID <= 0 {
		return domain.ProjectJoinRequest{}, apperr.New(apperr.Invalid, "申请用户无效")
	}
	role, valid := domain.NormalizeProjectMemberRole(role)
	if !valid {
		return domain.ProjectJoinRequest{}, apperr.New(apperr.Invalid, "角色只能是 maintainer、member 或 viewer")
	}
	if !utf8.ValidString(reason) || utf8.RuneCountInString(reason) > domain.ProjectJoinReasonMaxRunes {
		return domain.ProjectJoinRequest{}, apperr.New(apperr.Invalid, "申请理由不能超过 500 字")
	}
	var id int64
	return retryProjectJoin(func(ctx context.Context) (domain.ProjectJoinRequest, error) {
		current, requests, err := r.projectJoinState(ctx, projectID)
		if err != nil {
			return domain.ProjectJoinRequest{}, err
		}
		if !current.archived.IsZero() {
			return domain.ProjectJoinRequest{}, joinProjectUnavailable()
		}
		if current.ownerID == userID {
			return domain.ProjectJoinRequest{}, apperr.New(apperr.Conflict, "你已经是该项目的 Owner")
		}
		if current.membership().HasMember(userID) {
			return domain.ProjectJoinRequest{}, apperr.New(apperr.Conflict, "你已经是该项目的成员")
		}
		for _, request := range requests {
			if request.UserID == userID && request.Status == domain.JoinRequestPending {
				return domain.ProjectJoinRequest{}, apperr.New(apperr.Conflict, "已有待审批的申请，请等待处理").With("requestId", request.ID)
			}
		}
		if id == 0 {
			id, err = r.reserveProjectJoinID(ctx, projectID)
			if err != nil {
				return domain.ProjectJoinRequest{}, err
			}
		}
		now := time.Now().UTC()
		request := domain.ProjectJoinRequest{ID: id, ProjectID: projectID, UserID: userID, Role: role,
			Reason: reason, Status: domain.JoinRequestPending, CreatedAt: now, UpdatedAt: now}
		err = r.writeProjectJoinState(ctx, current, current, append(requests, request))
		return request, err
	})
}

// ProjectJoinRequest resolves the immutable locator and verifies the actual
// request in the referenced project. A staged locator never grants visibility.
func (r *ProjectsRepo) ProjectJoinRequest(id int64) (domain.ProjectJoinRequest, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	projectID, found, err := r.projectForJoinID(ctx, id)
	if err != nil || !found {
		return domain.ProjectJoinRequest{}, false
	}
	_, requests, err := r.projectJoinState(ctx, projectID)
	if err != nil {
		return domain.ProjectJoinRequest{}, false
	}
	index := projectJoinIndex(requests, id)
	if index < 0 {
		return domain.ProjectJoinRequest{}, false
	}
	return requests[index], true
}

// ProjectJoinRequests filters from canonical rows. A caller-supplied scope
// performs exact point reads only; platform discovery pages project IDs.
func (r *ProjectsRepo) ProjectJoinRequests(projectIDs []string, userID int64, status string) ([]domain.ProjectJoinRequest, error) {
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	out := []domain.ProjectJoinRequest{}
	collect := func(ids []string) error {
		byProject := make([][]domain.ProjectJoinRequest, len(ids))
		group, reads := errgroup.WithContext(ctx)
		group.SetLimit(projectReadParallelism)
		for i, id := range ids {
			group.Go(func() error {
				row, found, err := r.readRecordWith(reads, id, projectJoinRequestsColumn)
				if err != nil || !found {
					return err
				}
				requests, err := decodeProjectJoinState(row)
				if err != nil {
					return err
				}
				for _, request := range requests {
					if (userID <= 0 || userID == request.UserID) && (status == "" || status == request.Status) {
						byProject[i] = append(byProject[i], request)
					}
				}
				return nil
			})
		}
		if err := group.Wait(); err != nil {
			return err
		}
		for _, project := range byProject {
			out = append(out, project...)
		}
		return nil
	}
	var err error
	if len(projectIDs) == 0 {
		err = r.walkProjectIDs(ctx, collect)
	} else {
		ids := slices.Clone(projectIDs)
		slices.Sort(ids)
		ids = slices.Compact(ids)
		for page := range slices.Chunk(ids, projectPageSize) {
			if err = collect(page); err != nil {
				break
			}
		}
	}
	if err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b domain.ProjectJoinRequest) int {
		return cmp.Or(b.CreatedAt.Compare(a.CreatedAt), cmp.Compare(b.ID, a.ID))
	})
	return out, nil
}

func projectJoinIndex(requests []domain.ProjectJoinRequest, id int64) int {
	return slices.IndexFunc(requests, func(request domain.ProjectJoinRequest) bool { return request.ID == id })
}

func joinProjectUnavailable() error {
	return apperr.New(apperr.NotFound, "项目不存在或已删除")
}

func joinRequestUnavailable() error { return apperr.New(apperr.NotFound, "申请不存在") }

func (r *ProjectsRepo) projectJoinState(ctx context.Context, id string) (projectRecord, []domain.ProjectJoinRequest, error) {
	row, found, err := r.readRecordWith(ctx, id, projectJoinRequestsColumn)
	if err != nil {
		return projectRecord{}, nil, err
	}
	if !found {
		return projectRecord{}, nil, joinProjectUnavailable()
	}
	state, err := decodeProjectJoinState(row)
	return row, state, err
}

func decodeProjectJoinState(row projectRecord) ([]domain.ProjectJoinRequest, error) {
	if len(row.joinRequests) == 0 {
		return nil, nil
	}
	var requests []domain.ProjectJoinRequest
	if len(row.joinRequests) > maxProjectJoinPayload || json.Unmarshal(row.joinRequests, &requests) != nil || requests == nil {
		return nil, errors.New("invalid ScyllaDB execution project join request state")
	}
	ids, pending := make(map[int64]bool, len(requests)), make(map[int64]bool)
	for _, request := range requests {
		if !validProjectJoinRequest(row.id, request) || ids[request.ID] {
			return nil, errors.New("invalid ScyllaDB execution project join request record")
		}
		ids[request.ID] = true
		if request.Status == domain.JoinRequestPending {
			if pending[request.UserID] {
				return nil, errors.New("invalid ScyllaDB execution project join request state")
			}
			pending[request.UserID] = true
		}
	}
	return requests, nil
}

func validProjectJoinRequest(projectID string, request domain.ProjectJoinRequest) bool {
	role, valid := domain.NormalizeProjectMemberRole(request.Role)
	if request.ID <= 0 || request.ID > maxProjectJoinID || request.ProjectID != projectID || request.UserID <= 0 ||
		!valid || request.Role != role || request.CreatedAt.IsZero() || request.UpdatedAt.Before(request.CreatedAt) ||
		utf8.RuneCountInString(request.Reason) > domain.ProjectJoinReasonMaxRunes {
		return false
	}
	switch request.Status {
	case domain.JoinRequestPending, domain.JoinRequestWithdrawn:
		return request.ReviewerID == 0 && request.ReviewedAt == nil
	case domain.JoinRequestApproved, domain.JoinRequestRejected:
		return request.ReviewerID > 0 && request.ReviewedAt != nil &&
			!request.ReviewedAt.Before(request.CreatedAt) && request.ReviewedAt.Equal(request.UpdatedAt)
	default:
		return false
	}
}

func projectJoinResourceID(id int64) string { return "join:" + strconv.FormatInt(id, 10) }

// Reserve a permanently unique numeric identity without a cluster-wide counter.
// No normal path deletes these small locators because an interrupted publish
// may still have committed. The project row alone makes the ID usable.
func (r *ProjectsRepo) reserveProjectJoinID(ctx context.Context, projectID string) (int64, error) {
	for range maxProjectJoinIDRetries {
		var entropy [8]byte
		if _, err := rand.Read(entropy[:]); err != nil {
			return 0, err
		}
		id := int64(binary.BigEndian.Uint64(entropy[:]) & maxProjectJoinID)
		if id == 0 {
			continue
		}
		applied, err := r.reserveProjectResource(ctx, projectJoinResourceID(id), projectID)
		if err != nil {
			// The locator has no authority until its project mutation. Never
			// assume a timed-out reservation belongs to this requester.
			return 0, err
		}
		if applied {
			return id, nil
		}
	}
	return 0, errors.New("could not allocate a unique ScyllaDB execution project join id")
}

func (r *ProjectsRepo) projectForJoinID(ctx context.Context, id int64) (string, bool, error) {
	if id <= 0 || id > maxProjectJoinID {
		return "", false, nil
	}
	return r.projectResourceProject(ctx, projectJoinResourceID(id))
}

func retryProjectJoin(change func(context.Context) (domain.ProjectJoinRequest, error)) (domain.ProjectJoinRequest, error) {
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	for range maxProjectCASAttempts {
		request, err := change(ctx)
		if errors.Is(err, errProjectJoinRace) {
			continue
		}
		if err != nil {
			return domain.ProjectJoinRequest{}, err
		}
		return request, nil
	}
	return domain.ProjectJoinRequest{}, apperr.New(apperr.Conflict, "项目或申请已变化，请刷新后重试")
}

func (r *ProjectsRepo) writeProjectJoinState(ctx context.Context, current, next projectRecord, requests []domain.ProjectJoinRequest) error {
	if current.version == math.MaxInt64 {
		return errors.New("ScyllaDB execution project version is exhausted")
	}
	payload, err := json.Marshal(requests)
	if err != nil {
		return err
	}
	reservedBytes := 0
	for _, request := range requests {
		if request.Status == domain.JoinRequestPending {
			reservedBytes += projectJoinDecisionReserve
		}
	}
	if len(payload)+reservedBytes > maxProjectJoinPayload {
		return apperr.New(apperr.Conflict, "项目加入申请记录达到存储上限")
	}
	next.version++
	next.operation, err = gocql.RandomUUID()
	if err != nil {
		return err
	}
	fields := "join_requests = ?, project_version = ?, operation_id = ?"
	args := []any{payload, next.version, next.operation}
	var guardCondition string
	var guardArgs []any
	if next.rosterVersion != current.rosterVersion {
		members, err := json.Marshal(next.members)
		if err != nil {
			return err
		}
		if err := r.prepareProjectCandidates(ctx, current, next); err != nil {
			return err
		}
		fields += ", members = ?, roster_version = ?, updated_at = ?"
		args = append(args, members, next.rosterVersion, next.updated)
		clearGuard, condition, compare, err := r.workerClaims.authorityWriteCondition(ctx, current.workerClaim)
		if err != nil {
			return err
		}
		insightCondition, err := r.insightProjectAuthMutation(ctx, next.id)
		if err != nil {
			return err
		}
		fields += clearGuard
		guardCondition, guardArgs = condition+insightCondition, compare
	}
	query := "UPDATE " + r.projects + " SET " + fields + " WHERE project_id = ? IF project_version = ? AND operation_id = ?" + guardCondition
	args = append(args, next.id, current.version, current.operation)
	applied, err := r.commitProject(ctx, next, query, append(args, guardArgs...)...)
	if err == nil && !applied {
		return errProjectJoinRace
	}
	return err
}
