// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

var ErrProjectCommitUnknown = errors.New("ScyllaDB execution project commit could not be confirmed")

const maxProjectCASAttempts = 5

// PutProject preserves an omitted roster. Replacing a roster or transferring
// ownership requires the current token. The row version also fences archive
// and ordinary settings changes while candidates are acknowledged separately.
func (r *ProjectsRepo) PutProject(proposed domain.Project) error {
	return r.putProject(proposed, nil)
}

func (r *ProjectsRepo) PutProjectForRepositoryActor(proposed domain.Project, actor repositorystore.Actor) error {
	return r.putProject(proposed, &actor)
}

func (r *ProjectsRepo) putProject(proposed domain.Project, actor *repositorystore.Actor) error {
	if !validProjectID(proposed.ID) || proposed.OwnerID < 0 {
		return apperr.New(apperr.Invalid, "无效的项目标识或项目归属人")
	}
	members, err := normalizeProjectMembers(proposed.Members)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	proposed.DefaultRepositoryID = strings.TrimSpace(proposed.DefaultRepositoryID)
	columns := r.projectReadColumns() | r.workerClaims.projectColumns()
	if r.repositoryDirectory != "" && proposed.DefaultRepositoryID != "" {
		columns |= projectRepositoriesColumn
	}
	for range maxProjectCASAttempts {
		current, found, err := r.readRecordWith(ctx, proposed.ID, columns)
		if err != nil {
			return err
		}
		if err := authorizeProjectSettings(current, found, proposed, actor); err != nil {
			return err
		}
		if current.repositoryTransfer != "" {
			if err := r.RecoverProjectRepositoryTransfer(ctx, proposed.ID); err != nil {
				return err
			}
			continue
		}
		next, err := r.prepareProject(ctx, current, found, proposed, members)
		if err != nil {
			return err
		}
		// A later reader can observe extra candidate rows for failed or
		// revoked grants, but a published grant always had its lookup row
		// acknowledged before becoming authoritative.
		if next.rosterVersion != current.rosterVersion {
			if err := r.prepareProjectCandidates(ctx, current, next); err != nil {
				return err
			}
		}
		applied, err := r.replaceProject(ctx, current, next)
		if applied || err != nil {
			return err
		}
	}
	return apperr.New(apperr.Conflict, "项目已变化，请刷新后重试")
}

func authorizeProjectSettings(current projectRecord, found bool, proposed domain.Project, actor *repositorystore.Actor) error {
	if actor == nil {
		return nil
	}
	if found {
		return repositoryProjectActor(current, *actor)
	}
	if actor.AuthDisabled || actor.PlatformAdmin || actor.UserID > 0 && proposed.OwnerID == actor.UserID {
		return nil
	}
	return apperr.New(apperr.Forbidden, "新项目 Owner 必须为当前用户")
}

func (r *ProjectsRepo) prepareProject(ctx context.Context, current projectRecord, found bool, proposed domain.Project, members []domain.ProjectMember) (projectRecord, error) {
	var previous domain.Project
	if found {
		var err error
		previous, err = current.fullProject()
		if err != nil {
			return projectRecord{}, err
		}
		if proposed.OwnerID == 0 {
			proposed.OwnerID = current.ownerID
		}
		if (proposed.Members != nil || proposed.OwnerID != current.ownerID) && proposed.MembersVersion != previous.MembersVersion {
			return projectRecord{}, apperr.New(apperr.Conflict, "项目成员已变化，请刷新项目后重试")
		}
	}
	if proposed.OwnerID <= 0 {
		return projectRecord{}, apperr.New(apperr.Invalid, "项目必须有归属人")
	}
	if proposed.BusinessDomainID != previous.BusinessDomainID {
		return projectRecord{}, apperr.New(apperr.Invalid, "当前执行存储尚未提供项目业务域变更")
	}
	if proposed.DefaultRepositoryID != previous.DefaultRepositoryID {
		if err := r.validateProjectDefault(ctx, current, proposed.DefaultRepositoryID); err != nil {
			return projectRecord{}, err
		}
	}
	if members == nil {
		members = current.members
		if members == nil {
			members = []domain.ProjectMember{}
		}
	}
	next := current
	if current.version == math.MaxInt64 || current.rosterVersion == math.MaxInt64 {
		return projectRecord{}, errors.New("ScyllaDB execution project version is exhausted")
	}
	if !found || proposed.OwnerID != current.ownerID || !slices.Equal(members, current.members) {
		next.rosterVersion++
	}
	next.id, next.ownerID, next.members = proposed.ID, proposed.OwnerID, members
	next.version++
	next.updated = time.Now().UTC().Truncate(time.Millisecond)
	if !found {
		next.created = next.updated
	}
	operation, err := gocql.RandomUUID()
	if err != nil {
		return projectRecord{}, err
	}
	next.operation = operation
	proposed.OwnerID, proposed.Members, proposed.MembersVersion = 0, nil, ""
	proposed.ArchivedAt, proposed.ArchivedBy = nil, 0
	proposed.CreatedAt, proposed.UpdatedAt, proposed.Restricted = time.Time{}, time.Time{}, false
	proposed.SOPDetection, proposed.EvolutionBudget = previous.SOPDetection, previous.EvolutionBudget
	next.settings, err = json.Marshal(proposed)
	if err != nil {
		return projectRecord{}, apperr.New(apperr.Invalid, "项目设置无法保存")
	}
	return next, nil
}

func (r *ProjectsRepo) prepareProjectCandidates(ctx context.Context, current, next projectRecord) error {
	users := make(map[int64]bool, len(next.members)+1)
	prior := current.membership()
	if !prior.HasMember(next.ownerID) {
		users[next.ownerID] = true
	}
	for _, member := range next.members {
		if !prior.HasMember(member.UserID) {
			users[member.UserID] = true
		}
	}
	insert := "INSERT INTO " + r.candidates + " (user_id, project_id) VALUES (?, ?)"
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(projectReadParallelism)
	for user := range users {
		group.Go(func() error {
			if err := r.session.QueryWithContext(ctx, insert, user, next.id).Consistency(gocql.LocalQuorum).Idempotent(true).Exec(); err != nil {
				return catalogFailure(ctx, "could not prepare a ScyllaDB execution project membership candidate")
			}
			return nil
		})
	}
	return group.Wait()
}

func (r *ProjectsRepo) replaceProject(ctx context.Context, current, next projectRecord) (bool, error) {
	members, err := json.Marshal(next.members)
	if err != nil {
		return false, err
	}
	if current.version == 0 {
		if r.insightSources != nil {
			if err := r.insightSources.initializeProject(ctx, next.id); err != nil {
				return false, err
			}
		}
		if r.reportIssues != nil {
			if err := r.reportIssues.initializeProject(ctx, next.id); err != nil {
				return false, err
			}
		}
		if r.reportRuns != nil {
			if err := r.reportRuns.initializeProject(ctx, next.id); err != nil {
				return false, err
			}
		}
		if r.reportCatalog != nil {
			if err := r.reportCatalog.prepareCandidate(ctx, next.id); err != nil {
				return false, err
			}
		}
		query := `INSERT INTO ` + r.projects + ` (project_id, owner_user_id, members, roster_version, project_version,
			operation_id, archived_at, archived_by, created_at, updated_at, settings) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`
		return r.commitProject(ctx, next, query, next.id, next.ownerID, members, next.rosterVersion, next.version, next.operation,
			projectArchiveTimestamp(next.archived), next.archivedBy, next.created, next.updated, next.settings)
	}
	var clearGuard, guardCondition string
	var guardArgs []any
	if next.rosterVersion != current.rosterVersion {
		clearGuard, guardCondition, guardArgs, err = r.workerClaims.authorityWriteCondition(ctx, current.workerClaim)
		if err != nil {
			return false, err
		}
		insightCondition, err := r.insightProjectAuthMutation(ctx, next.id)
		if err != nil {
			return false, err
		}
		guardCondition += insightCondition
	}
	query := `UPDATE ` + r.projects + ` SET owner_user_id = ?, members = ?, roster_version = ?, project_version = ?, operation_id = ?,
		updated_at = ?, settings = ?` + clearGuard + " WHERE project_id = ? IF project_version = ? AND operation_id = ?" + guardCondition
	args := []any{next.ownerID, members, next.rosterVersion, next.version, next.operation, next.updated, next.settings, next.id, current.version, current.operation}
	return r.commitProject(ctx, next, query, append(args, guardArgs...)...)
}

func (r *ProjectsRepo) SetProjectArchived(id string, at *time.Time, by int64) error {
	if at != nil && (at.IsZero() || by <= 0) {
		return apperr.New(apperr.Invalid, "归档项目需要有效操作者和时间")
	}
	ctx, cancel := context.WithTimeout(context.Background(), projectTimeout)
	defer cancel()
	columns := r.workerClaims.projectColumns()
	if r.repositoryDirectory != "" {
		columns |= projectRepositoryTransferColumn
	}
	for range maxProjectCASAttempts {
		current, found, err := r.readRecordWith(ctx, id, columns)
		if err != nil {
			return err
		}
		if !found {
			return apperr.New(apperr.NotFound, "项目不存在")
		}
		if current.repositoryTransfer != "" {
			if err := r.RecoverProjectRepositoryTransfer(ctx, id); err != nil {
				return err
			}
			continue
		}
		if current.version == math.MaxInt64 {
			return errors.New("ScyllaDB execution project version is exhausted")
		}
		next := current
		next.archived, next.archivedBy = time.Time{}, 0
		if at != nil {
			next.archived, next.archivedBy = at.UTC().Truncate(time.Millisecond), by
		}
		next.version++
		next.updated = time.Now().UTC().Truncate(time.Millisecond)
		next.operation, err = gocql.RandomUUID()
		if err != nil {
			return err
		}
		var clearGuard, guardCondition string
		var guardArgs []any
		if current.archived.IsZero() != next.archived.IsZero() {
			clearGuard, guardCondition, guardArgs, err = r.workerClaims.authorityWriteCondition(ctx, current.workerClaim)
			if err != nil {
				return err
			}
			insightCondition, err := r.insightProjectAuthMutation(ctx, id)
			if err != nil {
				return err
			}
			guardCondition += insightCondition
		}
		query := `UPDATE ` + r.projects + ` SET archived_at = ?, archived_by = ?, updated_at = ?, project_version = ?, operation_id = ?` +
			clearGuard + " WHERE project_id = ? IF project_version = ? AND operation_id = ?" + guardCondition
		args := []any{projectArchiveTimestamp(next.archived), next.archivedBy, next.updated,
			next.version, next.operation, id, current.version, current.operation}
		applied, err := r.commitProject(ctx, next, query, append(args, guardArgs...)...)
		if applied || err != nil {
			return err
		}
	}
	return apperr.New(apperr.Conflict, "项目已变化，请刷新后重试")
}

func (r *ProjectsRepo) insightProjectAuthMutation(ctx context.Context, projectID string) (string, error) {
	if r.insightManagement == nil {
		return "", nil
	}
	if err := r.insightManagement.settle(ctx, r.insightManagement.projectSlot(projectID)); err != nil {
		return "", err
	}
	return " AND insight_management_guard=null", nil
}

func projectArchiveTimestamp(at time.Time) *time.Time {
	if at.IsZero() {
		return nil
	}
	return &at
}

func (r *ProjectsRepo) commitProject(ctx context.Context, next projectRecord, query string, args ...any) (bool, error) {
	applied, err := r.session.QueryWithContext(ctx, query, args...).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).MapScanCAS(make(map[string]any))
	if err == nil {
		return applied, nil
	}
	// Reconcile only this exact write. An ambiguous timeout never becomes a
	// new blind attempt that might revert another process's roster or archive.
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, found, readErr := r.readRecord(check, next.id, false)
	if readErr == nil && found && observed.version == next.version && observed.operation == next.operation {
		return true, nil
	}
	return false, ErrProjectCommitUnknown
}
