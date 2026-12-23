// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"

	"agentflow/internal/accountstore"
	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

var (
	errBusinessReportDenied           = apperr.New(apperr.Forbidden, "未授权查看该业务域汇总")
	errBusinessReportScopeUnavailable = apperr.New(apperr.Unavailable, "业务域报表授权范围数据不可用").With("code", "business_report_scope_unavailable")
	errBusinessReportScopeChanged     = apperr.New(apperr.Unavailable, "业务域报表授权范围已变化，请重试").With("code", "business_report_scope_changed")
	errBusinessReportProjectCatalog   = apperr.New(apperr.Unavailable, "平台业务域报表缺少完整项目目录").With("code", "business_report_project_catalog_unavailable")
)

// BusinessReportScope is an authorized set of current project and domain
// display attributes. A project's presence does not authorize detail reads.
type BusinessReportScope struct {
	Projects []domain.Project
	Domains  []domain.BusinessDomain
}

type BusinessReportScopesRepo struct {
	assignments *BusinessDomainAssignmentsRepo
	accounts    *AccountsRepo
	owners      string
	catalog     *businessReportProjectIndex
}

func OpenBusinessReportScopesRepo(ctx context.Context, session *gocql.Session, keyspace string) (*BusinessReportScopesRepo, error) {
	assignments, err := OpenBusinessDomainAssignmentsRepo(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	accounts, err := OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	repo := &BusinessReportScopesRepo{assignments: assignments, accounts: accounts, owners: qualifiedTable(keyspace, projectCandidateTable)}
	if assignments.domains.reportCatalog {
		repo.catalog = newBusinessReportProjectIndex(session, keyspace)
	}
	return repo, nil
}

type businessReportRevision struct {
	version   int64
	operation gocql.UUID
	nonce     gocql.UUID
}

type businessReportScopeRead struct {
	scope      BusinessReportScope
	account    businessReportRevision
	domains    map[string]businessReportRevision
	candidates map[string][]string
	projects   map[string]businessReportRevision
}

func (first businessReportScopeRead) matches(current businessReportScopeRead) bool {
	return first.account == current.account && maps.Equal(first.domains, current.domains) &&
		maps.EqualFunc(first.candidates, current.candidates, func(a, b []string) bool { return slices.Equal(a, b) }) &&
		maps.Equal(first.projects, current.projects)
}

// WithBusinessReportScope reads the authorization witness before and after
// loading report evidence. Re-reading complete, append-only candidate sets
// detects entrants that a recheck limited to the original project IDs misses.
// The evidence callback must honor the given scope and seal its own material
// data sources. Its result is released only after authorization revalidation.
func (r *BusinessReportScopesRepo) WithBusinessReportScope(ctx context.Context, selection string, actor projectstore.BusinessReportActor,
	read func(context.Context, BusinessReportScope) (domain.BusinessDomainReport, error)) (domain.BusinessDomainReport, error) {
	var zero domain.BusinessDomainReport
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return zero, err
	}
	before, err := r.readScope(ctx, selection, actor)
	if err != nil {
		return zero, err
	}
	var report domain.BusinessDomainReport
	if len(before.scope.Projects) != 0 {
		if read == nil {
			return zero, errBusinessReportScopeUnavailable
		}
		report, err = read(ctx, before.scope)
		if err != nil {
			return zero, err
		}
	}
	if err := r.revalidateBusinessReportScope(ctx, selection, actor, before); err != nil {
		return zero, err
	}
	return report, nil
}

func normalizeBusinessReportSelection(selection string) (string, error) {
	selection = strings.TrimSpace(selection)
	if selection == "" {
		return "all", nil
	}
	if selection != "all" && selection != "unclassified" && !validOptionalBusinessDomainID(selection) {
		return "", apperr.New(apperr.Invalid, "业务域标识无效")
	}
	return selection, nil
}

func (r *BusinessReportScopesRepo) revalidateBusinessReportScope(ctx context.Context, selection string, actor projectstore.BusinessReportActor, before businessReportScopeRead) error {
	after, err := r.readScope(ctx, selection, actor)
	if err != nil || !before.matches(after) {
		return errors.Join(errBusinessReportScopeChanged, err)
	}
	return nil
}

func (r *BusinessReportScopesRepo) readScope(ctx context.Context, selection string, actor projectstore.BusinessReportActor) (businessReportScopeRead, error) {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	result := businessReportScopeRead{
		domains: make(map[string]businessReportRevision), candidates: make(map[string][]string), projects: make(map[string]businessReportRevision),
	}
	login := accountstore.CanonicalLogin(actor.LoginName)
	if actor.UserID <= 0 || actor.UserID > maxAccountID || login == "" {
		return result, errBusinessReportDenied
	}
	account, err := r.accounts.readAccount(ctx, actor.UserID, false)
	if err != nil {
		return result, errors.Join(errBusinessReportScopeUnavailable, err)
	}
	if account.state != accountActive || account.canonical != login {
		return result, errBusinessReportDenied
	}
	result.account = businessReportRevision{version: account.version, operation: account.operation, nonce: account.nonce}
	admin := actor.AllowlistedAdmin || domain.IsPlatformAdmin(account.identity())
	global := admin && (selection == "all" || selection == "unclassified")
	if global && r.catalog == nil {
		return result, errBusinessReportProjectCatalog
	}
	if err := r.readReportDomains(ctx, selection, actor.UserID, admin, &result); err != nil {
		return result, err
	}
	if err := r.readReportProjects(ctx, selection, actor.UserID, global, &result); err != nil {
		return result, errors.Join(errBusinessReportScopeUnavailable, err)
	}
	return result, nil
}

func (r *BusinessReportScopesRepo) readReportDomains(ctx context.Context, selection string, user int64, admin bool, result *businessReportScopeRead) error {
	if selection == "unclassified" {
		return nil
	}
	collect := func(row businessDomainRecord) error {
		value, err := row.value()
		if err != nil {
			return err
		}
		result.domains[row.id] = businessReportRevision{version: row.updated, operation: row.operation}
		if admin || slices.Contains(value.ManagerIDs, user) || slices.Contains(value.ViewerIDs, user) {
			result.scope.Domains = append(result.scope.Domains, domain.BusinessDomain{ID: value.ID, Name: value.Name, Active: value.Active})
		}
		return nil
	}
	directory := r.assignments.domains
	if selection != "all" {
		row, err := directory.read(ctx, selection)
		if errors.Is(err, gocql.ErrNotFound) {
			return apperr.New(apperr.NotFound, "业务域不存在")
		}
		if err != nil {
			return errors.Join(errBusinessReportScopeUnavailable, err)
		}
		if err := collect(row); err != nil {
			return errors.Join(errBusinessReportScopeUnavailable, err)
		}
		if len(result.scope.Domains) == 0 {
			return errBusinessReportDenied
		}
		return nil
	}
	// Include every domain revision, including currently invisible domains. A
	// newly granted role must invalidate the scope even if the project list
	// for every previously visible domain stayed identical.
	query := "SELECT entry_key,name,payload,active,updated_ns,operation_id FROM " + directory.table + " WHERE catalog=? AND entry_kind=?"
	rows := assignmentRead(directory.session, ctx, query, businessDomainPartition, businessDomainEntry).PageSize(projectPageSize).Iter()
	var row businessDomainRecord
	for rows.Scan(&row.id, &row.name, &row.payload, &row.active, &row.updated, &row.operation) {
		if err := collect(row); err != nil {
			return errors.Join(errBusinessReportScopeUnavailable, err, rows.Close())
		}
	}
	if err := rows.Close(); err != nil {
		return errors.Join(errBusinessReportScopeUnavailable, err)
	}
	slices.SortFunc(result.scope.Domains, func(a, b domain.BusinessDomain) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return nil
}

func (r *BusinessReportScopesRepo) readReportProjects(ctx context.Context, selection string, user int64, global bool, result *businessReportScopeRead) error {
	if global {
		if err := r.readProjectCatalog(ctx, result); err != nil {
			return err
		}
	} else if err := r.readScopedProjectCandidates(ctx, selection, user, result); err != nil {
		return err
	}
	all := make(map[string]struct{})
	for _, ids := range result.candidates {
		for _, id := range ids {
			all[id] = struct{}{}
		}
	}
	ids := slices.Collect(maps.Keys(all))
	projects := make([]businessDomainProject, len(ids))
	group, readCtx := errgroup.WithContext(ctx)
	group.SetLimit(projectReadParallelism)
	for i, id := range ids {
		group.Go(func() error {
			row, err := r.assignments.readProject(readCtx, id)
			if failure, ok := apperr.As(err); ok && failure.Kind == apperr.NotFound {
				return nil // a candidate can precede its project publication
			}
			projects[i] = row
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	for i, project := range projects {
		id := ids[i]
		result.projects[id] = businessReportRevision{version: project.version, operation: project.operation}
		if project.version == 0 || !project.archived.IsZero() {
			continue
		}
		if global {
			if selection == "unclassified" && project.currentDomain != "" {
				continue
			}
			if _, known := result.domains[project.currentDomain]; project.currentDomain != "" && !known {
				return errBusinessDomainState
			}
		} else {
			listed, err := reportProjectVisibleInScopedCandidates(result.candidates, selection, user, id, project)
			if err != nil {
				return err
			}
			if !listed {
				continue
			}
		}
		result.scope.Projects = append(result.scope.Projects, domain.Project{ID: id, Name: project.name, BusinessDomainID: project.currentDomain})
	}
	slices.SortFunc(result.scope.Projects, func(a, b domain.Project) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return nil
}

func (r *BusinessReportScopesRepo) readProjectCatalog(ctx context.Context, result *businessReportScopeRead) error {
	var buckets [businessReportProjectBuckets][]string
	group, readCtx := errgroup.WithContext(ctx)
	group.SetLimit(projectReadParallelism)
	for bucket := range buckets {
		group.Go(func() error {
			return r.catalog.walkBucket(readCtx, bucket, func(id string) { buckets[bucket] = append(buckets[bucket], id) })
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	for bucket, ids := range buckets {
		result.candidates[strconv.Itoa(bucket)] = ids
	}
	return nil
}

func (r *BusinessReportScopesRepo) readScopedProjectCandidates(ctx context.Context, selection string, user int64, result *businessReportScopeRead) error {
	collect := func(scope, query string, key any) error {
		rows := r.assignments.session.QueryWithContext(ctx, query, key).Consistency(gocql.LocalQuorum).
			RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(projectPageSize).Iter()
		var id string
		ids := make([]string, 0)
		for rows.Scan(&id) {
			if !validProjectID(id) {
				return errors.Join(errBusinessDomainState, rows.Close())
			}
			ids = append(ids, id)
		}
		slices.Sort(ids)
		result.candidates[scope] = ids
		return rows.Close()
	}
	if selection == "all" || selection == "unclassified" {
		if err := collect("unclassified", "SELECT project_id FROM "+r.owners+" WHERE user_id=?", user); err != nil {
			return err
		}
	}
	for _, value := range result.scope.Domains {
		if err := collect(value.ID, "SELECT project_id FROM "+r.assignments.candidates+" WHERE domain_id=?", value.ID); err != nil {
			return err
		}
	}
	return nil
}

func reportProjectVisibleInScopedCandidates(candidates map[string][]string, selection string, user int64, id string, project businessDomainProject) (bool, error) {
	key := project.currentDomain
	if key == "" {
		if (selection != "all" && selection != "unclassified") || project.owner != user {
			return false, nil
		}
		key = "unclassified"
	}
	list, authorized := candidates[key]
	if !authorized {
		return false, nil
	}
	if _, listed := slices.BinarySearch(list, id); !listed {
		return false, errBusinessDomainState
	}
	return true, nil
}
