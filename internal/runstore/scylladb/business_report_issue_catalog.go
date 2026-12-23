// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

// BusinessReportIssueCatalogSnapshot covers current, non-deleted native Issues
// in one authorized project. It supplies membership, not execution evidence.
type BusinessReportIssueCatalogSnapshot struct {
	ProjectID string
	Issues    []BusinessReportIssueRevision
}

type BusinessReportIssueRevision struct {
	IssueID  string
	Revision int64
}

type BusinessReportIssueCatalogRepo struct {
	scopes *BusinessReportScopesRepo
	issues *IssuesRepo
}

func NewBusinessReportIssueCatalogRepo(scopes *BusinessReportScopesRepo, issues *IssuesRepo) (*BusinessReportIssueCatalogRepo, error) {
	if scopes == nil || scopes.assignments == nil || issues == nil || issues.reportCatalog == nil {
		return nil, errBusinessReportIssueCatalog
	}
	session := scopes.assignments.session
	prefix := strings.TrimSuffix(scopes.assignments.projects, projectTable)
	if session == nil || issues.session != session || issues.authority != prefix+issueContentTable ||
		issues.reportCatalog.session != session || issues.reportCatalog.table != prefix+businessReportIssueTable {
		return nil, errBusinessReportIssueCatalog
	}
	return &BusinessReportIssueCatalogRepo{scopes: scopes, issues: issues}, nil
}

type businessReportIssueHead struct {
	project, deletion string
	revision          int64
	operation         gocql.UUID
}

// ReadBusinessReportIssueCatalog checks every candidate against its native head
// and repeats the whole read, including candidates that moved away. An unseen
// candidate or changed Issue can invalidate the whole collection. Issue
// evidence composed with this catalog must be bracketed by these same witnesses.
func (r *BusinessReportIssueCatalogRepo) ReadBusinessReportIssueCatalog(ctx context.Context, selection string, actor projectstore.BusinessReportActor,
	projectID string,
) (BusinessReportIssueCatalogSnapshot, error) {
	var zero BusinessReportIssueCatalogSnapshot
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return zero, err
	}
	if !validProjectID(projectID) {
		return zero, apperr.New(apperr.Invalid, "项目标识无效")
	}
	scope, err := r.scopes.readScope(ctx, selection, actor)
	if err != nil {
		return zero, err
	}
	if !slices.ContainsFunc(scope.scope.Projects, func(project domain.Project) bool { return project.ID == projectID }) {
		return zero, errBusinessReportDenied
	}
	before, err := r.readIssueHeads(ctx, projectID, nil)
	if err != nil {
		return zero, err
	}
	after, err := r.readIssueHeads(ctx, projectID, nil)
	if err != nil || !maps.Equal(before, after) {
		return zero, errors.Join(errBusinessReportIssueCatalog, err)
	}
	if err := r.scopes.revalidateBusinessReportScope(ctx, selection, actor, scope); err != nil {
		return zero, err
	}
	result := BusinessReportIssueCatalogSnapshot{ProjectID: projectID, Issues: make([]BusinessReportIssueRevision, 0)}
	for id, head := range before {
		if head.project == projectID && head.deletion == "" {
			result.Issues = append(result.Issues, BusinessReportIssueRevision{IssueID: id, Revision: head.revision})
		}
	}
	slices.SortFunc(result.Issues, func(a, b BusinessReportIssueRevision) int { return strings.Compare(a.IssueID, b.IssueID) })
	return result, nil
}

// reserve, when provided, must accept each bucket's proven count before its
// candidates are read. The callback can be called concurrently.
func (r *BusinessReportIssueCatalogRepo) readIssueHeads(ctx context.Context, projectID string, reserve func(int64) error) (map[string]businessReportIssueHead, error) {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	heads := make(map[string]businessReportIssueHead)
	var mu sync.Mutex
	group, groupCtx := errgroup.WithContext(ctx)
	for bucket := range businessReportIssueBuckets {
		group.Go(func() error {
			var ids []string
			if err := r.issues.reportCatalog.bucket(projectID, bucket).walkWithBudget(groupCtx, reserve, func(id string) { ids = append(ids, id) }); err != nil {
				return err
			}
			for _, id := range ids {
				row, found, err := r.issues.issueRecord(groupCtx, id, 0)
				if err != nil || !found || row.project == projectID && row.deletionState != "" && row.deletionState != issueDeletionComplete {
					return errors.Join(errBusinessReportIssueCatalog, err)
				}
				mu.Lock()
				heads[id] = businessReportHeadForIssue(row)
				mu.Unlock()
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return heads, nil
}

func businessReportHeadForIssue(row scyllaIssueRecord) businessReportIssueHead {
	return businessReportIssueHead{project: row.project, deletion: row.deletionState, revision: row.revision, operation: row.operation}
}
