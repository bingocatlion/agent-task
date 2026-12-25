// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync/atomic"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"
)

const (
	businessNativeProjectMaxCandidates = 512
	businessNativeProjectMaxAttempts   = 256
)

var (
	errBusinessNativeProjectUnavailable = apperr.New(apperr.Unavailable, "项目原生执行证据不完整").
						With("code", "business_report_native_project_evidence_unavailable")
	errBusinessNativeProjectLimit = apperr.New(apperr.Unavailable, "项目超出单次原生执行证据核验容量").
					With("code", "business_report_native_project_evidence_limit")
)

// BusinessNativeProjectEvidence is the verified native Issue-linked history
// for one project. Full delivery reports also require tracker MR and external
// Insight evidence. This type grants no report admission.
type BusinessNativeProjectEvidence struct {
	ProjectID string
	Issues    []BusinessNativeIssueEvidence
}

type BusinessNativeProjectEvidenceRepo struct {
	catalog *BusinessReportIssueCatalogRepo
	native  *BusinessNativeIssueEvidenceRepo
}

func NewBusinessNativeProjectEvidenceRepo(native *BusinessNativeIssueEvidenceRepo) (*BusinessNativeProjectEvidenceRepo, error) {
	if native == nil {
		return nil, errBusinessNativeProjectUnavailable
	}
	catalog, err := NewBusinessReportIssueCatalogRepo(native.scopes, native.issues)
	if err != nil {
		return nil, errors.Join(errBusinessNativeProjectUnavailable, err)
	}
	return &BusinessNativeProjectEvidenceRepo{catalog: catalog, native: native}, nil
}

type businessNativeProjectRead struct {
	heads map[string]businessReportIssueHead
	reads []businessNativeIssueRead
}

type businessNativeProjectBudget struct {
	candidates atomic.Int64
	attempts   int
}

// ReadBusinessNativeProjectEvidence brackets all Issue, Run and Runner evidence
// with one project membership witness and the same authorization scope. A
// changed source, an unproved entry or a resource limit rejects the whole read.
func (r *BusinessNativeProjectEvidenceRepo) ReadBusinessNativeProjectEvidence(ctx context.Context, selection string,
	actor projectstore.BusinessReportActor, projectID string,
) (BusinessNativeProjectEvidence, error) {
	var zero BusinessNativeProjectEvidence
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return zero, err
	}
	if !validProjectID(projectID) {
		return zero, apperr.New(apperr.Invalid, "项目标识无效")
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	scopes := r.catalog.scopes
	scope, err := scopes.readScope(ctx, selection, actor)
	if err != nil {
		return zero, err
	}
	if !slices.ContainsFunc(scope.scope.Projects, func(project domain.Project) bool { return project.ID == projectID }) {
		return zero, errBusinessReportDenied
	}
	read, err := r.readScopedProject(ctx, projectID)
	if err != nil {
		return zero, err
	}
	if err := r.revalidateScopedProject(ctx, projectID, read); err != nil {
		return zero, err
	}
	if err := scopes.revalidateBusinessReportScope(ctx, selection, actor, scope); err != nil {
		return zero, err
	}
	result := BusinessNativeProjectEvidence{ProjectID: projectID, Issues: make([]BusinessNativeIssueEvidence, 0, len(read.reads))}
	for _, issue := range read.reads {
		result.Issues = append(result.Issues, issue.result)
	}
	return result, nil
}

func (r *BusinessNativeProjectEvidenceRepo) readScopedProject(ctx context.Context, projectID string) (businessNativeProjectRead, error) {
	budget := businessNativeProjectBudget{attempts: businessNativeProjectMaxAttempts}
	return r.readScopedProjectWithBudget(ctx, projectID, &budget, nil)
}

func (r *BusinessNativeProjectEvidenceRepo) readScopedProjectWithBudget(ctx context.Context, projectID string,
	budget *businessNativeProjectBudget, archived map[string]*executionstorage.MySQLMongoHistoricalIssueReport,
) (businessNativeProjectRead, error) {
	heads, err := r.readProjectHeadsWithBudget(ctx, projectID, &budget.candidates)
	if err != nil {
		return businessNativeProjectRead{}, errors.Join(errBusinessNativeProjectUnavailable, err)
	}
	result := businessNativeProjectRead{heads: heads, reads: make([]businessNativeIssueRead, 0, len(heads))}
	for _, id := range slices.Sorted(maps.Keys(heads)) {
		head := heads[id]
		if head.project != projectID || head.deletion != "" {
			continue
		}
		issue, err := r.native.readScopedIssue(ctx, projectID, id, &head, budget.attempts, archived[id])
		if err != nil {
			return businessNativeProjectRead{}, errors.Join(errBusinessNativeProjectUnavailable, err)
		}
		budget.attempts -= len(issue.attempts)
		result.reads = append(result.reads, issue)
	}
	return result, nil
}

func (r *BusinessNativeProjectEvidenceRepo) revalidateScopedProject(ctx context.Context, projectID string, before businessNativeProjectRead) error {
	for _, issue := range before.reads {
		if err := r.native.revalidateScopedIssue(ctx, issue); err != nil {
			return errors.Join(errBusinessNativeProjectUnavailable, err)
		}
	}
	after, err := r.readProjectHeads(ctx, projectID)
	if err != nil || !maps.Equal(before.heads, after) {
		return errors.Join(errBusinessNativeProjectUnavailable, err)
	}
	return nil
}

func (r *BusinessNativeProjectEvidenceRepo) readProjectHeads(ctx context.Context, projectID string) (map[string]businessReportIssueHead, error) {
	var total atomic.Int64
	return r.readProjectHeadsWithBudget(ctx, projectID, &total)
}

func (r *BusinessNativeProjectEvidenceRepo) readProjectHeadsWithBudget(ctx context.Context, projectID string,
	total *atomic.Int64,
) (map[string]businessReportIssueHead, error) {
	return r.catalog.readIssueHeads(ctx, projectID, func(count int64) error {
		if count > businessNativeProjectMaxCandidates || total.Add(count) > businessNativeProjectMaxCandidates {
			return errBusinessNativeProjectLimit
		}
		return nil
	})
}
