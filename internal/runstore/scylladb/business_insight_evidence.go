// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

const businessInsightMaxProjects = 64

var errBusinessInsightUnavailable = apperr.New(apperr.Unavailable, "业务域报表的 Insight 证据无法完整核验").
	With("code", "business_report_insight_evidence_unavailable")

// BusinessInsightEvidence is the verified external execution input for the
// exact authorized scope and report window. An empty External slice proves
// that scope has no observations in the window. A complete report must
// collect managed and MR evidence within the same scope and source witnesses.
type BusinessInsightEvidence struct {
	Scope    BusinessReportScope
	Filter   domain.AnalyticsFilter
	External []insightstore.Execution
}

type BusinessInsightEvidenceRepo struct {
	projects *InsightProjectHistoryRepo
	cutover  *cutoverReportRunAuthority
}

func OpenBusinessInsightEvidenceRepo(ctx context.Context, session *gocql.Session, keyspace string,
	scopes *BusinessReportScopesRepo,
) (*BusinessInsightEvidenceRepo, error) {
	if scopes == nil || scopes.assignments == nil || scopes.assignments.session != session {
		return nil, errBusinessInsightUnavailable
	}
	projects, err := OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	sources, err := OpenInsightSourcesRepo(ctx, session, keyspace, projects, scopes.accounts)
	if err != nil {
		return nil, err
	}
	writer, err := OpenInsightExecutionWriter(ctx, session, keyspace, sources)
	if err != nil {
		return nil, err
	}
	history, err := NewInsightProjectHistoryRepo(writer, scopes)
	if err != nil {
		return nil, err
	}
	repo, err := NewBusinessInsightEvidenceRepo(history)
	if err != nil {
		return nil, err
	}
	repo.cutover, err = cutoverReportAuthority(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	return repo, nil
}

func NewBusinessInsightEvidenceRepo(projects *InsightProjectHistoryRepo) (*BusinessInsightEvidenceRepo, error) {
	if projects == nil || projects.history == nil || projects.history.scopes == nil || projects.roster == nil {
		return nil, errBusinessInsightUnavailable
	}
	return &BusinessInsightEvidenceRepo{projects: projects}, nil
}

type businessInsightProjectRead struct {
	id    string
	heads []insightSourceRecord
}

// ReadBusinessInsightEvidence resolves the live business authorization before
// collecting source epochs. All scoped projects are bracketed together so
// rows from mutually inconsistent source histories cannot enter the input.
func (r *BusinessInsightEvidenceRepo) ReadBusinessInsightEvidence(ctx context.Context, selection string, filter domain.AnalyticsFilter,
	actor projectstore.BusinessReportActor,
) (BusinessInsightEvidence, error) {
	var zero BusinessInsightEvidence
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return zero, err
	}
	if err := validateScyllaBusinessReportFilter(filter); err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	scopes := r.projects.history.scopes
	scope, err := scopes.readScope(ctx, selection, actor)
	if err != nil {
		return zero, err
	}
	budget := insightHistoryBudget{remainingRows: insightSourceHistoryMaxRows, remainingBytes: insightSourceHistoryMaxBytes}
	projects, err := r.captureProjectSources(ctx, scope.scope, &budget)
	if err != nil {
		return zero, err
	}
	filter.ProjectIDs = make([]string, 0, len(projects))
	for _, project := range projects {
		filter.ProjectIDs = append(filter.ProjectIDs, project.id)
	}
	rows, err := r.readWindow(ctx, projects, filter, &budget)
	if err != nil {
		return zero, err
	}
	if err := r.revalidateProjectSources(ctx, projects); err != nil {
		return zero, err
	}
	if err := scopes.revalidateBusinessReportScope(ctx, selection, actor, scope); err != nil {
		return zero, err
	}
	return BusinessInsightEvidence{Scope: scope.scope, Filter: filter, External: rows}, nil
}

func validateScyllaBusinessReportFilter(filter domain.AnalyticsFilter) error {
	if len(filter.ProjectIDs) != 0 || filter.ProjectID != "" || filter.WorkflowID != "" || filter.UserID != "" ||
		filter.Scope != "" || filter.IssueSource != "" || filter.Origin != "" || filter.RequirementsOnly ||
		filter.IncludeDashboard || filter.IncludeEvolutionReplays {
		return apperr.New(apperr.Invalid, "业务域报表只能按业务域和时间范围查询")
	}
	if !filter.From.IsZero() && !filter.To.IsZero() && filter.To.Before(filter.From) {
		return apperr.New(apperr.Invalid, "业务域报表时间范围无效")
	}
	return nil
}

func (r *BusinessInsightEvidenceRepo) captureProjectSources(ctx context.Context, scope BusinessReportScope,
	budget *insightHistoryBudget,
) ([]businessInsightProjectRead, error) {
	if len(scope.Projects) > businessInsightMaxProjects {
		return nil, errBusinessInsightUnavailable
	}
	projects := make([]businessInsightProjectRead, 0, len(scope.Projects))
	projectIDs := make(map[string]bool, len(scope.Projects))
	sources := int64(insightProjectHistoryMaxSources)
	for _, project := range scope.Projects {
		if !validProjectID(project.ID) || projectIDs[project.ID] {
			return nil, errBusinessInsightUnavailable
		}
		projectIDs[project.ID] = true
		heads, err := r.projects.collectSourceHeadsWithLimit(ctx, project.ID, sources, budget)
		if err != nil {
			return nil, errors.Join(errBusinessInsightUnavailable, err)
		}
		sources -= int64(len(heads))
		projects = append(projects, businessInsightProjectRead{id: project.ID, heads: heads})
	}
	return projects, nil
}

// Read complete histories before applying the same inclusive completion
// window used by the SQL and MongoDB business report inputs.
func (r *BusinessInsightEvidenceRepo) readWindow(ctx context.Context, projects []businessInsightProjectRead,
	filter domain.AnalyticsFilter, budget *insightHistoryBudget,
) ([]insightstore.Execution, error) {
	rows := make([]insightstore.Execution, 0)
	archive, err := r.readCutoverInsightArchive(ctx, projects)
	if err != nil {
		return nil, err
	}
	add := func(fact insightstore.Execution) {
		at := fact.Value.FinishedAt
		if (filter.From.IsZero() || !at.Before(filter.From)) && (filter.To.IsZero() || !at.After(filter.To)) {
			rows = append(rows, fact)
		}
	}
	for _, observed := range archive.records {
		add(observed)
	}
	seen := make(map[string]struct{})
	for _, project := range projects {
		for _, head := range project.heads {
			if !head.published {
				continue
			}
			facts, err := r.projects.history.readHistoryRows(ctx, head, budget)
			if err != nil {
				return nil, errors.Join(errBusinessInsightUnavailable, err)
			}
			for _, fact := range facts {
				at := fact.Value.FinishedAt
				if _, exists := seen[fact.ID]; exists || fact.ProjectID != project.id || !validInsightTime(at) {
					return nil, errBusinessInsightUnavailable
				}
				seen[fact.ID] = struct{}{}
				archived, err := archive.overlap(fact)
				if err != nil {
					return nil, err
				}
				if !archived {
					add(fact)
				}
			}
		}
	}
	slices.SortFunc(rows, func(a, b insightstore.Execution) int {
		return cmp.Or(a.Value.FinishedAt.Compare(b.Value.FinishedAt), cmp.Compare(a.ID, b.ID))
	})
	return rows, nil
}

func (r *BusinessInsightEvidenceRepo) revalidateProjectSources(ctx context.Context, projects []businessInsightProjectRead) error {
	for _, project := range projects {
		if err := r.projects.revalidateSources(ctx, project.id, project.heads); err != nil {
			return errors.Join(errBusinessInsightUnavailable, err)
		}
	}
	_, err := r.readCutoverInsightHistory(ctx, projects)
	return err
}
