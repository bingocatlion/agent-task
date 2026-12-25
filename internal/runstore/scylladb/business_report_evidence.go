// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync/atomic"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
	"agentflow/internal/projectstore"
)

var (
	errBusinessReportEvidenceUnavailable = apperr.New(apperr.Unavailable, "业务域报表的项目执行证据不完整").
						With("code", "business_report_project_execution_unavailable")
	errBusinessReportRunCoverage = errors.New("project Run catalog and Issue authority do not cover the same Run version")
	errBusinessReportRunUnproved = errors.New("project has a Run without supported terminal or delivery evidence")
)

// BusinessReportExecutionEvidence joins complete supported native Run and
// Issue delivery evidence with external execution history in one scope. The
// public report also requires independent tracker attribution and provenance.
type BusinessReportExecutionEvidence struct {
	Scope    BusinessReportScope
	Filter   domain.AnalyticsFilter
	Delivery analyticsreport.DeliveryEvidence
	External []insightstore.Execution
	// TrackerEvidence is populated for the direct native MR cohort on the
	// audited Tracker release. It does not cover independent trackers.
	TrackerEvidence []NativeMRTrackerEvidence
	archivedMRs     map[domain.MRDeliveryKey]cutoverBusinessMR
}

type BusinessReportExecutionEvidenceRepo struct {
	catalog *BusinessReportRunCatalogRepo
	mrs     *BusinessNativeMREvidenceRepo
	insight *BusinessInsightEvidenceRepo
	tracker *NativeMRTrackerRepo
}

func NewBusinessReportExecutionEvidenceRepo(catalog *BusinessReportRunCatalogRepo, mrs *BusinessNativeMREvidenceRepo,
	insight *BusinessInsightEvidenceRepo,
) (*BusinessReportExecutionEvidenceRepo, error) {
	if catalog == nil || catalog.runs == nil || catalog.runs.reportRuns == nil || catalog.scopes == nil ||
		mrs == nil || mrs.projects == nil || insight == nil || insight.projects == nil {
		return nil, errBusinessReportEvidenceUnavailable
	}
	native := mrs.projects.native
	insightScope := insight.projects.history.scopes.assignments
	if catalog.runs.session != native.runs.session || catalog.runs.table != native.runs.table ||
		catalog.runs.session != insightScope.session || catalog.scopes.assignments.projects != insightScope.projects {
		return nil, errBusinessReportEvidenceUnavailable
	}
	if catalog.runs.nativeMRTracker != mrs.observations.TrackerWitnessAvailable() || catalog.cutover != insight.cutover {
		return nil, errBusinessReportEvidenceUnavailable
	}
	repo := &BusinessReportExecutionEvidenceRepo{catalog: catalog, mrs: mrs, insight: insight}
	if catalog.runs.nativeMRTracker {
		// Tracker reads use revision authority only. No provider token is opened.
		hosts := newGitHTTPSRepo(catalog.runs.session, catalog.keyspace, native.issues.accounts, nil)
		tracker, err := NewNativeMRTrackerRepo(catalog.keyspace, mrs.observations, hosts)
		if err != nil {
			return nil, errors.Join(errBusinessReportEvidenceUnavailable, err)
		}
		repo.tracker = tracker
	}
	return repo, nil
}

type businessReportProjectExecutionRead struct {
	issues     businessNativeMRProjectRead
	commands   map[string]businessReportRunHead
	standalone []businessReportStandaloneRunRead
	tracker    []nativeMRTrackerReceipt
}

type businessReportExecutionRead struct {
	result   BusinessReportExecutionEvidence
	projects []businessReportProjectExecutionRead
	sources  []businessInsightProjectRead
}

// ReadBusinessReportExecutionEvidence accepts the same selection and time
// filter as the fixed report. The authorization and each durable source are
// captured before material is released, then checked again as one read.
func (r *BusinessReportExecutionEvidenceRepo) ReadBusinessReportExecutionEvidence(ctx context.Context, selection string,
	filter domain.AnalyticsFilter, actor projectstore.BusinessReportActor,
) (BusinessReportExecutionEvidence, error) {
	var zero BusinessReportExecutionEvidence
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return zero, err
	}
	if err := validateScyllaBusinessReportFilter(filter); err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	scope, err := r.catalog.scopes.readScope(ctx, selection, actor)
	if err != nil {
		return zero, err
	}
	read, err := r.readScope(ctx, scope.scope, filter)
	if err != nil {
		return zero, errors.Join(errBusinessReportEvidenceUnavailable, err)
	}
	if err := r.revalidate(ctx, read); err != nil {
		return zero, errors.Join(errBusinessReportEvidenceUnavailable, err)
	}
	if err := r.catalog.scopes.revalidateBusinessReportScope(ctx, selection, actor, scope); err != nil {
		return zero, err
	}
	return read.result, nil
}

func (r *BusinessReportExecutionEvidenceRepo) readScope(ctx context.Context, scope BusinessReportScope,
	filter domain.AnalyticsFilter,
) (businessReportExecutionRead, error) {
	var zero businessReportExecutionRead
	if err := r.requireReportRuntime(ctx); err != nil {
		return zero, err
	}
	sourceBudget := insightHistoryBudget{remainingRows: insightSourceHistoryMaxRows, remainingBytes: insightSourceHistoryMaxBytes}
	sources, err := r.insight.captureProjectSources(ctx, scope, &sourceBudget)
	if err != nil {
		return zero, err
	}
	filter.ProjectIDs = make([]string, 0, len(scope.Projects))
	for _, project := range scope.Projects {
		filter.ProjectIDs = append(filter.ProjectIDs, project.ID)
	}
	result := BusinessReportExecutionEvidence{Scope: scope, Filter: filter, Delivery: analyticsreport.DeliveryEvidence{
		Issues: []domain.Issue{}, Runs: []domain.Run{}, States: []domain.MRDeliveryState{},
		Events: make(map[string][]domain.RunEvent), Refs: make(map[string][]domain.DeliveryMR),
	}}
	if r.tracker != nil {
		result.TrackerEvidence = []NativeMRTrackerEvidence{}
	}
	issueBudget := businessNativeProjectBudget{attempts: businessNativeProjectMaxAttempts}
	var commandBudget atomic.Int64
	seen := make(map[domain.MRDeliveryKey]struct{})
	reads := make([]businessReportProjectExecutionRead, 0, len(scope.Projects))
	for _, project := range scope.Projects {
		commands, err := r.catalog.readProjectWithBudget(ctx, project.ID, &commandBudget)
		if err != nil {
			return zero, err
		}
		var archive *cutoverBusinessReportArchive
		if r.catalog.cutover != nil {
			archive, err = r.catalog.cutover.readBusinessArchive(ctx, project.ID)
			if err != nil {
				return zero, err
			}
		}
		issues, err := r.mrs.readProjectWithArchive(ctx, project.ID, &issueBudget, &result.Delivery, seen, archive)
		if err != nil {
			return zero, err
		}
		if archive != nil {
			if result.archivedMRs != nil {
				return zero, errBusinessReportEvidenceUnavailable
			}
			result.archivedMRs = archive.mrs
			for _, original := range archive.runs {
				run := original.run
				if _, exists := result.Delivery.Events[run.ID]; exists || run.ExecutionContext.IssueID != "" && archive.issues[run.ExecutionContext.IssueID] == nil {
					return zero, errBusinessReportRunCoverage
				}
				result.Delivery.Runs = append(result.Delivery.Runs, run)
				result.Delivery.Events[run.ID] = run.Events
			}
		}
		standalone, err := r.composeProject(ctx, project.ID, commands, issues, &result.Delivery)
		if err != nil {
			return zero, err
		}
		read := businessReportProjectExecutionRead{issues: issues, commands: commands, standalone: standalone}
		if r.tracker != nil {
			for _, native := range issues.receipts {
				witness, err := r.tracker.captureWitness(ctx, native)
				if err != nil {
					return zero, err
				}
				read.tracker = append(read.tracker, witness)
				result.TrackerEvidence = append(result.TrackerEvidence, witness.evidence(native))
			}
		}
		reads = append(reads, read)
	}
	result.External, err = r.insight.readWindow(ctx, sources, filter, &sourceBudget)
	if err != nil {
		return zero, err
	}
	return businessReportExecutionRead{result: result, projects: reads, sources: sources}, nil
}

func (r *BusinessReportExecutionEvidenceRepo) composeProject(ctx context.Context, projectID string, commands map[string]businessReportRunHead,
	issues businessNativeMRProjectRead, delivery *analyticsreport.DeliveryEvidence,
) ([]businessReportStandaloneRunRead, error) {
	linked := make(map[string]struct{})
	for _, issue := range issues.project.reads {
		for _, attempt := range issue.attempts {
			head, found := commands[attempt.address]
			_, duplicate := linked[attempt.address]
			if !found || duplicate || head.result.State != commandActive || head.result.IssueID != issue.head.id ||
				head.result.RunID != attempt.attempt.Run.ID || head.result.Status != attempt.attempt.Run.Status ||
				head.result.Version != attempt.attempt.RunVersion || head.operation != attempt.operation {
				return nil, errBusinessReportRunCoverage
			}
			linked[attempt.address] = struct{}{}
		}
	}
	var standalone []businessReportStandaloneRunRead
	for _, address := range slices.Sorted(maps.Keys(commands)) {
		head := commands[address]
		if _, found := linked[address]; found {
			continue
		}
		switch head.result.State {
		case commandSealed, commandAbandoned:
			continue // durable pre-publication markers, with no observed Run
		case commandActive:
			if head.result.IssueID != "" {
				return nil, errBusinessReportRunCoverage
			}
		default:
			return nil, errBusinessReportRunUnproved
		}
		read, err := r.readStandalone(ctx, projectID, address, head)
		if err != nil {
			return nil, err
		}
		delivery.Runs = append(delivery.Runs, read.run)
		delivery.Events[read.run.ID] = read.run.Events
		standalone = append(standalone, read)
	}
	return standalone, nil
}

func (r *BusinessReportExecutionEvidenceRepo) revalidate(ctx context.Context, before businessReportExecutionRead) error {
	issues := make([]businessNativeMRProjectRead, 0, len(before.projects))
	for _, project := range before.projects {
		issues = append(issues, project.issues)
	}
	if err := r.mrs.revalidateProjects(ctx, issues); err != nil {
		return err
	}
	for _, project := range before.projects {
		for _, standalone := range project.standalone {
			if err := r.revalidateStandalone(ctx, standalone); err != nil {
				return err
			}
		}
		if err := r.catalog.revalidateProject(ctx, project.issues.id, project.commands); err != nil {
			return err
		}
	}
	if err := r.insight.revalidateProjectSources(ctx, before.sources); err != nil {
		return err
	}
	if r.tracker != nil {
		for _, project := range before.projects {
			if len(project.tracker) != len(project.issues.receipts) {
				return errNativeMRTrackerUnavailable
			}
			for i, witness := range project.tracker {
				if err := r.tracker.revalidateWitness(ctx, project.issues.receipts[i], witness); err != nil {
					return err
				}
			}
		}
	}
	return r.requireReportRuntime(ctx)
}

func (r *BusinessReportExecutionEvidenceRepo) requireReportRuntime(ctx context.Context) error {
	if cutover := r.catalog.cutover; cutover != nil {
		return cutover.target.checkCutoverDecisionJournal(ctx, cutover.decision)
	}
	return RequireMySQLScyllaRuntimeAllowed(ctx, r.catalog.runs.session, r.catalog.keyspace)
}
