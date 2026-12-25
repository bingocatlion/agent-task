// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

// OpenBusinessDomainHTTPStorage exposes business domain routes only after the
// catalog can prove both current assignment and native Tracker evidence.
func OpenBusinessDomainHTTPStorage(ctx context.Context, session *gocql.Session, keyspace string, projects *ProjectsRepo,
	dispatch *IssueDispatches, repositories *RepositoriesRepo, artifacts *ArtifactsRepo,
) (*BusinessDomainsRepo, *BusinessReportExecutionEvidenceRepo, error) {
	if projects == nil || dispatch == nil || dispatch.admission == nil || dispatch.admission.runs == nil {
		return nil, nil, errBusinessReportEvidenceUnavailable
	}
	if projects.businessAssignments == nil {
		return nil, nil, nil
	}
	domains := projects.businessAssignments.domains
	if audit, ok := cutoverRuntimeAudit(ctx, session, keyspace); ok &&
		audit.Version >= scyllaCutoverBusinessScopeVersion && audit.Version < scyllaCutoverNativeReportVersion {
		return domains, nil, nil
	}
	if !dispatch.admission.runs.nativeMRTracker {
		return nil, nil, nil
	}
	catalog, err := OpenBusinessReportRunCatalogRepo(ctx, session, keyspace)
	if err != nil {
		return nil, nil, err
	}
	native, err := NewBusinessNativeIssueEvidenceRepo(catalog.scopes, dispatch.issues, dispatch.admission.runs, dispatch.tasks, dispatch.admission.queue)
	if err != nil {
		return nil, nil, err
	}
	observations, err := OpenNativeMRObservationsRepo(ctx, session, keyspace, native, repositories, artifacts)
	if err != nil {
		return nil, nil, err
	}
	mergeRequests, err := NewBusinessNativeMREvidenceRepo(observations)
	if err != nil {
		return nil, nil, err
	}
	external, err := OpenBusinessInsightEvidenceRepo(ctx, session, keyspace, catalog.scopes)
	if err != nil {
		return nil, nil, err
	}
	report, err := NewBusinessReportExecutionEvidenceRepo(catalog, mergeRequests, external)
	return domains, report, err
}

// BusinessDomainReport returns aggregate metrics from the same scoped evidence
// used to verify native execution, MR observations, and external Insight rows.
func (r *BusinessReportExecutionEvidenceRepo) BusinessDomainReport(ctx context.Context, selection string,
	filter domain.AnalyticsFilter, actor projectstore.BusinessReportActor,
) (domain.BusinessDomainReport, error) {
	evidence, err := r.ReadBusinessReportExecutionEvidence(ctx, selection, filter, actor)
	if err != nil {
		return domain.BusinessDomainReport{}, err
	}
	return projectBusinessDomainReport(evidence, time.Now().UTC())
}

func projectBusinessDomainReport(evidence BusinessReportExecutionEvidence, now time.Time) (domain.BusinessDomainReport, error) {
	var out domain.BusinessDomainReport
	if evidence.External == nil || evidence.TrackerEvidence == nil || evidence.Filter.ProjectIDs == nil {
		return out, errBusinessReportEvidenceUnavailable
	}
	issues := make(map[string]domain.Issue, len(evidence.Delivery.Issues))
	for _, issue := range evidence.Delivery.Issues {
		if _, exists := issues[issue.ID]; exists {
			return out, errBusinessReportEvidenceUnavailable
		}
		issues[issue.ID] = issue
	}
	var attempts []domain.Run
	for _, run := range evidence.Delivery.Runs {
		if issue, ok := issues[run.ExecutionContext.IssueID]; ok && evidence.Filter.MatchesProject(issue.ProjectID) &&
			issue.ProjectID == run.ExecutionContext.ProjectID && analyticsreport.RunInWindow(run, evidence.Filter) {
			attempts = append(attempts, analyticsreport.PricedRun(run))
		}
	}
	observations, err := nativeReportObservationStates(evidence)
	if err != nil {
		return out, err
	}
	if len(evidence.archivedMRs) != 0 {
		if err := mergeCutoverBusinessMRs(observations, evidence); err != nil {
			return out, err
		}
		evidence.Delivery.States = make([]domain.MRDeliveryState, 0, len(observations))
		for _, key := range slices.SortedFunc(maps.Keys(observations), func(a, b domain.MRDeliveryKey) int {
			return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.IID, b.IID))
		}) {
			evidence.Delivery.States = append(evidence.Delivery.States, observations[key])
		}
	}
	items, refs := analyticsreport.BuildDeliveries(now, attempts, nil, issues, nil, nil)
	confirmed := make(map[string]analyticsreport.DeliveryConfirmation)
	for i := range items {
		item := &items[i]
		issue := issues[item.IssueID]
		observed := evidence.Delivery.Refs[item.RunID]
		if !coversNativeReportRepositories(issue.RepositoryIDs, observed) {
			return out, errBusinessReportEvidenceUnavailable
		}
		analyticsreport.ApplyNativeTrackerItem(item, issue, observed, false)
		// All candidates are verified at the Run boundary above. The aggregate
		// for the current attempt must not borrow a previous attempt's result.
		delete(refs, item.IssueID)
		if item.Delivered && !domain.IsBaselinePromoteIssueID(issue.ID) {
			confirmed[item.IssueID] = analyticsreport.DeliveryConfirmation{RunID: item.RunID}
		}
	}
	verified := analyticsreport.VerifiedDeliveries(evidence.Filter, evidence.Delivery.Issues, evidence.Delivery.Runs, confirmed)
	tracker := analyticsreport.SummarizeTracker(items, refs, observations, verified)
	if tracker.MissingMRObservations > 0 || tracker.AttributionDifferences > 0 {
		return out, errBusinessReportEvidenceUnavailable
	}
	input := analyticsreport.BusinessDeliveryInput{
		Filter: evidence.Filter, Projects: evidence.Scope.Projects, Domains: evidence.Scope.Domains,
		Evidence: evidence.Delivery, External: evidence.External, Verified: &verified, Tracker: tracker,
	}
	if err := input.PopulateDelivery(&out); err != nil {
		return domain.BusinessDomainReport{}, err
	}
	return out, nil
}

func nativeReportObservationStates(evidence BusinessReportExecutionEvidence) (map[domain.MRDeliveryKey]domain.MRDeliveryState, error) {
	if len(evidence.TrackerEvidence) != len(evidence.Delivery.States) || len(evidence.TrackerEvidence) != len(evidence.Delivery.Refs) {
		return nil, errBusinessReportEvidenceUnavailable
	}
	states := make(map[domain.MRDeliveryKey]domain.MRDeliveryState, len(evidence.Delivery.States))
	for _, state := range evidence.Delivery.States {
		key := domain.MRDeliveryKey{Project: state.MRProject, IID: state.MRIID}
		if _, exists := states[key]; exists {
			return nil, errBusinessReportEvidenceUnavailable
		}
		states[key] = state
	}
	runs := make(map[string]domain.Run, len(evidence.Delivery.Runs))
	for _, run := range evidence.Delivery.Runs {
		runs[run.ID] = run
	}
	provedRuns := make(map[string]bool, len(evidence.TrackerEvidence))
	for _, proof := range evidence.TrackerEvidence {
		refs, state := evidence.Delivery.Refs[proof.RunID], proof.State
		key := domain.MRDeliveryKey{Project: state.MRProject, IID: state.MRIID}
		run, found := runs[proof.RunID]
		observed, observedOK := states[key]
		if !found || provedRuns[proof.RunID] || !observedOK || observed != state ||
			run.ExecutionContext.ProjectID != proof.ProjectID || run.ExecutionContext.IssueID != state.IssueID ||
			len(refs) != 1 || refs[0].RepositoryID != proof.RepositoryID || refs[0].Project != key.Project || refs[0].IID != key.IID ||
			refs[0].URL != state.MRURL || refs[0].State != state.State || refs[0].TargetBranch != state.TargetBranch {
			return nil, errBusinessReportEvidenceUnavailable
		}
		provedRuns[proof.RunID] = true
	}
	return states, nil
}

func coversNativeReportRepositories(ids []string, refs []domain.DeliveryMR) bool {
	if len(refs) == 0 {
		return true // The sealed Run has no review artifact to attribute.
	}
	for _, id := range ids {
		if id != refs[0].RepositoryID {
			return false
		}
	}
	return true
}
