// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
)

// Read-only within BusinessDeliveryInput's snapshot. Do not discover, poll or
// repair anything in response to an analytics read.
func (r *DeliveryRepo) verifiedAttribution(ctx context.Context, filter domain.AnalyticsFilter, issues []domain.Issue, runs []domain.Run) (*analyticsreport.VerifiedDeliveryAttribution, error) {
	if filter.ProjectIDs == nil || filter.Scope == "overview" || filter.Scope == "dashboard" || filter.UserID != "" || filter.WorkflowID != "" || filter.IssueSource != "" || filter.RequirementsOnly || filter.Origin != "" || filter.IncludeEvolutionReplays {
		return nil, nil
	}
	possible := map[string]bool{}
	for _, run := range runs {
		if (run.IsWorkspace() || run.Status == "succeeded") && run.ExecutionContext.ParentRunID == "" && analyticsreport.RunInWindow(run, filter) {
			possible[run.ExecutionContext.IssueID] = true
		}
	}
	confirmed := map[string]analyticsreport.DeliveryConfirmation{}
	for _, issue := range issues {
		if !possible[issue.ID] || !issue.DeliveryLocked() || issue.ManuallyClosed() || domain.IsBaselinePromoteIssueID(issue.ID) {
			continue
		}
		proof, err := r.confirmedDelivery(ctx, issue)
		if err != nil {
			return nil, err
		}
		if proof.Direct || proof.RunID != "" {
			confirmed[issue.ID] = proof
		}
	}
	out := analyticsreport.VerifiedDeliveries(filter, issues, runs, confirmed)
	return &out, nil
}

// The Issue lock or displayed label alone cannot prove mainline landing.
// In particular an integrated MR can have a promoted label with no stored
// commit reachability proof. Conversation links lack a native Run receipt.
func (r *DeliveryRepo) confirmedDelivery(ctx context.Context, issue domain.Issue) (analyticsreport.DeliveryConfirmation, error) {
	var zero analyticsreport.DeliveryConfirmation
	var runID string
	list := issue.DeliveryMRList()
	covered := map[string]bool{}
	for i, m := range list {
		claim, state, valid, err := r.issueMRClassification(ctx, issue, m, false)
		if err != nil {
			return zero, err
		}
		if !valid || state != "merged" && state != "closed" {
			return zero, nil
		}
		// Do not combine unrelated dispatches or substitute a conversation
		// registration for a missing repository in a frozen dispatch.
		if i > 0 && claim.RunID != runID {
			return zero, nil
		}
		runID = claim.RunID
		covered[m.RepositoryID] = true
		list[i].State = state
	}
	for _, id := range issue.EffectiveRepositoryIDs() {
		if !covered[id] {
			return zero, nil
		}
	}
	if domain.AggregateDeliveryMRState(list) != "merged" {
		return zero, nil
	}
	if runID == "" {
		return analyticsreport.DeliveryConfirmation{Direct: true}, nil
	}
	if issue.LatestTaskID == "" {
		return zero, nil
	}
	if ok, err := r.coversDispatchedRepositories(ctx, runID, covered); err != nil || !ok {
		return zero, err
	}
	return analyticsreport.DeliveryConfirmation{RunID: runID}, nil
}
