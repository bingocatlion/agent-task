// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import (
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
)

// BusinessDeliveryInput binds the selected catalog to a single evidence window.
// Reusing the evidence with a different window would omit candidate MR artifacts.
type BusinessDeliveryInput struct {
	Filter   domain.AnalyticsFilter
	Projects []domain.Project
	Domains  []domain.BusinessDomain
	Evidence DeliveryEvidence
	// External is nil when the adapter has no authoritative insight store.
	// An empty, non-nil selection means there are no matching executions.
	External []insightstore.Execution
	// Tracker is the SQL-compatible summary of all grouped attempts. It is
	// distinct from independently verified provider attribution.
	Tracker *DeliveryTracker `json:"-"`
	// Verified is absent when the adapter does not provide tracker evidence.
	// Even when present, this projection is limited to confirmed native deliveries.
	Verified *VerifiedDeliveryAttribution `json:"-"`
}

// PopulateDelivery combines delivery metrics with execution usage when the
// snapshot includes an authoritative external selection. SQL supplies its own
// overview. Native attribution is an internal subset until tracker parity.
func (in BusinessDeliveryInput) PopulateDelivery(out *domain.BusinessDomainReport) error {
	if in.External != nil {
		f := in.Filter
		if f.ProjectIDs == nil || f.UserID != "" || f.WorkflowID != "" || f.RequirementsOnly || f.IssueSource != "" || f.Origin != "" || f.IncludeEvolutionReplays {
			return errors.New("execution overview requires a business report project scope")
		}
	}
	out.Attribution, out.From, out.To = "current", in.Filter.From, in.Filter.To
	out.Projects = []domain.BusinessDomainProjectUsage{}
	out.BusinessDomains = []domain.BusinessDomainUsage{}
	counts := map[string]int{}
	for _, p := range in.Projects {
		if !in.Filter.MatchesProject(p.ID) {
			continue
		}
		out.Projects = append(out.Projects, domain.BusinessDomainProjectUsage{AnalyticsProjectUsage: domain.AnalyticsProjectUsage{ProjectID: p.ID}, Name: p.Name, BusinessDomainID: p.BusinessDomainID})
		counts[p.BusinessDomainID]++
	}
	for _, d := range in.Domains {
		if counts[d.ID] > 0 {
			out.BusinessDomains = append(out.BusinessDomains, domain.BusinessDomainUsage{ID: d.ID, Name: d.Name, Active: d.Active, ProjectCount: counts[d.ID]})
		}
	}
	if counts[""] > 0 {
		out.BusinessDomains = append(out.BusinessDomains, domain.BusinessDomainUsage{Name: "未分类", Active: true, ProjectCount: counts[""]})
	}
	if err := PopulateBusinessDeliveryMetrics(out, in.Filter, in.Evidence); err != nil {
		return err
	}
	if in.Tracker != nil {
		out.Delivery = in.Tracker.Summary
	}
	if in.External != nil {
		in.populateExecutionOverview(out)
		if in.Verified != nil {
			in.populateVerifiedAttribution(out)
		}
	}
	return nil
}

// PopulateProjectUsage joins usage to the current authorized catalog. Projects
// without executions remain visible and do not reduce cost coverage.
func PopulateProjectUsage(out *domain.BusinessDomainReport, rows []domain.AnalyticsProjectUsage) {
	groups := map[string]*domain.BusinessDomainUsage{}
	for i := range out.BusinessDomains {
		group := &out.BusinessDomains[i]
		group.CostKnown = true
		groups[group.ID] = group
	}
	usage := map[string]domain.AnalyticsProjectUsage{}
	for _, u := range rows {
		usage[u.ProjectID] = u
	}
	for i := range out.Projects {
		p := &out.Projects[i]
		u, ok := usage[p.ProjectID]
		if !ok {
			u = domain.AnalyticsProjectUsage{ProjectID: p.ProjectID, CostKnown: true}
		}
		p.AnalyticsProjectUsage = u
		if group := groups[p.BusinessDomainID]; group != nil {
			addBusinessDomainProjectUsage(group, u)
		}
	}
}

// addBusinessDomainProjectUsage adds one project's usage to its business domain group.
func addBusinessDomainProjectUsage(g *domain.BusinessDomainUsage, u domain.AnalyticsProjectUsage) {
	g.Runs += u.Runs
	g.Success += u.Success
	g.Failed += u.Failed
	g.Tokens += u.Tokens
	g.CostUSD += u.CostUSD
	g.CostCNY += u.CostCNY
	g.UniqueIssues += u.UniqueIssues
	g.CostKnown = g.CostKnown && u.CostKnown
}

// Keep the full attempt histories for delivery. Execution usage selects managed
// runs by creation time and external observations by completion time.
func (in BusinessDeliveryInput) populateExecutionOverview(out *domain.BusinessDomainReport) {
	allowed := make(map[string]bool, len(out.Projects))
	for _, p := range out.Projects {
		allowed[p.ProjectID] = true
	}
	issues := make(map[string]domain.Issue, len(in.Evidence.Issues))
	for _, issue := range in.Evidence.Issues {
		if allowed[issue.ProjectID] {
			issues[issue.ID] = issue
		}
	}
	stats := NewExecutionOverview(time.Now().UTC(), in.Filter.Grain)
	for _, run := range in.Evidence.Runs {
		if run.IsPersonalWorkspace() || run.ExecutionContext.IsEvolutionReplay() || !RunInWindow(run, in.Filter) {
			continue
		}
		issue := issues[strings.TrimSpace(run.ExecutionContext.IssueID)]
		if !allowed[domain.RunProjectID(run, issue.ProjectID)] {
			continue
		}
		if run.IsWorkspace() {
			stats.AddConversation(run, issue)
			continue
		}
		stats.Add(PricedRun(run), issue, nil)
	}
	external, metadata := ProjectInsights(in.External, in.Filter)
	for _, run := range external {
		row := metadata[run.ID]
		if allowed[row.ProjectID] && businessTimeInWindow(row.Value.FinishedAt, in.Filter) {
			stats.Add(run, domain.Issue{}, &row.Value)
		}
	}
	snap := domain.AnalyticsSnapshot{Summary: stats.Summary(issues), ProjectUsage: stats.Projects()}
	for _, issue := range issues {
		if IssueInProgress(issue) {
			snap.Summary.InProgressIssues++
		}
	}
	for _, mr := range in.Evidence.States {
		if _, ok := issues[mr.IssueID]; !ok {
			continue
		}
		switch ClassifyBusinessMergeClock(mr, in.Filter) {
		case BusinessMergeMissingTime:
			snap.Summary.MergedMRsMissingTime++
		case BusinessMergeInWindow:
			snap.Summary.MergedMRs++
			stats.AddMerge(mr.MergedAt)
		}
	}
	snap.Trend = stats.Trend()
	ApplyCNY(&snap)
	out.GeneratedAt, out.Summary, out.Trend = snap.Summary.GeneratedAt, snap.Summary, snap.Trend
	PopulateProjectUsage(out, snap.ProjectUsage)
}

// DeliveryTracker holds aggregates only. A missing observation can be a
// legacy, unlinked or out-of-scope MR. An Issue label can also disagree with
// current provider evidence. Never interpret these as verified deliveries.
type DeliveryTracker struct {
	Summary                   domain.AnalyticsDeliverySummary
	MissingMRObservations     int
	MissingNativeRepositories int
	AttributionDifferences    int
	UnverifiedMergeEvidence   bool
}

// ApplyNativeTrackerItem selects the native Run's observed review, preserving
// Issue closure rules for delivery attribution.
func ApplyNativeTrackerItem(item *domain.AnalyticsDelivery, issue domain.Issue, refs []domain.DeliveryMR, incomplete bool) {
	item.MRs = refs
	item.MRURL, item.MRProject, item.MRIID = "", "", 0
	item.MRState = "none"
	if len(refs) > 0 {
		primary := refs[0]
		item.MRURL, item.MRProject, item.MRIID = primary.URL, primary.Project, primary.IID
		item.MRState = domain.AggregateDeliveryMRState(refs)
	}
	if incomplete || (item.MRState == "merged" && (!issue.DeliveryLocked() || issue.ManuallyClosed())) {
		item.MRState = "unknown"
	}
	domain.FinalizeAnalyticsDelivery(item)
}

// SummarizeTracker compares the exact identities and contributor times used
// by domain and weekly attribution. Equal totals can still hide different rows.
func SummarizeTracker(items []domain.AnalyticsDelivery, refs map[string][]MRRef, observations map[domain.MRDeliveryKey]domain.MRDeliveryState, verified VerifiedDeliveryAttribution) *DeliveryTracker {
	snap := domain.AnalyticsSnapshot{Delivery: domain.SummarizeDeliveries(items)}
	ApplyCNY(&snap)
	out := &DeliveryTracker{Summary: snap.Delivery}
	proofs := make(map[string]domain.AnalyticsDelivery, len(verified.Rows))
	for _, d := range verified.Rows {
		proofs[d.IssueID] = d
	}
	for _, d := range items {
		for _, ref := range refs[d.IssueID] {
			if st, ok := observations[domain.MRDeliveryKey{Project: ref.Project, IID: ref.IID}]; !ok || st.IssueID != d.IssueID {
				out.MissingMRObservations++
			}
		}
		if !d.Delivered {
			continue
		}
		proof, ok := proofs[d.IssueID]
		if !ok || proof.RunID != d.RunID || proof.ProjectID != d.ProjectID || proof.UserID != d.UserID || !proof.LastRunAt.Equal(d.LastRunAt) || proof.DirectDelivery != d.DirectDelivery {
			out.AttributionDifferences++
		}
		delete(proofs, d.IssueID)
	}
	out.AttributionDifferences += len(proofs)
	return out
}
