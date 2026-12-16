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
		if _, ok := issues[mr.IssueID]; !ok || !mergedState(mr) {
			continue
		}
		if mr.MergedAt.IsZero() {
			snap.Summary.MergedMRsMissingTime++
			continue
		}
		if businessTimeInWindow(mr.MergedAt, in.Filter) {
			snap.Summary.MergedMRs++
			stats.AddMerge(mr.MergedAt)
		}
	}
	snap.Trend = stats.Trend()
	ApplyCNY(&snap)
	out.GeneratedAt, out.Summary, out.Trend = snap.Summary.GeneratedAt, snap.Summary, snap.Trend
	PopulateProjectUsage(out, snap.ProjectUsage)
}
