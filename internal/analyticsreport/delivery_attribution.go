// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import (
	"sort"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
)

// ApplyWeeklyThroughput 计算近 7 天的人均吞吐：唯一交付需求数 ÷ 有交付的成员数。
func ApplyWeeklyThroughput(summary *domain.AnalyticsSummary, deliveries []domain.AnalyticsDelivery, now time.Time) {
	since := now.AddDate(0, 0, -7)
	issues := map[string]struct{}{}
	contributors := map[string]struct{}{}
	for _, item := range deliveries {
		if !item.Delivered || item.LastRunAt.IsZero() {
			continue
		}
		if item.LastRunAt.Before(since) || item.LastRunAt.After(now.Add(time.Minute)) {
			continue
		}
		issues[item.IssueID] = struct{}{}
		if item.UserID != "" {
			contributors[item.UserID] = struct{}{}
		}
	}
	summary.WeeklyDeliveredIssues = len(issues)
	summary.WeeklyActiveContributors = len(contributors)
	summary.WeeklyThroughputPerUser = 0
	if len(contributors) > 0 {
		summary.WeeklyThroughputPerUser = float64(len(issues)) / float64(len(contributors))
	}
}

// RunUserID 返回执行责任人；未写入时回退到需求责任人。
func RunUserID(run domain.Run, issue domain.Issue) string {
	if run.ExecutionContext.ResponsibleUserID != 0 {
		return strconv.FormatInt(run.ExecutionContext.ResponsibleUserID, 10)
	}
	if issue.AssigneeUserID != 0 {
		return strconv.FormatInt(issue.AssigneeUserID, 10)
	}
	return ""
}

// DeliveryGroupKey keeps TAPD throughput at one row per external requirement,
// even when an import created multiple local Issue records for the same story.
func DeliveryGroupKey(issueID string, issue domain.Issue, run domain.Run) string {
	if externalID := issue.RequirementTAPDID(); externalID != "" {
		projectID := strings.TrimSpace(issue.ProjectID)
		if projectID == "" {
			projectID = strings.TrimSpace(run.ExecutionContext.ProjectID)
		}
		return "tapd\x00" + projectID + "\x00" + externalID
	}
	return "issue\x00" + issueID
}

// AddBusinessDeliveryCounts attributes each grouped delivery to its Issue's
// current authorized domain. The producer, not the projection lookup, groups
// rows. Repeated delivered rows in the SQL input each contribute once.
func AddBusinessDeliveryCounts(deliveries []domain.AnalyticsDelivery, byIssue, projectDomains map[string]string, groups map[string]*domain.BusinessDomainUsage) {
	for _, d := range deliveries {
		if !d.Delivered {
			continue
		}
		projectID, found := byIssue[d.IssueID]
		if !found {
			continue
		}
		id, allowed := projectDomains[projectID]
		if allowed && groups[id] != nil {
			groups[id].Delivered++
		}
	}
}

// PreferDeliveryRun selects the primary LOOP. Child attempts affect the end
// of the group's activity but never replace a top-level Run.
func PreferDeliveryRun(current, next domain.Run) bool {
	if next.IsWorkspace() {
		return current.ID == "" || current.IsWorkspace() && next.CreatedAt.After(current.CreatedAt)
	}
	if current.ID == "" || current.IsWorkspace() {
		return true
	}
	nested := strings.TrimSpace(next.ExecutionContext.ParentRunID) != ""
	previousNested := strings.TrimSpace(current.ExecutionContext.ParentRunID) != ""
	if nested != previousNested {
		return !nested
	}
	return current.CreatedAt.IsZero() || next.CreatedAt.After(current.CreatedAt)
}

// VerifiedDeliveryAttribution is a subset for internal reporting. It does not
// establish full tracker coverage. Rows carry only fields needed by the two
// aggregates, never the phase or cost fields of a complete delivery report.
type VerifiedDeliveryAttribution struct {
	Rows                []domain.AnalyticsDelivery
	UnresolvedGroups    int
	MissingEndTimes     int
	MissingContributors int
}

// DeliveryConfirmation identifies either a verified dispatch receipt or an
// Issue-level conversation MR. A conversation registration cannot establish
// that a specific workspace produced the MR.
type DeliveryConfirmation struct {
	RunID  string
	Direct bool
}

// VerifiedDeliveries selects attempts by creation, not by Issue completion,
// poll time or provider merge time. confirmed maps an Issue to its verified
// mainline evidence in the same authorized snapshot.
func VerifiedDeliveries(filter domain.AnalyticsFilter, issues []domain.Issue, runs []domain.Run, confirmed map[string]DeliveryConfirmation) VerifiedDeliveryAttribution {
	var out VerifiedDeliveryAttribution
	if filter.ProjectIDs == nil {
		return out
	}
	scoped := map[string]domain.Issue{}
	for _, issue := range issues {
		if issue.ID != "" && issue.ProjectID != "" && filter.MatchesProject(issue.ProjectID) {
			scoped[issue.ID] = issue
		}
	}
	type attemptGroup struct {
		latest                  domain.Run
		last                    time.Time
		unsupported, unknownEnd bool
	}
	groups := map[string]*attemptGroup{}
	for _, run := range runs {
		ec := run.ExecutionContext
		issue, ok := scoped[strings.TrimSpace(ec.IssueID)]
		if !ok || run.IsPersonalWorkspace() || ec.IsEvolutionReplay() || domain.RunProjectID(run, issue.ProjectID) != issue.ProjectID {
			continue
		}
		if !run.CreatedAt.IsZero() && !RunInWindow(run, filter) {
			continue
		}
		key := DeliveryGroupKey(issue.ID, issue, run)
		g := groups[key]
		if g == nil {
			g = &attemptGroup{}
			groups[key] = g
		}
		if run.ID == "" || run.CreatedAt.IsZero() {
			g.unsupported = true
			continue
		}
		if PreferDeliveryRun(g.latest, run) {
			g.latest = run
		}
		// Passing zero prevents the generic live-duration fallback from manufacturing
		// a weekly completion date when no terminal observation exists.
		end := run.UpdatedAt
		if !run.IsWorkspace() {
			end = RunEndedAt(run, time.Time{})
		}
		if end.IsZero() || end.Before(run.CreatedAt) {
			g.unknownEnd = true
		}
		if end.After(g.last) {
			g.last = end
		}
	}
	for _, g := range groups {
		run := g.latest
		issue := scoped[strings.TrimSpace(run.ExecutionContext.IssueID)]
		if g.unsupported || run.ID == "" || run.ExecutionContext.ParentRunID != "" || run.ExecutionContext.ProjectID != issue.ProjectID {
			out.UnresolvedGroups++
			continue
		}
		if !run.IsWorkspace() && run.Status != "succeeded" {
			continue
		}
		proof := confirmed[issue.ID]
		if proof.Direct != run.IsWorkspace() || (proof.Direct && proof.RunID != "") || (!proof.Direct && proof.RunID != run.ID) {
			out.UnresolvedGroups++
			continue
		}
		item := domain.AnalyticsDelivery{IssueID: issue.ID, ProjectID: issue.ProjectID, RunID: run.ID, RunStatus: run.Status, SOPSucceeded: !run.IsWorkspace(), DirectDelivery: run.IsWorkspace(), MRState: "merged", UserID: RunUserID(run, issue)}
		if g.unknownEnd {
			out.MissingEndTimes++
		} else {
			item.LastRunAt = g.last
		}
		if item.UserID == "" {
			out.MissingContributors++
		}
		domain.FinalizeAnalyticsDelivery(&item)
		out.Rows = append(out.Rows, item)
	}
	sort.Slice(out.Rows, func(i, j int) bool { return out.Rows[i].RunID > out.Rows[j].RunID })
	return out
}

func (in BusinessDeliveryInput) populateVerifiedAttribution(out *domain.BusinessDomainReport) {
	projects := map[string]string{}
	for _, p := range out.Projects {
		projects[p.ProjectID] = p.BusinessDomainID
	}
	groups := map[string]*domain.BusinessDomainUsage{}
	for i := range out.BusinessDomains {
		g := &out.BusinessDomains[i]
		groups[g.ID] = g
	}
	byIssue := map[string]string{}
	for _, issue := range in.Evidence.Issues {
		if _, ok := projects[issue.ProjectID]; ok {
			byIssue[issue.ID] = issue.ProjectID
		}
	}
	var visible []domain.AnalyticsDelivery
	for _, d := range in.Verified.Rows {
		if d.ProjectID != "" && byIssue[d.IssueID] == d.ProjectID {
			visible = append(visible, d)
		}
	}
	AddBusinessDeliveryCounts(visible, byIssue, projects, groups)
	ApplyWeeklyThroughput(&out.Summary, visible, out.GeneratedAt)
}
