package repo

import (
	"errors"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
)

// BusinessDomainReport reuses the underlying samples for rates and percentiles.
// It returns aggregates only; domain access does not grant run/log/user detail access.
func (r *AnalyticsRepo) BusinessDomainReport(filter domain.AnalyticsFilter, projects []domain.Project, domains []domain.BusinessDomain) (domain.BusinessDomainReport, error) {
	// 概览聚合与交付指标都基于同一批 run/issue。这里只取一次全量 run 摘要
	//（不按时间窗裁剪），交给下面两条路径共用，避免同一份数据被完整扫描两遍。
	// 时间窗仍由各路径在 Go 侧过滤，口径与各自取数时完全一致。
	var prefetchedRuns []domain.Run
	var prefetchedEvents map[string][]domain.RunEvent
	if len(filter.ProjectIDs) > 0 && filter.ProjectID == "" && filter.WorkflowID == "" {
		runs, events, err := r.runs.RunSummariesWithEventsFor(domain.AnalyticsFilter{ProjectIDs: filter.ProjectIDs}, "")
		if err != nil {
			return domain.BusinessDomainReport{}, err
		}
		prefetchedRuns, prefetchedEvents = runs, events
	}
	snap := r.analyticsWithRuns(filter, prefetchedRuns)
	if len(snap.DataErrors) > 0 {
		return domain.BusinessDomainReport{}, errors.New(snap.DataErrors[0])
	}
	projectIDs := make([]string, 0, len(projects))
	for _, project := range projects {
		if filter.MatchesProject(project.ID) {
			projectIDs = append(projectIDs, project.ID)
		}
	}
	data, err := r.businessDeliveryEvidence(filter, projectIDs, prefetchedRuns, prefetchedEvents)
	if err != nil {
		return domain.BusinessDomainReport{}, err
	}
	out := domain.BusinessDomainReport{GeneratedAt: snap.Summary.GeneratedAt, Summary: snap.Summary, Delivery: snap.Delivery, Trend: snap.Trend}
	input := analyticsreport.BusinessDeliveryInput{Filter: filter, Projects: projects, Domains: domains, Evidence: data}
	if err := input.PopulateDelivery(&out); err != nil {
		return domain.BusinessDomainReport{}, err
	}
	analyticsreport.PopulateProjectUsage(&out, snap.ProjectUsage)
	groups := map[string]*domain.BusinessDomainUsage{}
	for i := range out.BusinessDomains {
		group := &out.BusinessDomains[i]
		groups[group.ID] = group
	}
	projectDomains := map[string]string{}
	for _, p := range out.Projects {
		projectDomains[p.ProjectID] = p.BusinessDomainID
	}
	if err := r.addBusinessDeliveryCounts(snap.Deliveries, projectDomains, groups); err != nil {
		return domain.BusinessDomainReport{}, err
	}
	return out, nil
}

// Resolve only delivered issues, then attribute each delivery once across all query batches.
func (r *AnalyticsRepo) addBusinessDeliveryCounts(deliveries []domain.AnalyticsDelivery, projectDomains map[string]string, groups map[string]*domain.BusinessDomainUsage) error {
	ids := make([]string, 0, len(deliveries))
	seen := map[string]bool{}
	for _, d := range deliveries {
		if d.Delivered && d.IssueID != "" && !seen[d.IssueID] {
			seen[d.IssueID] = true
			ids = append(ids, d.IssueID)
		}
	}
	byIssue := make(map[string]string, len(ids))
	for start := 0; start < len(ids); start += 500 {
		var rows []issueRow
		if err := r.DB.Select([]string{"id", "project_id"}).Where("id IN ?", ids[start:min(start+500, len(ids))]).Find(&rows).Error; err != nil {
			return err
		}
		for _, row := range rows {
			byIssue[row.ID] = row.ProjectID
		}
	}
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
	return nil
}
