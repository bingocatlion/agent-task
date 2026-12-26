package repo

import (
	"encoding/json"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
)

// businessDeliveryIssues projects only lifecycle evidence. The response remains
// aggregate-only, and SQL is restricted to the already authorized project IDs.
func (r *AnalyticsRepo) businessDeliveryIssues(projectIDs []string) ([]domain.Issue, error) {
	if len(projectIDs) == 0 {
		return nil, nil
	}
	type lifecycleRow struct {
		ID                     string
		ProjectID              string
		Status                 string
		Kind                   string
		Source                 string
		CompletedAt            string
		ClarificationStartedAt string
		Operations             string
	}
	var rows []lifecycleRow
	err := r.DB.Table("issues").Select("id", "project_id", "status", "kind", "source",
		r.sqlPayloadJSONText("completedAt")+" AS completed_at",
		r.sqlPayloadJSONText("clarification.startedAt")+" AS clarification_started_at",
		r.sqlPayloadJSONText("operations")+" AS operations",
	).Where("project_id IN ?", projectIDs).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	issues := make([]domain.Issue, 0, len(rows))
	for _, row := range rows {
		issue := domain.Issue{ID: row.ID, ProjectID: row.ProjectID, Status: row.Status, Kind: row.Kind, Source: row.Source}
		issue.CompletedAt, _ = time.Parse(time.RFC3339Nano, row.CompletedAt)
		issue.Clarification.StartedAt, _ = time.Parse(time.RFC3339Nano, row.ClarificationStartedAt)
		if row.Operations != "" && row.Operations != "null" {
			if err := json.Unmarshal([]byte(row.Operations), &issue.Operations); err != nil {
				return nil, err
			}
		}
		issues = append(issues, issue)
	}
	return issues, nil
}

func (r *AnalyticsRepo) businessDeliveryEvidence(filter domain.AnalyticsFilter, projectIDs []string, prefetchedRuns []domain.Run, prefetchedEvents map[string][]domain.RunEvent) (analyticsreport.DeliveryEvidence, error) {
	if len(projectIDs) == 0 {
		return analyticsreport.DeliveryEvidence{}, nil
	}
	issues, err := r.businessDeliveryIssues(projectIDs)
	if err != nil {
		return analyticsreport.DeliveryEvidence{}, err
	}
	// The completion window must not truncate earlier attempts or their tokens.
	// RunSummariesFor omits heavy outputs/logs and retains legacy issue -> project
	// fallback. It also supplies terminal event timing for the historical fallback.
	runs := prefetchedRuns
	if runs == nil {
		runs, err = r.runs.RunSummariesFor(domain.AnalyticsFilter{ProjectIDs: projectIDs}, "")
		if err != nil {
			return analyticsreport.DeliveryEvidence{}, err
		}
	}
	timingEvents := prefetchedEvents
	if timingEvents == nil {
		runIDs := make([]string, 0, len(runs))
		for _, run := range runs {
			runIDs = append(runIDs, run.ID)
		}
		timingEvents, err = runTimingEvents(r.runs.DB, runIDs)
		if err != nil {
			return analyticsreport.DeliveryEvidence{}, err
		}
	}
	var mrs []mrDeliveryStateRow
	q := r.DB.Table("mr_delivery_states AS mr").Select("mr.*").Joins("JOIN issues AS issue ON issue.id = mr.issue_id").
		Where("issue.project_id IN ? AND mr.state = ? AND mr.issue_id <> ?", projectIDs, "merged", domain.BaselinePromoteIssueID)
	if err := q.Find(&mrs).Error; err != nil {
		return analyticsreport.DeliveryEvidence{}, err
	}

	data := analyticsreport.DeliveryEvidence{Issues: issues, Runs: runs, Events: timingEvents, States: make([]domain.MRDeliveryState, 0, len(mrs))}
	for _, mr := range mrs {
		data.States = append(data.States, mr.toDomain())
	}
	data.Refs, err = r.businessDeliveryMRs(data.MergeCandidateRuns(filter))
	if err != nil {
		return analyticsreport.DeliveryEvidence{}, err
	}
	return data, nil
}
