package repo

import (
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
)

// RunIssueReader keeps legacy telemetry lookups on the selected SQL lifecycle.
func (r *RunsRepo) RunIssueReader() issuestore.Reader {
	return r.issues
}

// LatestIssueSOPRun returns the newest top-level LOOP run of an issue; role
// group records and conversation workspaces are not LOOP runs.
func (r *RunsRepo) LatestIssueSOPRun(issueID, projectID string) (domain.Run, bool) {
	issue := r.sqlExecutionContextJSONText("issueId")
	project := r.sqlExecutionContextJSONText("projectId")
	ids := []string{}
	if err := r.DB.Model(&runRow{}).
		Where(issue+" = ? AND "+project+" = ? AND (kind IS NULL OR kind <> ?)", issueID, projectID, domain.RunKindWorkspace).
		Order("created_at DESC, id DESC").Limit(20).Pluck("id", &ids).Error; err != nil {
		return domain.Run{}, false
	}
	for _, id := range ids {
		run, ok := r.RunState(id)
		if ok && run.ExecutionContext.IssueID == issueID && run.ExecutionContext.ProjectID == projectID &&
			run.ExecutionContext.ParentRunID == "" && !run.IsWorkspace() && !run.HistoricalGroup() {
			return run, true
		}
	}
	return domain.Run{}, false
}
