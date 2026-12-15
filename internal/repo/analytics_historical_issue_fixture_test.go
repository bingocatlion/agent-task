package repo

import "agentflow/internal/domain"

// writeIssue seeds historical analytics fixtures with their stored values.
// The production save assigns live timestamps and validates project admission.
func (r *IssuesRepo) writeIssue(issue domain.Issue) error {
	return upsert(r.DB, "issues", issueValues(issue))
}
