package httpapi

import (
	"maps"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
)

// Partial edits and reimports keep branches for repositories that remain bound.
// Expanding a legacy single-repository issue preserves its original work branch.
func (h issuesHandlers) inheritIssueRepositoryBranches(issue *domain.Issue, previous domain.Issue) {
	if previous.RepositoryBranches == nil && len(issue.EffectiveRepositoryIDs()) <= 1 {
		return
	}
	h.normalizeLegacyIssueBaseBranch(&previous)
	branches := make(map[string]string)
	for _, id := range issue.EffectiveRepositoryIDs() {
		if branch := previous.WorkBranchForRepository(id); branch != "" {
			branches[id] = branch
		}
	}
	issue.RepositoryBranches = branches
	issue.BaseBranch = ""
}

// A stored shared branch can never be a valid selection: older intake and
// tracker sync populated BaseBranch with the repository default, which may have
// been renamed since. Interpret any shared branch as blank.
func legacyIssueDefaultBranch(branch string, repository domain.Repository) bool {
	return issuestore.SharedRepositoryBranch(branch, repository)
}

// Older intake and tracker sync populated BaseBranch with the first repository
// default. Preserve partial edits by interpreting that legacy value as blank.
func (h issuesHandlers) normalizeLegacyIssueBaseBranch(issue *domain.Issue) {
	ids := issue.EffectiveRepositoryIDs()
	if len(ids) == 0 {
		if project, ok := h.executionProject(issue.ProjectID); ok && strings.TrimSpace(project.DefaultRepositoryID) != "" {
			ids = []string{project.DefaultRepositoryID}
		}
	}
	if len(ids) > 0 {
		if repository, ok := h.repositoryStorage().Repository(ids[0]); ok && legacyIssueDefaultBranch(issue.BaseBranch, repository) {
			issue.BaseBranch = ""
		}
	}
}

// A CLI session remembers code from its original checkout. Keep the business
// answers and history, but start a fresh session when its repository changes.
func (h issuesHandlers) invalidateIssueClarifySessionOnRepositoryChange(issue *domain.Issue, previous domain.Issue) {
	ids := func(v domain.Issue) []string {
		out := v.EffectiveRepositoryIDs()
		if len(out) == 0 {
			if project, ok := h.executionProject(v.ProjectID); ok && strings.TrimSpace(project.DefaultRepositoryID) != "" {
				out = []string{strings.TrimSpace(project.DefaultRepositoryID)}
			}
		}
		return out
	}
	if issue.ProjectID == previous.ProjectID && strings.TrimSpace(issue.BaseBranch) == strings.TrimSpace(previous.BaseBranch) && maps.Equal(issue.RepositoryBranches, previous.RepositoryBranches) && slices.Equal(ids(*issue), ids(previous)) {
		return
	}
	issue.Clarification.SessionID = ""
	issue.Clarification.SessionUserID = 0
}
