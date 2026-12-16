// SPDX-License-Identifier: GPL-3.0-only

package issuestore

import (
	"context"

	"agentflow/internal/domain"
)

type TAPDCommand struct {
	// IssueID is set for resync. Import instead supplies the target project,
	// external link and intake selections.
	IssueID            string
	ProjectID          string
	URL                string
	WorkflowID         string
	RepositoryIDs      []string
	BaseBranch         *string
	RepositoryBranches map[string]string
	Actor              domain.IssueOperation
	LoginName          string
	AllowlistedAdmin   bool
}

// TAPDIssues reads through the selected project's connector, commits the
// mutation under current authority, and returns the saved issue.
type TAPDIssues interface {
	TAPDIssueSyncAvailable() bool
	SyncTAPDIssue(context.Context, TAPDCommand) (domain.Issue, error)
}
