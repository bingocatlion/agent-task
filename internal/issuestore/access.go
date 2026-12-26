// SPDX-License-Identifier: GPL-3.0-only

// Package issuestore defines persistence contracts for execution requirements.
package issuestore

import (
	"context"

	"agentflow/internal/domain"
)

// Reader returns one Issue from the selected execution catalog.
type Reader interface {
	Issue(id string) (domain.Issue, bool)
}

// RunTaskReader resolves legacy Run stamps through the Issue dispatch index.
// Implementations must use the same catalog as their Issue reads.
type RunTaskReader interface {
	Reader
	IssueTaskForRun(runID string) (taskID, issueID string, found bool)
}

type ProjectReader interface {
	// Missing requirements are absent. These reads expose only project IDs.
	IssueProjectID(id string) (string, error)
	IssueProjectIDs(ids []string) (map[string]string, error)
}

// RequirementTaskReader returns progress tasks owned by the authorized issue.
type RequirementTaskReader interface {
	RequirementTasks(ctx context.Context, issueID, projectID string) ([]domain.Task, error)
}
