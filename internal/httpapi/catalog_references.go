// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"

	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
)

func (d *deps) workflowDeletionBlockers(ctx context.Context, id string) (int, []string, error) {
	runs, runsOK := d.runHTTPStorage().(runstore.WorkflowRunReader)
	issues, issuesOK := d.issueStorage().(issuestore.WorkflowBindingReader)
	if !runsOK || !issuesOK {
		return 0, nil, errors.New("workflow reference lookup unavailable")
	}
	active, err := runs.ActiveWorkflowRunCount(ctx, id)
	if err != nil {
		return 0, nil, err
	}
	bound, err := issues.OpenWorkflowIssueIDs(ctx, id)
	return active, bound, err
}
