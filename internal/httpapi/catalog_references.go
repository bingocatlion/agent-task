// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"agentflow/internal/domain"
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

// A shared LOOP can be blocked by a requirement in another project. The
// conflict must survive, but only the LOOP's own project can supply IDs.
func (d *deps) workflowIssueBindingWarning(workflow domain.WorkflowDefinition, issueIDs []string) string {
	const blocked = "该 LOOP 仍被未关闭的 Issue 绑定，请先改绑"
	if workflow.ProjectID == "" {
		return blocked
	}
	store := d.issueStorage()
	visible := make([]string, 0, len(issueIDs))
	for _, id := range issueIDs {
		issue, ok := store.Issue(id)
		if ok && issue.ProjectID == workflow.ProjectID && slices.Contains(issuestore.OpenWorkflowIDs(issue), workflow.ID) {
			visible = append(visible, id)
		}
	}
	if len(visible) == 0 {
		return blocked
	}
	message := fmt.Sprintf("该 LOOP 仍被 %d 个未关闭的 Issue 绑定（%s），请先改绑", len(visible), strings.Join(visible, "、"))
	if len(visible) != len(issueIDs) {
		message += "。其他引用也需要解除"
	}
	return message
}
