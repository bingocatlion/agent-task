// SPDX-License-Identifier: GPL-3.0-only

package issuestore

import (
	"strings"

	"agentflow/internal/domain"
)

const (
	IssueFixWorkflowID    = "issue-fix-production"
	RequirementWorkflowID = "requirement-development-production"
)

func DefaultWorkflowID(source, kind string) string {
	if source == "gongfeng" || kind == "issue" {
		return IssueFixWorkflowID
	}
	return RequirementWorkflowID
}

// BindDefaultWorkflow keeps explicit choices and uses an installed project
// defect LOOP when available. Generic project defaults serve both issue kinds.
func BindDefaultWorkflow(issue *domain.Issue, projectWorkflowID, projectIssueWorkflowID string) {
	if issue.Source == "gongfeng" && issue.Kind == "" {
		issue.Kind = "issue"
	}
	if issue.WorkflowID != "" {
		return
	}
	projectWorkflowID = strings.TrimSpace(projectWorkflowID)
	if issue.Source != "gongfeng" && issue.Kind != "issue" {
		if projectWorkflowID != "" {
			issue.WorkflowID = projectWorkflowID
			return
		}
	} else if id := strings.TrimSpace(projectIssueWorkflowID); id != "" {
		issue.WorkflowID = id
		return
	} else {
		switch projectWorkflowID {
		case domain.GenericBackendDeliveryWorkflowID, domain.GenericProductDeliveryWorkflowID, domain.GenericFrontendDeliveryWorkflowID:
			issue.WorkflowID = projectWorkflowID
			return
		}
	}
	issue.WorkflowID = DefaultWorkflowID(issue.Source, issue.Kind)
}
