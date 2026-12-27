// SPDX-License-Identifier: GPL-3.0-only

package issuestore

import (
	"slices"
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

func BindRequirementPlaybook(issue *domain.Issue, project domain.Project) {
	if issue == nil || !domain.IsRequirementWorkItem(*issue) || issue.WithoutSOP() {
		return
	}
	if id := strings.TrimSpace(issue.PlaybookID); id != "" {
		if _, found := project.Playbook(id); !found {
			issue.PlaybookID = ""
		}
	}
	if strings.TrimSpace(issue.PlaybookID) == "" {
		if book, found := project.DefaultPlaybook(); found {
			issue.PlaybookID = book.ID
		}
	}
	book, found := project.Playbook(issue.PlaybookID)
	if !found {
		book, found = project.DefaultPlaybook()
	}
	if !found || len(book.Bindings) == 0 {
		return
	}
	if strings.TrimSpace(issue.WorkflowID) == "" {
		issue.WorkflowID = book.Bindings[0].WorkflowID
	}
}

// OpenWorkflowIDs includes the primary and alternate bindings of an open issue.
func OpenWorkflowIDs(issue domain.Issue) []string {
	if issue.Status == "closed" {
		return nil
	}
	ids := make([]string, 0, len(issue.SOPBindings)+1)
	if id := strings.TrimSpace(issue.WorkflowID); id != "" {
		ids = append(ids, id)
	}
	for _, binding := range issue.SOPBindings {
		if id := strings.TrimSpace(binding.WorkflowID); id != "" && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}
