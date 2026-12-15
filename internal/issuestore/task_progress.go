// SPDX-License-Identifier: GPL-3.0-only

package issuestore

import (
	"strings"

	"agentflow/internal/domain"
)

// TaskStatusFromRun maps execution state to the existing issue task contract.
func TaskStatusFromRun(runStatus string) string {
	return map[string]string{"queued": "queued", "running": "running", "waiting": "running", "succeeded": "completed", "failed": "failed", "cancelled": "cancelled"}[runStatus]
}

// IssueStatusFromLatestTask preserves issue closure and delivery authority.
func IssueStatusFromLatestTask(issue domain.Issue, taskStatus string) string {
	if strings.EqualFold(issue.Status, "closed") {
		return "closed"
	}
	if issue.TrackerClosed() {
		return "closed"
	}
	if issue.DeliveryLocked() {
		return "done"
	}
	switch taskStatus {
	case "running":
		return "in_progress"
	case "completed":
		if issue.Status == "done" {
			return "done"
		}
		return "in_review"
	case "failed":
		return "blocked"
	case "cancelled":
		if issue.Status == "done" {
			return "done"
		}
		return "cancelled"
	default:
		return issue.Status
	}
}
