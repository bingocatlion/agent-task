package repo

import (
	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"
)

func (r *CatalogRepo) validateWorkflowNotifications(workflow domain.WorkflowDefinition) error {
	return workflowstore.ValidateNotifications(workflow, func(projectID string, bindings []domain.NotificationBinding) error {
		return r.notifications.validateNotificationBindings(r.DB, projectID, bindings, false)
	})
}
