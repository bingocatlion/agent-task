// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"agentflow/internal/accountstore"
	"agentflow/internal/assetstore"
	"agentflow/internal/assistantstore"
	"agentflow/internal/botinteraction"
	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/insightstore"
	"agentflow/internal/issuestore"
	"agentflow/internal/notificationstore"
	"agentflow/internal/projectcredentialstore"
	"agentflow/internal/projectstore"
	"agentflow/internal/repositorystore"
	"agentflow/internal/runstore"
	"agentflow/internal/schedulestore"
	"agentflow/internal/tokenstore"
	"agentflow/internal/workflowstore"
)

// ExecutionHTTPStorage selects the stores used by the web dispatch and review
// routes. Pass the same runtime stores to Engine so approval and dispatch
// receipts are visible to both components.
type ExecutionHTTPStorage struct {
	Runs                 runstore.HTTPStore
	Projects             projectstore.TeamStore
	BusinessDomains      projectstore.BusinessDomainCatalog
	BusinessReports      scopedBusinessReportReader
	InsightSources       insightstore.SourceManagement
	InsightManagement    insightstore.AuthorizedSourceManagement
	InsightIntake        insightstore.Intake
	Accounts             accountstore.Store
	Tokens               tokenstore.Store
	Workflows            workflowstore.Store
	Issues               issuestore.ContentStore
	IssueDispatch        issuestore.Dispatches
	IssueClosure         issuestore.Closure
	IssueDeletion        issuestore.ExecutionDeletion
	IssueCalendar        issuestore.IssueCalendar
	Schedules            schedulestore.Store
	ProjectSchedules     schedulestore.ProjectSchedules
	Repositories         repositorystore.Reader
	ProjectCredentials   projectcredentialstore.Store
	GitHTTPS             gitcredentialstore.Store
	Notifications        FixedExecutionNotifications
	NotificationBindings notificationstore.ExecutionBindingStore
	NotificationTrial    FixedExecutionTrial
	NotificationChannels interface {
		Channel(domain.NotificationBot) (botinteraction.Channel, error)
	}
	Assets                      assetstore.Store
	Sandboxes                   assetstore.SandboxCatalog
	Workspaces                  runstore.Workspaces
	RunnerWorkspacePeerURL      string
	RunnerWorkspaceControlToken string
	BasicUser, BasicPass        string
	// Ready optionally fences requests before authentication when the runtime
	// cannot establish current storage authority.
	Ready func() bool

	ConversationDeliveries deliverystore.Conversation
}

func (stores ExecutionHTTPStorage) configure(d *deps) {
	if stores.Runs != nil {
		d.runHTTP = stores.Runs
		d.runAccess = stores.Runs
		d.artifactStore = stores.Runs
		d.timelineStore = stores.Runs
	}
	if stores.Projects != nil {
		d.projectAccess, d.projectSettings = stores.Projects, stores.Projects
	}
	if stores.Accounts != nil {
		d.accountStore = stores.Accounts
		if source, ok := stores.Accounts.(interface {
			AssistantWorkbenchStorage() assistantstore.Workbench
		}); !d.fixedExecution && ok {
			if workbench := source.AssistantWorkbenchStorage(); workbench != nil {
				d.historyStore = workbench
				d.generationStore = workbench
				d.scheduledTasks = workbench
			}
		}
	}
	if stores.Tokens != nil {
		d.tokenStore = stores.Tokens
	}
	if stores.Workflows != nil {
		d.workflowReader = stores.Workflows
	}
	if stores.Issues != nil {
		d.issueStore = stores.Issues
	}
	d.issueDispatch = stores.IssueDispatch
	d.issueClosure = stores.IssueClosure
	d.issueDeletion = stores.IssueDeletion
	d.issueCalendar = stores.IssueCalendar
	if stores.Schedules != nil {
		d.scheduleStore = stores.Schedules
	}
	if stores.ConversationDeliveries != nil {
		d.conversationDeliveries = stores.ConversationDeliveries
	} else if !d.fixedExecution && (stores.Runs != nil || stores.Issues != nil) {
		d.conversationDeliveries = nil
		if _, runs := d.selectedSQLTaskStores(); runs != nil {
			d.conversationDeliveries = runs.DeliveryRecords()
		}
	}
	if stores.Repositories != nil {
		d.repositoryStore = stores.Repositories
	}
	if stores.ProjectCredentials != nil {
		d.credentialStore = stores.ProjectCredentials
	}
	if stores.GitHTTPS != nil {
		d.gitHTTPS = stores.GitHTTPS
	}
	if stores.Assets != nil {
		d.assetCatalog = stores.Assets
	}
	if stores.Sandboxes != nil {
		d.sandboxStore = stores.Sandboxes
	}
	if stores.Workspaces != nil {
		d.workspaceStore = stores.Workspaces
	}
}

func (d *deps) runHTTPStorage() runstore.HTTPStore {
	if d.runHTTP != nil {
		return d.runHTTP
	}
	return d.repo.RunsRepo
}

func (d *deps) executionRunState(id string) (domain.Run, bool) {
	if d.runStateReader != nil {
		run, found := d.runStateReader.RunState(id)
		return run, found && run.ID == id
	}
	if d.runHTTP != nil {
		run, err := d.runHTTP.RunWithNodes(id)
		return run, err == nil && run.ID == id
	}
	if d.repo != nil {
		return d.repo.RunState(id)
	}
	return domain.Run{}, false
}

func (d deps) scheduleStorage() schedulestore.Store {
	if d.scheduleStore != nil {
		return d.scheduleStore
	}
	return d.repo.CatalogRepo
}
