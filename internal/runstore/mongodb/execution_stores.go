// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"

	"agentflow/internal/credcrypt"
	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

// ExecutionStores keeps one audited database behind the domains selected by
// the execution process. It never applies a migration or provisions data.
type ExecutionStores struct {
	Runs               *RunsRepo
	Instances          *EngineInstancesRepo
	Runners            *RunnersRepo
	Projects           *ProjectsRepo
	BusinessDomains    *BusinessDomainsRepo
	Accounts           *AccountsRepo
	Tokens             *TokensRepo
	Assets             *AssetsRepo
	Workflows          *WorkflowsRepo
	Issues             *IssuesRepo
	Deliveries         *DeliveryRepo
	Insights           *InsightsRepo
	Repositories       *RepositoriesRepo
	ProjectCredentials *ProjectCredentialsRepo
	GitHTTPS           *GitHTTPSRepo
	Notifications      *NotificationsRepo
	ProjectSchedules   *ProjectSchedulesRepo
}

func OpenExecutionStores(ctx context.Context, db *mongo.Database, keys *credcrypt.Keyring, candidate ...MySQLMongoRuntimeIntent) (*ExecutionStores, executionstorage.Audit, error) {
	if db == nil {
		return nil, executionstorage.Audit{}, errors.New("MongoDB execution database is required")
	}
	if len(candidate) > 1 {
		return nil, executionstorage.Audit{}, errors.New("MongoDB execution accepts a single candidate runtime intent")
	}
	audit, primary, err := administerCatalogWithPrimary(ctx, db, false, false, len(candidate) == 1)
	if err != nil {
		return nil, audit, err
	}
	var stage mysqlMongoVerifiedStage
	if len(candidate) == 1 {
		if stage, err = checkMySQLMongoRuntimeStartup(ctx, db, candidate[0], audit.Version); err != nil {
			return nil, executionstorage.Audit{}, err
		}
	}
	stageVersion := stage.Version
	guardedStage := stageVersion == executionstorage.MySQLMongoProjectExportVersion ||
		audit.Version >= mysqlMongoIssueDispatchCatalogVersion && stageVersion == executionstorage.MySQLMongoIssueDispatchExportVersion
	if len(audit.Pending) != 0 && (!guardedStage || !mySQLMongoLegacyCatalog(ctx, db, audit)) {
		action := "upgrade"
		if audit.Version == 0 {
			action = "init"
		}
		return nil, audit, fmt.Errorf("MongoDB execution catalog version %d of %d, %s is pending; run -db-action %s with the migration connection",
			audit.Version, audit.TargetVersion, audit.Pending[0].Filename, action)
	}

	db = executionDatabase(db)
	stores := &ExecutionStores{
		Runs: newRunsRepo(db, primary), Instances: &EngineInstancesRepo{db: db}, Runners: newRunnersRepo(db, primary),
		Projects: &ProjectsRepo{db: db}, Accounts: &AccountsRepo{db: db}, Tokens: &TokensRepo{db: db},
		Assets: &AssetsRepo{db: db}, Issues: &IssuesRepo{db: db, tapdIndexed: audit.Version >= tapdIssueCatalogVersion && stageVersion == 0}, Repositories: &RepositoriesRepo{db: db},
		ProjectCredentials: &ProjectCredentialsRepo{db: db}, GitHTTPS: &GitHTTPSRepo{db: db, keys: keys},
		BusinessDomains:  &BusinessDomainsRepo{db: db},
		Notifications:    &NotificationsRepo{db: db, keys: keys},
		ProjectSchedules: &ProjectSchedulesRepo{db: db},
	}
	if audit.Version >= 24 {
		stores.Deliveries = &DeliveryRepo{db: db, reportArchive: stage.businessReportArchive()}
	}
	if audit.Version >= 25 {
		stores.Insights = &InsightsRepo{db: db}
		stores.Deliveries.insights = stores.Insights
	}
	stores.Workflows = newWorkflowsRepo(db, primary, WorkflowLookups{
		Sandbox:             stores.Assets.LookupWorkflowSandbox,
		NotificationBinding: stores.Notifications.ValidateWorkflowNotificationBindings,
		AgentScopes:         stores.Assets.ValidateWorkflowAgentScopes,
		CredentialBindings:  stores.ProjectCredentials.ValidateWorkflowCredentialBindings,
	})
	return stores, audit, nil
}
