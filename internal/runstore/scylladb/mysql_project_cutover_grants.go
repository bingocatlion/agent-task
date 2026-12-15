// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import "slices"

// MySQLScyllaCutoverRoleGrants lists the keyspace SELECT grant and the
// individual table MODIFY grants proposed for an ordinary runtime role.
type MySQLScyllaCutoverRoleGrants struct {
	SelectKeyspace string   `json:"selectKeyspace"`
	ModifyTables   []string `json:"modifyTables"`
}

func mysqlScyllaCutoverGrants(keyspace string) (api, worker MySQLScyllaCutoverRoleGrants) {
	shared := []string{
		engineInstanceTable, runCommandTable, runIndexTable, runIndexBucketsTable,
		fixedAdmissionQueueTable, projectAutoQueueTable, projectTable, runnerRegistryTable,
		taskAuthorityTable, taskQueueTable, taskActiveTable, issueContentTable,
		issueDispatchRecoveryTable, issueCalendarAuthorityTable, issueCalendarDueTable, issueCalendarProjectTable,
	}
	// The API manages accounts, catalog, Runner session binding, artifacts and
	// workspaces. The Worker adds its two new-task projections on publication.
	apiTables := []string{
		accountsTable, accountBootstrapTable, apiTokenTable, apiTokenIDTable, apiTokenOwnerTable,
		projectCandidateTable, projectResourceIDsTable, repositoryDirectoryTable, runnerSessionTable, runnerByScopeTable,
		workflowTable, workflowBucketTable, sandboxTable, sandboxBucketTable, assetCatalogTable, assetCatalogFileTable,
		gitHTTPSCredentialTable, gitHTTPSHostTable, issueIndexTable, issueCounterTable, issueImageTable, issueCommentIDTable,
		artifactBlobTable, artifactChunkTable, checkpointArchiveChunkTable,
	}
	api = MySQLScyllaCutoverRoleGrants{SelectKeyspace: keyspace, ModifyTables: slices.Concat(shared, apiTables)}
	worker = MySQLScyllaCutoverRoleGrants{SelectKeyspace: keyspace, ModifyTables: slices.Concat(shared, []string{taskByRunTable, taskCatalogTable})}
	slices.Sort(api.ModifyTables)
	slices.Sort(worker.ModifyTables)
	return api, worker
}
