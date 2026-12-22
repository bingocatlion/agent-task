// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"time"

	"github.com/gocql/gocql"
)

// MySQLScyllaRecommissionWorkerStores owns the restricted Worker connection.
// The caller runs the fixed-only scheduler and removes its heartbeat before Close.
type MySQLScyllaRecommissionWorkerStores struct {
	Runs             *RunsRepo
	Tasks            *RunnerTasksRepo
	Artifacts        *ArtifactsRepo
	Admission        *FixedAdmissionCoordinator
	Claims           *FixedWorkerClaims
	Runners          *RunnersRepo
	Instances        *EngineInstancesRepo
	FirstHeartbeatAt time.Time
	PinnedRunID      string
	session          *gocql.Session
}

func (stores MySQLScyllaRecommissionWorkerStores) Close() {
	if stores.session != nil {
		stores.session.Close()
	}
}

// Only the pinned v28 admission path may assemble these stores. The two
// journal releases did not change the v26 execution tables. The ordinary
// Open* functions retain their independent, stricter catalog selection.
func (target *mySQLScyllaTarget) newRecommissionWorkerStores() (MySQLScyllaRecommissionWorkerStores, error) {
	var zero MySQLScyllaRecommissionWorkerStores
	state := target.recommission
	keyspace := target.candidate.Administrator.Keyspace
	if state == nil || state.worker == nil || target.admin == nil || state.worker == target.admin || state.writer != nil ||
		state.catalog.record.version != scyllaProjectRecommissionCatalogVersion || state.catalog.record.state != catalogApplied ||
		state.catalog.restore.restoreVersion != scyllaNativeIssueProjectRestoreCatalogVersion || state.catalog.restore.record.state != catalogApplied ||
		state.catalog.restore.sourceCatalog != catalogMySQLIssueDispatchVersion || validateKeyspace(keyspace) != nil {
		return zero, errors.New("ScyllaDB Worker recommission requires its dedicated session and applied v28 catalog")
	}
	if err := target.checkRecommissionDecisionRoleName(state.decisionRole, state.nextWorkerRole); err != nil {
		return zero, err
	}

	session := state.worker
	version := state.catalog.restore.sourceCatalog
	table := func(name string) string { return qualifiedTable(keyspace, name) }
	runs := versionedRunsRepo(session, keyspace, version)
	// Keep the historical identity and Issue publication fences on reads.
	// No automatic placement queue, Issue dispatcher or calendar is opened.
	runs.projectAutoQueue = ""
	accounts := &AccountsRepo{session: session, table: table(accountsTable), bootstrapTable: table(accountBootstrapTable)}
	projects := &ProjectsRepo{session: session, projects: table(projectTable), candidates: table(projectCandidateTable),
		resourceIDs: table(projectResourceIDsTable), repositoryDirectory: table(repositoryDirectoryTable),
		workerClaims: newWorkerClaimAuthority(session, keyspace, version)}
	runners := &RunnersRepo{session: session, registry: table(runnerRegistryTable), sessions: table(runnerSessionTable),
		scopes: table(runnerByScopeTable), accounts: accounts, projects: projects,
		workerClaims: newWorkerClaimAuthority(session, keyspace, version)}

	queue := &FixedAdmissionQueue{session: session, table: table(fixedAdmissionQueueTable), heldIndex: true}
	admission := &FixedAdmissionCoordinator{runs: runs, queue: queue, runners: runners,
		coalescer: newFixedAdmissionEnqueueCoalescer(queue.enqueueBatchWithConfirmedHead)}
	claims, err := OpenFixedWorkerClaims(admission)
	if err != nil {
		return zero, err
	}

	native := workerClaimRunRepo(session, keyspace)
	native.fixedWorkerLeases, native.nativeScripts = runs.fixedWorkerLeases, runs.nativeScripts
	native.nativeCleanup, native.nativeApprovals = runs.nativeCleanup, runs.nativeApprovals
	tasks := &RunnerTasksRepo{session: session, registry: runners, authority: table(taskAuthorityTable),
		queue: table(taskQueueTable), byRun: table(taskByRunTable), catalog: table(taskCatalogTable), active: table(taskActiveTable),
		cleanupRuns: &RunsRepo{session: session, table: runs.table}, nativeRuns: native}
	runners.SetRunnerQueueRevoker(tasks)
	return MySQLScyllaRecommissionWorkerStores{
		Runs: runs, Tasks: tasks, Admission: admission, Claims: claims, Runners: runners, session: session,
		Artifacts: &ArtifactsRepo{runs: runs, blobs: table(artifactBlobTable), chunks: table(artifactChunkTable)},
		Instances: &EngineInstancesRepo{session: session, table: table(engineInstanceTable)},
	}, nil
}
