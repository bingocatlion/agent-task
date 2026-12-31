// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"github.com/gocql/gocql"
)

const (
	taskAuthorityTable = "mantis_execution_runner_tasks"
	taskQueueTable     = "mantis_execution_runner_task_queue"
	taskByRunTable     = "mantis_execution_runner_task_by_run"
	taskCatalogTable   = "mantis_execution_runner_task_catalog"
	taskActiveTable    = "mantis_execution_runner_task_active"
	taskPreparing      = "preparing"
	taskBucketCount    = 32
	taskSnapshotLimit  = 1 << 20
	taskMutationLimit  = 5
)

var (
	_                          runnertaskstore.Store = (*RunnerTasksRepo)(nil)
	ErrRunnerTaskUnsupported                         = errors.New("ScyllaDB Runner task exceeds the supported fixed native scope")
	ErrRunnerTaskCommitUnknown                       = errors.New("ScyllaDB Runner task mutation could not be confirmed")
)

type RunnerTasksRepo struct {
	session                                  *gocql.Session
	registry                                 *RunnersRepo
	cleanupRuns                              *RunsRepo
	nativeRuns                               *RunsRepo
	family                                   *runnerFamilyStores
	authority, queue, byRun, catalog, active string
	reaper                                   sync.Mutex
	nextBucket                               int
	reapAfter                                [taskBucketCount]string
}

func OpenRunnerTasksRepo(ctx context.Context, session *gocql.Session, keyspace string, registry *RunnersRepo) (*RunnerTasksRepo, error) {
	if registry == nil || registry.session != session || registry.registry != qualifiedTable(keyspace, runnerRegistryTable) {
		return nil, errors.New("ScyllaDB Runner task queue requires the execution registry in the same keyspace")
	}
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < 3 || audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB Runner tasks require a current execution catalog")
	}
	repo := &RunnerTasksRepo{session: session, registry: registry, authority: qualifiedTable(keyspace, taskAuthorityTable),
		queue: qualifiedTable(keyspace, taskQueueTable), byRun: qualifiedTable(keyspace, taskByRunTable),
		catalog: qualifiedTable(keyspace, taskCatalogTable), active: qualifiedTable(keyspace, taskActiveTable)}
	if audit.Version >= catalogFixedAdmissionVersion {
		repo.cleanupRuns = &RunsRepo{session: session, table: qualifiedTable(keyspace, runCommandTable)}
	}
	if audit.Version >= catalogFixedWorkerLeaseVersion {
		repo.nativeRuns = workerClaimRunRepo(session, keyspace)
		repo.nativeRuns.fixedWorkerLeases = true
		repo.nativeRuns.nativeScripts = true
		repo.nativeRuns.nativeCleanup = audit.Version >= catalogNativeCleanupVersion
		repo.nativeRuns.nativeApprovals = audit.Version >= catalogNativeApprovalVersion
	}
	if hasRunFamilyHandoffRelease(audit.History[audit.Version-1]) {
		runs, err := OpenRunsRepo(ctx, session, keyspace)
		if err != nil {
			return nil, err
		}
		queue, err := OpenFixedAdmissionQueue(ctx, session, keyspace)
		if err != nil {
			return nil, err
		}
		repo.family = &runnerFamilyStores{runs: runs, admission: queue,
			artifacts: &ArtifactsRepo{runs: runs, blobs: qualifiedTable(keyspace, artifactBlobTable), chunks: qualifiedTable(keyspace, artifactChunkTable)}}
	}
	registry.SetRunnerQueueRevoker(repo)
	return repo, nil
}

type scyllaTaskInput struct {
	Command, Workspace         string
	Sandbox                    *domain.RunnerSandboxSpec
	Invocation                 *domain.RunnerInvocation
	ProjectCredentialIDs       []string `json:",omitempty"`
	Action                     string   `json:",omitempty"`
	ExpectedWorkspaceIdentity  string   `json:",omitempty"`
	WorkspaceCleanupGeneration int      `json:",omitempty"`
	Provider                   string   `json:",omitempty"`
	Prompt                     string   `json:",omitempty"`
}

type scyllaTaskResult struct {
	ExitCode      *int
	Result, Error string
	Artifacts     map[string]string
	Outputs       *domain.RunnerTaskOutputs
}

type scyllaTaskRow struct {
	id, runner, run, node, provider, status, desired, owner string
	attempt, maxAttempts                                    int
	lease, created, updated, started, completed             int64
	version, eventCursor                                    int64
	operation                                               gocql.UUID
	leaseExpired                                            bool
	input, result                                           []byte
	now                                                     time.Time
}

func (r *RunnerTasksRepo) query(ctx context.Context, statement string, args ...any) *gocql.Query {
	return r.session.QueryWithContext(ctx, statement, args...).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
}

func (r *RunnerTasksRepo) cas(ctx context.Context, statement string, args ...any) (bool, error) {
	return r.query(ctx, statement, args...).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).Idempotent(false).MapScanCAS(make(map[string]any))
}

func (r *RunnerTasksRepo) readTask(ctx context.Context, id string, payload bool) (scyllaTaskRow, error) {
	row := scyllaTaskRow{id: id}
	var now int64
	fields := `runner_id,run_id,node_id,provider,task_status,desired_state,lease_owner,attempt,max_attempts,
		lease_until_ms,created_ms,updated_ms,started_ms,completed_ms,task_version,operation_id,event_cursor,lease_expired,toUnixTimestamp(now())`
	values := []any{&row.runner, &row.run, &row.node, &row.provider, &row.status, &row.desired, &row.owner, &row.attempt, &row.maxAttempts,
		&row.lease, &row.created, &row.updated, &row.started, &row.completed, &row.version, &row.operation, &row.eventCursor, &row.leaseExpired, &now}
	if payload {
		fields += `,input_payload,result_payload`
		values = append(values, &row.input, &row.result)
	}
	err := r.query(ctx, `SELECT `+fields+` FROM `+r.authority+` WHERE task_id = ? AND cursor = 0`, id).
		Consistency(gocql.LocalSerial).Scan(values...)
	if errors.Is(err, gocql.ErrNotFound) {
		return row, nil
	}
	if err != nil {
		return scyllaTaskRow{}, errors.New("could not read ScyllaDB Runner task authority")
	}
	row.now = time.UnixMilli(now).UTC()
	if row.version <= 0 || row.operation == (gocql.UUID{}) || !validTaskProvider(row.id, row.provider) || row.runner == "" || row.created <= 0 || now <= 0 ||
		row.attempt < 0 || row.maxAttempts <= 0 || row.attempt > row.maxAttempts || row.eventCursor < 0 ||
		(row.owner != "") != (row.lease > 0) || row.leased() != (row.owner != "") ||
		!row.leased() && !row.terminal() && row.status != taskPreparing && row.status != domain.RunnerTaskQueued ||
		payload && (len(row.input) == 0 || len(row.input) > taskSnapshotLimit || len(row.result) > taskSnapshotLimit) {
		return scyllaTaskRow{}, errors.New("invalid ScyllaDB Runner task authority")
	}
	return row, nil
}

func validTaskProvider(id, provider string) bool {
	return provider == "terminal" || provider == "codex" && strings.HasPrefix(id, fixedNativeNextPrefix)
}

func (row scyllaTaskRow) leased() bool {
	return row.status == domain.RunnerTaskLeased || row.status == domain.RunnerTaskRunning
}

func (row scyllaTaskRow) terminal() bool { return terminalTaskStatus(row.status) }

func terminalTaskStatus(status string) bool {
	return status == domain.RunnerTaskSuccess || status == domain.RunnerTaskFailed || status == domain.RunnerTaskCanceled
}

func taskTime(value int64) *time.Time {
	if value == 0 {
		return nil
	}
	at := time.UnixMilli(value).UTC()
	return &at
}

func (row scyllaTaskRow) summary() domain.RunnerTask {
	return domain.RunnerTask{ID: row.id, RunnerID: row.runner, RunID: row.run, NodeID: row.node, Provider: row.provider,
		Status: row.status, DesiredState: row.desired, LeaseOwner: row.owner, Attempt: row.attempt, MaxAttempts: row.maxAttempts,
		LeaseUntil: taskTime(row.lease), StartedAt: taskTime(row.started), CompletedAt: taskTime(row.completed),
		CreatedAt: time.UnixMilli(row.created).UTC(), UpdatedAt: time.UnixMilli(row.updated).UTC()}
}

func (row scyllaTaskRow) task() (domain.RunnerTask, error) {
	task := row.summary()
	var input scyllaTaskInput
	var result scyllaTaskResult
	if json.Unmarshal(row.input, &input) != nil || len(row.result) != 0 && json.Unmarshal(row.result, &result) != nil {
		return domain.RunnerTask{}, errors.New("invalid ScyllaDB Runner task snapshot")
	}
	task = input.apply(task)
	if task.Provider == "codex" && (input.Provider != task.Provider || !validNativeAgentTask(task)) ||
		task.Provider == "terminal" && (input.Provider != "" || input.Prompt != "" || input.Action == domain.RunnerTaskActionContinueAgent) {
		return domain.RunnerTask{}, errors.New("invalid ScyllaDB Runner task provider snapshot")
	}
	if task.RequiresExistingScriptWorkspace() && !validExistingWorkspaceTask(task) ||
		task.Action != "" && !task.RequiresExistingWorkspace() &&
			(task.Action != domain.RunnerTaskActionCleanupRun || task.Sandbox != nil || !validRunnerCleanupScope(task)) {
		return domain.RunnerTask{}, errors.New("invalid ScyllaDB Runner task cleanup scope")
	}
	if !validTaskCredentialBindings(task) || task.Sandbox != nil && !validNativeTaskEnvironment(task.Sandbox.Profile.Environment) {
		return domain.RunnerTask{}, errors.New("invalid ScyllaDB Runner task bindings or sandbox environment")
	}
	task.ExitCode, task.Result, task.Error, task.Artifacts, task.Outputs = result.ExitCode, result.Result, result.Error, result.Artifacts, result.Outputs
	return task, nil
}

func (input scyllaTaskInput) apply(task domain.RunnerTask) domain.RunnerTask {
	task.Command, task.Prompt, task.Workspace, task.Sandbox, task.Invocation = input.Command, input.Prompt, input.Workspace, input.Sandbox, input.Invocation
	task.ProjectCredentialIDs = input.ProjectCredentialIDs
	task.Action = input.Action
	task.ExpectedWorkspaceIdentity = input.ExpectedWorkspaceIdentity
	task.WorkspaceCleanupGeneration = input.WorkspaceCleanupGeneration
	return task
}

func encodeTaskSnapshot(value any) ([]byte, error) {
	blob, err := json.Marshal(value)
	if err != nil || len(blob) > taskSnapshotLimit {
		return nil, ErrRunnerTaskUnsupported
	}
	return blob, nil
}

func (r *RunnerTasksRepo) confirmTaskCAS(ctx context.Context, id string, version int64, op gocql.UUID, applied bool, writeErr error) (bool, error) {
	if writeErr == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	current, err := r.readTask(proof, id, false)
	if err == nil && current.version == version && current.operation == op {
		return true, nil
	}
	return false, errors.Join(ErrRunnerTaskCommitUnknown, writeErr)
}

func (r *RunnerTasksRepo) RunnerTask(id string) (domain.RunnerTask, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	row, err := r.readTask(ctx, id, true)
	if err != nil || row.version == 0 || row.status == taskPreparing {
		return domain.RunnerTask{}, false
	}
	task, err := row.task()
	return task, err == nil
}

func (r *RunnerTasksRepo) RunnerTaskControl(id string) (domain.RunnerTask, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	row, err := r.readTask(ctx, id, false)
	if err != nil || row.version == 0 || row.status == taskPreparing {
		return domain.RunnerTask{}, false
	}
	return row.summary(), true
}
