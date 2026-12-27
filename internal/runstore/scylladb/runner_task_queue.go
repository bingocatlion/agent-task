// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

func encodeTaskInput(task domain.RunnerTask) ([]byte, error) {
	if strings.TrimSpace(task.ID) != task.ID || task.ID == "" || len(task.ID) > 191 ||
		strings.HasPrefix(task.ID, domain.RunnerFamilyScriptTaskPrefix) ||
		strings.TrimSpace(task.RunnerID) != task.RunnerID || task.RunnerID == "" || len(task.RunnerID) > 191 ||
		len(task.RunID) > 191 || len(task.NodeID) > 191 || !domain.SafeWorkspaceRelPath(task.Workspace) ||
		len(task.Args) != 0 || task.PreviewArchive != nil || !validTaskCredentialBindings(task) ||
		task.Attempt != 0 || task.DesiredState != "" || task.LeaseOwner != "" || task.LeaseUntil != nil || task.Outputs != nil ||
		task.StartedAt != nil || task.CompletedAt != nil || task.ExitCode != nil || task.Result != "" || task.Error != "" || len(task.Artifacts) != 0 ||
		task.MaxAttempts > 64 || task.Status != "" && task.Status != domain.RunnerTaskQueued {
		return nil, ErrRunnerTaskUnsupported
	}
	if task.Action == domain.RunnerTaskActionContinueAgent {
		if !validNativeAgentTask(task) {
			return nil, ErrRunnerTaskUnsupported
		}
		sandbox, err := normalizeNativeTaskSandbox(task.Sandbox)
		if err != nil {
			return nil, err
		}
		return encodeTaskSnapshot(scyllaTaskInput{Provider: task.Provider, Prompt: task.Prompt, Workspace: task.Workspace,
			Sandbox: sandbox, Invocation: task.Invocation, Action: task.Action, ExpectedWorkspaceIdentity: task.ExpectedWorkspaceIdentity})
	}
	if task.Provider != "terminal" || task.Prompt != "" {
		return nil, ErrRunnerTaskUnsupported
	}
	if task.Action == domain.RunnerTaskActionCleanupRun {
		if !validRunnerCleanupScope(task) {
			return nil, ErrRunnerTaskUnsupported
		}
		if task.Sandbox != nil {
			if _, err := normalizeNativeTaskSandbox(task.Sandbox); err != nil {
				return nil, err
			}
		}
		// A native cleanup does not reopen an execution sandbox or carry
		// its configured environment on the wire.
		return encodeTaskSnapshot(scyllaTaskInput{Workspace: task.Workspace, Action: task.Action,
			ExpectedWorkspaceIdentity: task.ExpectedWorkspaceIdentity, WorkspaceCleanupGeneration: task.WorkspaceCleanupGeneration})
	}
	existing := task.RequiresExistingScriptWorkspace()
	if existing && !validExistingWorkspaceTask(task) ||
		!existing && (task.Action != "" || task.ExpectedWorkspaceIdentity != "" || task.WorkspaceCleanupGeneration != 0) ||
		strings.HasPrefix(task.ID, fixedNativeCleanupTaskPrefix) || !existing && (strings.HasPrefix(task.ID, fixedNativeReworkTaskPrefix) || strings.HasPrefix(task.ID, fixedNativeNextPrefix)) || strings.TrimSpace(task.Command) == "" || len(task.Command) > 128<<10 {
		return nil, ErrRunnerTaskUnsupported
	}
	task = runnertaskstore.TaskForPersistence(task)
	sandbox, err := normalizeNativeTaskSandbox(task.Sandbox)
	if err != nil {
		return nil, err
	}
	if invocation := task.Invocation; invocation != nil {
		allowed := domain.RunnerInvocation{RunID: task.RunID, NodeID: task.NodeID, InvocationID: invocation.InvocationID,
			DisableBrowser: invocation.DisableBrowser, ReportOutputs: invocation.ReportOutputs, ArtifactTransfer: invocation.ArtifactTransfer,
			OutputFiles: invocation.OutputFiles, ArtifactDirectory: invocation.ArtifactDirectory, Artifacts: invocation.Artifacts,
			RecoverOutputs: invocation.RecoverOutputs, RequireWorkspaceIdentity: invocation.RequireWorkspaceIdentity}
		if task.Action == domain.RunnerTaskActionReworkScript {
			allowed.HumanContext = invocation.HumanContext
		}
		if invocation.VerifiedGitHTTPS {
			if !strings.HasPrefix(task.ID, fixedNativeScriptTaskPrefix) || invocation.GitHTTPUserID <= 0 ||
				!invocation.RequireWorkspaceIdentity || !validFixedNativeGitRepositories(invocation.Repositories) {
				return nil, ErrRunnerTaskUnsupported
			}
			allowed.VerifiedGitHTTPS, allowed.GitHTTPUserID, allowed.Repositories = true, invocation.GitHTTPUserID, invocation.Repositories
		}
		if !reflect.DeepEqual(allowed, *invocation) || len(allowed.OutputFiles) > 64 || len(allowed.Artifacts) > 64 ||
			allowed.ArtifactDirectory != "" && !domain.SafeWorkspaceRelPath(allowed.ArtifactDirectory) ||
			allowed.RequireWorkspaceIdentity && (task.Workspace != "runs/"+task.RunID+"/workspace" || !strings.HasPrefix(task.ID, fixedNativeScriptTaskPrefix)) {
			return nil, ErrRunnerTaskUnsupported
		}
		for _, p := range allowed.OutputFiles {
			if !domain.SafeWorkspaceRelPath(p) {
				return nil, ErrRunnerTaskUnsupported
			}
		}
		for _, artifact := range allowed.Artifacts {
			if !domain.SafeWorkspaceRelPath(artifact.Path) {
				return nil, ErrRunnerTaskUnsupported
			}
		}
	}
	return encodeTaskSnapshot(scyllaTaskInput{
		Command: task.Command, Workspace: task.Workspace, Sandbox: sandbox, Invocation: task.Invocation,
		ProjectCredentialIDs: task.ProjectCredentialIDs, Action: task.Action, ExpectedWorkspaceIdentity: task.ExpectedWorkspaceIdentity,
	})
}

const fixedNativeReworkTaskPrefix = "rt-sc-rework-"

func validNativeAgentTask(task domain.RunnerTask) bool {
	return strings.HasPrefix(task.ID, fixedNativeNextPrefix) && task.MaxAttempts == fixedNativeScriptAttempt &&
		task.WorkBranchMessage == "" && task.IntegrationLabel == "" &&
		task.ExecutionLeaseOwner == "" && task.ExecutionLeaseGeneration == 0 && task.ExecutionNodeAttempt == 0 &&
		domain.ValidRunnerAgentContinuation(task)
}

func validBoundScriptReworkTask(task domain.RunnerTask) bool {
	return task.Action == domain.RunnerTaskActionReworkScript && validExistingWorkspaceTask(task)
}

func validExistingWorkspaceTask(task domain.RunnerTask) bool {
	invocation := task.Invocation
	return (task.Action == domain.RunnerTaskActionReworkScript && strings.HasPrefix(task.ID, fixedNativeReworkTaskPrefix) || task.Action == domain.RunnerTaskActionContinueScript && strings.HasPrefix(task.ID, fixedNativeNextPrefix) && invocation != nil && invocation.HumanContext == "") &&
		validRunnerID(task.RunID) && task.NodeID != "" && task.Workspace == "runs/"+task.RunID+"/workspace" &&
		task.Provider == "terminal" && task.MaxAttempts == 1 && strings.TrimSpace(task.Command) != "" &&
		task.WorkspaceCleanupGeneration == 0 && domain.ValidRunnerWorkspaceIdentity(task.ExpectedWorkspaceIdentity) &&
		len(task.ProjectCredentialIDs) == 0 && invocation != nil && invocation.RunID == task.RunID && invocation.NodeID == task.NodeID &&
		invocation.InvocationID == task.ID && invocation.RequireWorkspaceIdentity && invocation.ReportOutputs &&
		invocation.ArtifactTransfer && !invocation.VerifiedGitHTTPS && len(invocation.Repositories) == 0 &&
		len(invocation.HumanContext) <= fixedNativeApprovalNoteLimit+1024 && utf8.ValidString(invocation.HumanContext) &&
		!strings.ContainsRune(invocation.HumanContext, 0)
}

func normalizeNativeTaskSandbox(sandbox *domain.RunnerSandboxSpec) (*domain.RunnerSandboxSpec, error) {
	if sandbox == nil {
		return nil, ErrRunnerTaskUnsupported
	}
	profile := sandbox.Profile
	if err := domain.ValidateFrozenSandbox(profile); err != nil || !domain.ConversationSandboxDriver(profile.Driver) ||
		strings.TrimSpace(profile.Driver) == domain.SandboxDriverDocker || profile.Privileged || profile.NetworkDisabled || profile.ReadOnlyRootFS ||
		profile.Dockerfile != nil || profile.DockerfileID != "" || sandbox.Dockerfile != nil || !validNativeTaskEnvironment(profile.Environment) {
		return nil, ErrRunnerTaskUnsupported
	}
	if requirements := sandbox.Requirements; requirements != nil {
		if requirements.PrivateHome || requirements.BunFS || requirements.RunnerLoginRelay || len(requirements.CLIStates) != 0 {
			return nil, ErrRunnerTaskUnsupported
		}
		spec := *sandbox
		spec.Requirements = nil
		return &spec, nil
	}
	return sandbox, nil
}

func validRunnerCleanupScope(task domain.RunnerTask) bool {
	_, err := commandAddress(task.RunID)
	return err == nil && validRunnerID(task.RunnerID) && task.Provider == "terminal" &&
		task.Workspace == "runs/"+task.RunID && task.NodeID == "" && task.Command == "" && task.Invocation == nil &&
		validCleanupWorkspaceBinding(task) &&
		len(task.ProjectCredentialIDs) == 0 && len(task.ProjectCredentialEnv) == 0 && task.GitSSHKnownHosts == nil &&
		task.WorkBranchMessage == "" && task.IntegrationLabel == "" &&
		task.ExecutionLeaseOwner == "" && task.ExecutionLeaseGeneration == 0 && task.ExecutionNodeAttempt == 0
}

func validCleanupWorkspaceBinding(task domain.RunnerTask) bool {
	if task.WorkspaceCleanupGeneration != 0 {
		return task.WorkspaceCleanupGeneration > 0 && task.MaxAttempts == fixedRecoverableCleanupAttempts &&
			strings.HasPrefix(task.ID, fixedNativeCleanupTaskPrefix) && domain.ValidRunnerWorkspaceIdentity(task.ExpectedWorkspaceIdentity)
	}
	return task.ExpectedWorkspaceIdentity == "" || task.MaxAttempts == 1 && domain.ValidRunnerWorkspaceIdentity(task.ExpectedWorkspaceIdentity)
}

func (r *RunnerTasksRepo) authorizeFixedRunnerCleanup(ctx context.Context, task domain.RunnerTask) error {
	address, err := commandAddress(task.RunID)
	if err != nil || r.cleanupRuns == nil {
		return ErrRunnerTaskUnsupported
	}
	var command runCommand
	if r.nativeRuns != nil && r.nativeRuns.nativeCleanup {
		command, err = r.nativeRuns.readFixedNativeScriptCommand(ctx, task.RunID)
	} else {
		if task.ExpectedWorkspaceIdentity != "" {
			return ErrRunnerTaskUnsupported
		}
		command, err = r.cleanupRuns.readCommand(ctx, address)
	}
	if errors.Is(err, runstore.ErrRunDispatchNotFound) {
		return errCleanupTaskNotEligible
	}
	if errors.Is(err, ErrRunFamilyOwnsExecution) && r.family != nil {
		return r.authorizeFamilyRunnerCleanup(ctx, task)
	}
	if err != nil {
		return err
	}
	run := command.run
	if !domain.TerminalRunStatus(run.Status) || run.ID != task.RunID ||
		run.ExecutionContext.ExecutionMode != domain.ExecutionModeRunner || !run.ExecutionContext.ExecutionPinned ||
		run.ExecutionContext.ExecutionRunnerID != task.RunnerID {
		return errCleanupTaskNotEligible
	}
	if command.fixedAdmission != nil || task.ExpectedWorkspaceIdentity != "" || strings.HasPrefix(task.ID, fixedNativeCleanupTaskPrefix) {
		cleanup := command.workspaceCleanup
		if command.state != commandActive || cleanup == nil || cleanup.Receipt != nil ||
			task.ID != cleanup.TaskID || task.RunnerID != cleanup.Held.RunnerID ||
			task.ExpectedWorkspaceIdentity != cleanup.WorkspaceIdentity || task.WorkspaceCleanupGeneration != cleanup.RecoveryGeneration ||
			task.MaxAttempts != cleanup.runnerTask().MaxAttempts {
			return errCleanupTaskNotEligible
		}
		return r.authorizeWorkspaceRunner(ctx, task.RunnerID, task.WorkspaceCleanupGeneration != 0)
	}
	return nil
}

var errCleanupTaskNotEligible = errors.Join(ErrRunnerTaskUnsupported, errNativeTaskNotEligible)

func (r *RunnerTasksRepo) authorizeBoundWorkspaceRunner(ctx context.Context, task domain.RunnerTask) error {
	chain := isChainTask(task.ID)
	if !chain && task.Action != domain.RunnerTaskActionReworkScript {
		return r.authorizeWorkspaceRunner(ctx, task.RunnerID, false)
	}
	registration, err := r.registry.readRunner(ctx, task.RunnerID, true)
	if errors.Is(err, runnerstore.ErrNotFound) {
		return errNativeTaskNotEligible
	}
	if err != nil {
		return err
	}
	if registration.state != runnerRegistryActive || !registration.runner().SupportsBoundScriptRework() || chain && !registration.runner().SupportsBoundScriptChain() {
		return errNativeTaskNotEligible
	}
	return nil
}

func (r *RunnerTasksRepo) authorizeWorkspaceRunner(ctx context.Context, runnerID string, recoverable bool) error {
	registration, err := r.registry.readRunner(ctx, runnerID, true)
	if errors.Is(err, runnerstore.ErrNotFound) {
		return errNativeTaskNotEligible
	}
	if err != nil {
		return err
	}
	runner := registration.runner()
	if registration.state != runnerRegistryActive || !runner.SupportsBoundWorkspaceIdentity() ||
		recoverable && !runner.SupportsRecoverableWorkspaceCleanup() {
		return errNativeTaskNotEligible
	}
	return nil
}

func validTaskCredentialBindings(task domain.RunnerTask) bool {
	if len(task.ProjectCredentialIDs) == 0 {
		return true
	}
	if !validRunnerID(task.RunnerID) || !validProjectID(task.RunID) || !validProjectID(task.NodeID) ||
		task.Invocation == nil || task.Invocation.RunID != task.RunID || task.Invocation.NodeID != task.NodeID ||
		projectcredentialstore.BindingIDs(task.ProjectCredentialIDs) != nil {
		return false
	}
	for _, id := range task.ProjectCredentialIDs {
		if !validProjectID(id) {
			return false
		}
	}
	return true
}

func validNativeTaskEnvironment(environment map[string]string) bool {
	names := make(map[string]struct{}, len(environment))
	size := 0
	for key, value := range environment {
		if domain.ValidateNativeRunnerEnvironmentVariable(key) != nil || !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
			return false
		}
		canonical := strings.ToUpper(key)
		if _, duplicate := names[canonical]; duplicate {
			return false
		}
		names[canonical] = struct{}{}
		size += len(key) + len(value) + 2
		if size > taskSnapshotLimit {
			return false
		}
	}
	return true
}

func (r *RunnerTasksRepo) PutRunnerTask(task domain.RunnerTask) error {
	if (task.RequiresExistingWorkspace() || isChainTask(task.ID)) && r.nativeRuns == nil {
		return ErrRunnerTaskUnsupported
	}
	payload, err := encodeTaskInput(task)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	maxAttempts := max(1, task.MaxAttempts)
	for range taskMutationLimit {
		current, err := r.readTask(ctx, task.ID, true)
		if err != nil {
			return err
		}
		if current.version != 0 {
			if current.runner != task.RunnerID || current.run != task.RunID || current.node != task.NodeID ||
				current.maxAttempts != maxAttempts || !bytes.Equal(current.input, payload) {
				return runnertaskstore.ErrTaskConflict
			}
			if current.status == taskPreparing {
				return r.publishTask(ctx, current)
			}
			return nil
		}
		if task.Action == domain.RunnerTaskActionCleanupRun {
			if err := r.authorizeFixedRunnerCleanup(ctx, task); err != nil {
				return err
			}
		} else if r.nativeRuns != nil {
			if err := r.authorizeNativeTaskInput(ctx, task.RunID, task.ID, task.RunnerID, task.NodeID, maxAttempts, payload); err != nil {
				return err
			}
		}
		if isChainTask(task.ID) {
			if err := r.authorizeBoundWorkspaceRunner(ctx, task); err != nil {
				return err
			}
		}
		enabled, err := r.registry.RunnerQueueState(ctx, task.RunnerID)
		if err != nil || !enabled {
			if err == nil {
				err = runnerstore.ErrNotFound
			}
			return err
		}
		now := time.Now().UTC()
		created := task.CreatedAt
		if created.IsZero() {
			created = now
		}
		op, err := gocql.RandomUUID()
		if err != nil {
			return err
		}
		current = scyllaTaskRow{id: task.ID, runner: task.RunnerID, run: task.RunID, node: task.NodeID, provider: task.Provider,
			status: taskPreparing, maxAttempts: maxAttempts, created: created.UnixMilli(), updated: now.UnixMilli(), version: 1,
			operation: op, input: payload}
		if current.created <= 0 {
			return ErrRunnerTaskUnsupported
		}
		confirmed, err := r.stageTask(ctx, current)
		if err != nil {
			return err
		}
		if confirmed {
			return r.publishTask(ctx, current)
		}
	}
	return runnertaskstore.ErrTaskConflict
}

func (r *RunnerTasksRepo) stageTask(ctx context.Context, row scyllaTaskRow) (bool, error) {
	query := `INSERT INTO ` + r.authority + ` (task_id,cursor,runner_id,run_id,node_id,provider,task_status,desired_state,lease_owner,
		attempt,max_attempts,lease_until_ms,created_ms,updated_ms,started_ms,completed_ms,task_version,operation_id,event_cursor,lease_expired,input_payload,result_payload)
		VALUES (?,0,?,?,?,?,?,'','',0,?,0,?,?,0,0,1,?,0,false,?,?) IF NOT EXISTS`
	applied, err := r.cas(ctx, query, row.id, row.runner, row.run, row.node, row.provider, row.status,
		row.maxAttempts, row.created, row.updated, row.operation, row.input, []byte{})
	return r.confirmTaskCAS(ctx, row.id, row.version, row.operation, applied, err)
}

func taskBucket(taskID string) int {
	return int(sha256.Sum256([]byte(taskID))[0]) % taskBucketCount
}

func (r *RunnerTasksRepo) publishTask(ctx context.Context, row scyllaTaskRow) error {
	if err := r.authorizeQueuedNativeTask(ctx, row); err != nil {
		return err
	}
	// Immutable routing hints are durable before queued state is visible.
	// A read of a hint can never authorize an uncommitted or stale task.
	group, writeCtx := errgroup.WithContext(ctx)
	insert := func(table, columns, values string, args ...any) {
		group.Go(func() error {
			query := `INSERT INTO ` + table + ` (` + columns + `) VALUES (` + values + `)`
			return r.query(writeCtx, query, args...).Consistency(gocql.LocalQuorum).Exec()
		})
	}
	insert(r.queue, "runner_id,created_ms,task_id", "?,?,?", row.runner, row.created, row.id)
	insert(r.catalog, "bucket,created_ms,task_id", "?,?,?", taskBucket(row.id), row.created, row.id)
	insert(r.active, "bucket,task_id", "?,?", taskBucket(row.id), row.id)
	if row.run != "" {
		insert(r.byRun, "run_id,created_ms,task_id", "?,?,?", row.run, row.created, row.id)
	}
	if err := group.Wait(); err != nil {
		return err
	}
	enabled, err := r.registry.RunnerQueueState(ctx, row.runner)
	if err != nil {
		return err
	}
	if !enabled {
		if _, err := r.cancelTask(ctx, row.id, row.runner); err != nil {
			return err
		}
		return runnerstore.ErrNotFound
	}
	mutation := row
	mutation.status, mutation.updated = domain.RunnerTaskQueued, time.Now().UnixMilli()
	applied, err := r.updateTask(ctx, mutation, noLeaseCondition, nil)
	if err != nil || applied {
		return err
	}
	current, err := r.readTask(ctx, row.id, false)
	if err != nil {
		return err
	}
	if current.terminal() {
		return r.cleanTaskCandidates(ctx, current)
	}
	if current.status == taskPreparing || current.version == 0 {
		return runnertaskstore.ErrTaskConflict
	}
	return nil
}

func (r *RunnerTasksRepo) authorizeQueuedNativeTask(ctx context.Context, row scyllaTaskRow) error {
	if r.nativeRuns == nil {
		return nil
	}
	if len(row.input) == 0 {
		current, err := r.readTask(ctx, row.id, true)
		if err != nil {
			return err
		}
		if current.version != row.version {
			return runnertaskstore.ErrTaskConflict
		}
		row = current
	}
	task, err := row.task()
	if err != nil {
		return err
	}
	if task.Action == domain.RunnerTaskActionCleanupRun {
		return r.authorizeFixedRunnerCleanup(ctx, task)
	}
	if task.Invocation != nil && task.Invocation.RequireWorkspaceIdentity {
		if err := r.authorizeBoundWorkspaceRunner(ctx, task); err != nil {
			return err
		}
	}
	return r.authorizeNativeTaskInput(ctx, row.run, row.id, row.runner, row.node, row.maxAttempts, row.input)
}

func (r *RunnerTasksRepo) cleanTaskCandidates(ctx context.Context, row scyllaTaskRow) error {
	if !row.terminal() {
		return nil
	}
	queueErr := r.query(ctx, `DELETE FROM `+r.queue+` WHERE runner_id = ? AND created_ms = ? AND task_id = ?`,
		row.runner, row.created, row.id).Consistency(gocql.LocalQuorum).Exec()
	activeErr := r.query(ctx, `DELETE FROM `+r.active+` WHERE bucket = ? AND task_id = ?`, taskBucket(row.id), row.id).
		Consistency(gocql.LocalQuorum).Exec()
	return errors.Join(queueErr, activeErr)
}

type taskCandidate struct {
	id      string
	created int64
}

func (r *RunnerTasksRepo) candidates(ctx context.Context, statement string, args ...any) ([]taskCandidate, error) {
	iter := r.query(ctx, statement, args...).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
	var out []taskCandidate
	var row taskCandidate
	for iter.Scan(&row.created, &row.id) {
		out = append(out, row)
	}
	return out, iter.Close()
}

func (r *RunnerTasksRepo) walkQueueCandidates(ctx context.Context, runnerID string, visit func(taskCandidate) (bool, error)) error {
	const pageSize, maxPages = 64, 64
	var after taskCandidate
	for range maxPages {
		query := `SELECT created_ms,task_id FROM ` + r.queue + ` WHERE runner_id = ?`
		args := []any{runnerID}
		if after.id != "" {
			query += ` AND (created_ms,task_id) > (?,?)`
			args = append(args, after.created, after.id)
		}
		rows, err := r.candidates(ctx, query+` LIMIT ?`, append(args, pageSize)...)
		if err != nil {
			return err
		}
		for _, row := range rows {
			stop, err := visit(row)
			if stop || err != nil {
				return err
			}
			after = row
		}
		if len(rows) < pageSize {
			return nil
		}
	}
	return errors.New("ScyllaDB Runner queue scan reached its candidate bound")
}
