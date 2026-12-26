package engine

import (
	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"
)

func (e *Engine) RunWorkspace(runID string) string {
	if e.sandboxes == nil {
		return ""
	}
	if run, ok := e.runLifecycle.RunState(runID); ok {
		return e.sandboxes.RunWorkspace(workspaceRunID(run))
	}
	return e.sandboxes.RunWorkspace(runID)
}

// WorkspaceRunID returns the run whose workspace directory run works in; a
// child LOOP shares the checkout of the run that started its LOOP chain.
func WorkspaceRunID(run domain.Run) string {
	return workspaceRunID(run)
}

// RunWorkspaceFacts returns the workspace facts last reported by the run's
// execution machine; ok is false when the engine has none and must inspect
// RunWorkspace itself.
func (e *Engine) RunWorkspaceFacts(runID string) (domain.RunnerWorkspaceFacts, bool) {
	e.runEnvMu.Lock()
	defer e.runEnvMu.Unlock()
	facts, ok := e.workspaceFacts[runID]
	return facts, ok
}

func (e *Engine) recordWorkspaceFacts(runID string, outputs *domain.RunnerTaskOutputs) {
	if outputs == nil || outputs.Facts == nil {
		return
	}
	e.runEnvMu.Lock()
	e.workspaceFacts[runID] = *outputs.Facts
	e.runEnvMu.Unlock()
}

func (e *Engine) QueuePreviewArchive(run domain.Run, spec domain.RunnerPreviewArchiveSpec) error {
	return e.queueRunnerPreviewArchive(run, spec)
}

func (e *Engine) CancelPreviewArchive(runID string) {
	tasks, err := e.runnerTaskStore.ActiveRunnerTasksForRun(runID)
	if err != nil {
		log.Printf("list preview archive tasks %s: %v", runID, err)
		return
	}
	now := time.Now().UTC()
	for _, task := range tasks {
		if task.Action != domain.RunnerTaskActionArchivePreview {
			continue
		}
		if err := e.runnerTaskStore.CancelRunnerTask(task.ID, now); err != nil {
			log.Printf("cancel preview archive %s: %v", task.ID, err)
			continue
		}
		e.NotifyRunnerTaskChanged(task.ID)
		if updated, ok := e.runnerTaskStore.RunnerTask(task.ID); ok {
			e.notifyRunnerControl(updated.LeaseOwner, updated.ID, updated.DesiredState)
		}
	}
}

func (e *Engine) ReleaseWorkspace(runID string) {
	e.cleanupRunWorkspace(runID)
}

func (e *Engine) sandboxSweep(ctx context.Context) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	e.maintainSandboxes(ctx, ticker.C)
}

func (e *Engine) maintainSandboxes(ctx context.Context, ticks <-chan time.Time) {
	defer e.checkpointTransfers.Close()
	// Finish the startup scan before the periodic loop can run another.
	e.reclaimSandboxes(ctx)
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			if ctx.Err() != nil {
				return
			}
			e.checkpointTransfers.Sweep(time.Now())
			if e.preview != nil {
				e.recoverBuiltPreviewArchives()
				e.recoverMissingPreviewFinalizers()
				e.preview.Reconcile()
			}
			e.reconcileTerminalWorkspaceCleanupContext(ctx)
			e.reclaimSandboxes(ctx)
		}
	}
}

func (e *Engine) reconcileTerminalWorkspaceCleanup() {
	e.reconcileTerminalWorkspaceCleanupContext(context.Background())
}

func (e *Engine) reconcileTerminalWorkspaceCleanupContext(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	now := time.Now().UTC()
	seen := map[string]bool{}
	visit := func(run domain.Run) {
		if ctx.Err() != nil || seen[run.ID] {
			return
		}
		seen[run.ID] = true
		if run.WorkspaceCleanedAt.IsZero() {
			var err error
			run, err = e.runLifecycle.RunWithNodes(run.ID)
			if err != nil || run.ID == "" {
				return
			}
		}
		e.cleanupWorkspaceContext(ctx, run, now)
	}
	for _, run := range e.workspaces().TerminalWorkspaceCleanupRuns() {
		visit(run)
	}
	for _, id := range e.workspaces().CheckpointWorkspaceRunIDs() {
		visit(domain.Run{ID: id})
	}
	for _, run := range e.workspaces().IdleReclaimableSOPRuns(now.Add(-ConversationWorkspaceIdleTTL)) {
		visit(run)
	}
	for _, run := range e.workspaces().CleanedSOPRunsHoldingAdmission() {
		visit(run)
	}
}

// recoverBuiltPreviewArchives covers a finished preview build that never
// wrote a preview row: the run is still waiting on a later gate, or the
// process restarted before the archive was queued. It runs before the
// succeeded-run sweep so a runner workspace is not judged from the empty
// control-plane checkout and then skipped.
func (e *Engine) recoverBuiltPreviewArchives() {
	if e.preview == nil {
		return
	}
	candidates, err := e.preview.RunsAwaitingBuiltPreview()
	if err != nil {
		log.Printf("recover built previews: %v", err)
		return
	}
	for _, runID := range candidates {
		run, ok := e.runLifecycle.RunState(runID)
		if !ok || !run.WorkflowSnapshot.Preview.Static() || !run.WorkspaceCleanedAt.IsZero() {
			continue
		}
		if _, ok := e.preview.PreviewByRun(run.ID); ok {
			continue
		}
		_ = e.preview.ArchiveBuiltPreview(run)
	}
}

// recoverMissingPreviewFinalizers covers the crash window after a run is
// persisted as succeeded but before BeginFinalization wrote the preview row
// and cleanup hold. Sweep must run this before terminal workspace cleanup.
func (e *Engine) recoverMissingPreviewFinalizers() {
	if e.preview == nil {
		return
	}
	for _, run := range e.workspaces().TerminalWorkspaceCleanupRuns() {
		if run.Status != "succeeded" || !run.WorkspaceCleanedAt.IsZero() {
			continue
		}
		if !run.WorkflowSnapshot.Preview.Static() {
			continue
		}
		if _, ok := e.preview.PreviewByRun(run.ID); ok {
			continue
		}
		_ = e.preview.BeginFinalization(run)
	}
}

func (e *Engine) cleanupRunWorkspace(runID string) {
	run, ok := e.runLifecycle.RunState(runID)
	if !ok {
		return
	}
	e.cleanupWorkspace(run, time.Now().UTC())
}

func (e *Engine) cleanupWorkspace(run domain.Run, now time.Time) {
	e.cleanupWorkspaceContext(context.Background(), run, now)
}

func (e *Engine) cleanupWorkspaceContext(ctx context.Context, run domain.Run, now time.Time) {
	if ctx.Err() != nil || run.Status == "running" || run.Status == "queued" || e.fixedRunnerRuntime && !domain.TerminalRunStatus(run.Status) {
		return
	}
	if e.repo != nil && !e.repo.RunsRepo.ScyllaMySQLRuntimeRunWritable(run.ID) {
		return
	}
	runnerID := e.defaultExecutionRunner(run)
	if !run.WorkspaceCleanedAt.IsZero() {
		// A checkpoint claim marks the workspace before its files are removed.
		// Only its lease holder may release the slot while cleanup is in flight.
		if meta, ok := e.workspaces().WorkspaceCheckpoint(run.ID); ok && meta.LeaseUntil != nil && meta.LeaseUntil.After(now) {
			return
		}
		if runnerID != "" {
			task, exists := e.runnerTaskStore.RunnerTask("rt-cleanup-" + safeRunnerPath(run.ID))
			_, runnerExists := e.executionRunnerDirectory().Runner(runnerID)
			// Deregistration removes the workspace itself. A registered Runner
			// with a missing or failed cleanup task needs another cleanup pass.
			if !exists && runnerExists || task.Status == domain.RunnerTaskFailed || task.Status == domain.RunnerTaskCanceled {
				if err := e.workspaces().ResetSettledRunWorkspaceCleanup(run.ID, run.WorkspaceCleanedAt, now); err != nil {
					log.Printf("reset failed Runner workspace cleanup %s: %v", run.ID, err)
				}
				return
			}
		}
		e.releaseCleanedRunAdmission(run, "")
		return
	}
	if borrowsConversationWorkspace(run) && sharesWorkspace(run) && idleSOPStatus(run) {
		if run.AdmissionState == "released" || run.AdmissionState == "unstarted" ||
			now.Before(run.UpdatedAt.Add(ConversationWorkspaceIdleTTL)) || now.Before(run.WorkspaceCleanupNotBefore) || !e.sopWorkspaceTreeIdle(run) {
			return
		}
		released, err := e.releaseIdleBorrowedAdmission(run.ID, run.Revision, now)
		if err != nil {
			log.Printf("release borrowed LOOP admission %s: %v", run.ID, err)
		} else if released {
			e.publish(run.ID)
			e.wakeRunClaimLoop()
		}
		return
	}
	var managed, checkpointClaimed bool
	var releaseCheckpoint func()
	var checkpointErr error
	if !e.fixedRunnerRuntime {
		managed, checkpointClaimed, releaseCheckpoint, checkpointErr = e.claimIdleConversationWorkspace(ctx, run, now)
	}
	if releaseCheckpoint != nil {
		defer releaseCheckpoint()
	}
	if checkpointErr != nil {
		log.Printf("preserve workspace %s: %v", run.ID, checkpointErr)
		return
	}
	if managed && !checkpointClaimed {
		return
	}
	claimed, err := checkpointClaimed, error(nil)
	if !managed {
		claimed, err = e.workspaces().ClaimRunWorkspaceCleanup(run.ID, now)
	}
	if err != nil {
		log.Printf("claim workspace cleanup %s: %v", run.ID, err)
		return
	}
	if !claimed {
		return
	}
	reset := func(cleanupErr error) {
		log.Printf("cleanup workspace %s: %v", run.ID, cleanupErr)
		var resetErr error
		if _, checked := e.workspaces().(runstore.WorkspaceResourceReader); checked {
			resetErr = e.workspaces().ResetSettledRunWorkspaceCleanup(run.ID, now, time.Now().UTC())
		} else {
			resetErr = e.workspaces().ResetRunWorkspaceCleanup(run.ID)
		}
		if resetErr != nil {
			log.Printf("reset workspace cleanup %s: %v", run.ID, resetErr)
		}
	}
	if runnerID == "" && !sharesWorkspace(run) && e.foreignWorkspaceBind(run) {
		if !checkpointClaimed {
			reset(fmt.Errorf("workspace belongs to %s:%s", run.WorkspaceHost, run.WorkspaceRoot))
			return
		}
		meta, _ := e.workspaces().WorkspaceCheckpoint(run.ID)
		reclaimCtx, stop := context.WithTimeout(ctx, 30*time.Second)
		defer stop()
		response, err := e.requestWorkspaceCheckpoint(reclaimCtx, run, domain.RunnerWorkspaceRequest{RunID: run.ID, Operation: domain.RunnerWorkspaceOperationReclaim, CheckpointLease: meta.LeaseToken})
		if err == nil {
			err = workspaceCheckpointResponseError(response)
		}
		if err != nil {
			reset(err)
			return
		}
	} else {
		if err := e.reclaimLocalRunWorkspace(ctx, run.ID); err != nil {
			reset(err)
			return
		}
		if runnerID != "" {
			if err := e.queueRunnerRunCleanup(run); err != nil {
				reset(err)
				return
			}
		}
	}
	message := ""
	if idleSOPStatus(run) {
		message = "工作区已空闲超过 1 小时，已归档回收并释放运行名额"
	}
	e.releaseCleanedRunAdmission(run, message)
	log.Printf("cleaned workspace %s", run.ID)
}

func (e *Engine) reclaimLocalRunWorkspace(ctx context.Context, runID string) error {
	if err := e.releaseRunEnvironmentContext(ctx, runID, true); err != nil {
		return err
	}
	if e.sandboxes == nil {
		return nil
	}
	// The sandbox manager skips directories still locked by another process.
	// A skipped directory has not finished reclamation yet.
	if _, err := os.Lstat(e.sandboxes.RunWorkspace(runID)); !os.IsNotExist(err) {
		if err != nil {
			return err
		}
		return runstore.ErrWorkspaceInUse
	}
	return nil
}

func (e *Engine) releaseCleanedRunAdmission(run domain.Run, message string) {
	if run.IsWorkspace() || run.WorkflowID == domain.FreeCollaborationWorkflowID || run.ExecutionContext.ParentRunID != "" ||
		run.AdmissionState == "released" || run.AdmissionState == "unstarted" {
		return
	}
	released, err := e.releaseCleanedAdmission(run.ID, message)
	if err != nil {
		log.Printf("release cleaned run admission %s: %v", run.ID, err)
	} else if released {
		e.publish(run.ID)
		e.wakeRunClaimLoop()
	}
}

func (e *Engine) liveSandboxRunIDs() []string {
	return e.includeManagedSandboxIDs(e.workspaces().LiveSandboxRunIDs())
}

func (e *Engine) includeManagedSandboxIDs(ids []string) []string {
	seen := map[string]bool{}
	for _, id := range ids {
		seen[id] = true
	}
	// A not-yet-reclaimed managed workspace, including one with a failed save,
	// stays protected from the lower-level orphan directory/container sweeps.
	if e.repo != nil {
		for _, session := range e.repo.ListSharedAssistantSessions() {
			if seen[session.RunID] {
				continue
			}
			if run, ok := e.runLifecycle.RunState(session.RunID); ok && run.WorkspaceCleanedAt.IsZero() {
				ids = append(ids, run.ID)
				seen[run.ID] = true
			}
		}
	}
	for _, id := range e.workspaces().CheckpointWorkspaceRunIDs() {
		if !seen[id] {
			if run, ok := e.runLifecycle.RunState(id); ok && run.WorkspaceCleanedAt.IsZero() {
				ids = append(ids, id)
				seen[id] = true
			}
		}
	}
	return ids
}

// SupersedeIssueRuns releases the sandbox containers of an issue's earlier
// settled runs once a new dispatch has replaced them.
//
// Re-dispatching from scratch is not a retry: it allocates a new run ID and a
// new container, and never touches the old one. The old run stays failed, and
// failed runs deliberately keep their workspace so they can be retried — which
// also kept their container alive indefinitely, each holding a writable layer
// that had grown to gigabytes. The workspace is left in place so the previous
// attempt can still be inspected; only the container is reclaimable.
func (e *Engine) SupersedeIssueRuns(issueID, keepRunID string) {
	runs, ok := e.runLifecycle.(interface {
		SupersededIssueRunIDs(issueID, keepRunID string) []string
	})
	if !ok || !e.executes() {
		return
	}
	kept, keptFound := e.runLifecycle.RunState(keepRunID)
	for _, runID := range runs.SupersededIssueRunIDs(issueID, keepRunID) {
		run, ok := e.runLifecycle.RunState(runID)
		if !ok || e.foreignWorkspaceBind(run) {
			continue
		}
		// Another LOOP of the same issue does not replace this run; it may still be retried.
		if keptFound && run.WorkflowID != kept.WorkflowID {
			continue
		}
		if err := e.releaseRunEnvironment(runID, false); err != nil {
			log.Printf("supersede run sandbox %s: %v", runID, err)
		}
		e.sandboxes.DiscardRunContainer(context.Background(), runID)
	}
}

func (e *Engine) destroySandbox(runID string) {
	if err := e.releaseRunEnvironment(runID, true); err != nil {
		log.Printf("destroy sandbox %s: %v", runID, err)
	}
}

// DeleteRun removes a settled run only after its local execution environment
// has been destroyed and any runner-owned workspace cleanup has been durably
// queued. Failed runs normally keep their workspace for retry; an explicit
// delete must therefore clean both hosts.
func (e *Engine) DeleteRun(runID string) error {
	run, err := e.runLifecycle.RunWithNodes(runID)
	if err != nil {
		return err
	}
	if run.ID == "" {
		return fmt.Errorf("run not found")
	}
	if run.Status == "running" || run.Status == "waiting" || run.Status == "queued" {
		return fmt.Errorf("run %s is %s: cancel it before deleting", runID, run.Status)
	}
	if run.HasActiveNode() {
		return fmt.Errorf("运行 %s 仍有未结束的节点，请先停止后再删除", runID)
	}
	if run.IsWorkspace() {
		inUse, err := e.workspaces().HasWorkspaceSOPRuns(run.ID)
		if err != nil {
			return err
		}
		if inUse {
			return fmt.Errorf("工作区仍有关联的 LOOP 运行：%w", runstore.ErrWorkspaceInUse)
		}
	}
	token, err := e.beginWorkspaceUseAfterCleanup(context.Background(), runID)
	if err != nil {
		return err
	}
	defer func() { _ = e.workspaces().FinishWorkspaceUse(runID, token, time.Now().UTC(), nil, "") }()
	// Terminal cleanup can release admission and advance the revision while
	// deletion waits on its workspace lease. Claim against the fresh state.
	run, err = e.runLifecycle.RunWithNodes(runID)
	if err != nil {
		return err
	}
	if run.ID == "" {
		return fmt.Errorf("run not found")
	}
	if run.HasActiveNode() {
		return fmt.Errorf("运行 %s 仍有未结束的节点，请先停止后再删除", runID)
	}
	if e.WorkspaceActive != nil && e.WorkspaceActive(run) || e.conversationGenerationRunning(run) {
		return fmt.Errorf("工作区仍在使用，请先停止")
	}
	if err := e.workspaces().ClaimWorkspaceDeletion(runID, token, run.Revision, time.Now().UTC()); err != nil {
		return err
	}
	// Preserve the terminal outcome on the durable Task before removing the
	// Run. Otherwise a later task sync can only see a dangling RunID and has no
	// way to distinguish a deleted success/failure from a deleted cancellation.
	if err := e.settleDeletedRunTasks(run); err != nil {
		return err
	}
	if e.preview != nil {
		if err := e.preview.DeleteForRun(runID); err != nil {
			return fmt.Errorf("delete run preview: %w", err)
		}
	}
	if err := e.queueRunnerRunCleanup(run); err != nil {
		return fmt.Errorf("queue runner workspace cleanup: %w", err)
	}
	if err := e.releaseRunEnvironment(runID, true); err != nil {
		return fmt.Errorf("destroy run sandbox: %w", err)
	}
	if err := e.runLifecycle.DeleteRun(runID); err != nil {
		return err
	}
	if run.AdmissionState == "held" && run.ExecutionContext.ParentRunID == "" && !run.IsWorkspace() {
		e.PromoteQueuedRunsAsync()
	}
	return nil
}

func (e *Engine) settleDeletedRunTasks(run domain.Run) error {
	if e.repo == nil {
		return nil
	}
	status := map[string]string{"succeeded": "completed", "failed": "failed", "cancelled": "cancelled"}[run.Status]
	if status == "" {
		return nil
	}
	contextTaskID := strings.TrimSpace(run.ExecutionContext.TaskID)
	for _, task := range e.repo.Tasks() {
		if task.RunID != run.ID && (contextTaskID == "" || task.ID != contextTaskID) {
			continue
		}
		if task.Status == status {
			continue
		}
		if err := e.repo.UpdateTaskStatus(task, status); err != nil {
			return fmt.Errorf("settle task %s before deleting run %s: %w", task.ID, run.ID, err)
		}
	}
	return nil
}

func (e *Engine) reclaimSandboxes(ctx context.Context) {
	if ctx.Err() != nil || e.sandboxes == nil {
		return
	}
	var live []string
	var keep []domain.DockerfileDefinition
	if resources, ok := e.workspaces().(runstore.WorkspaceResourceReader); ok {
		var err error
		live, keep, err = resources.LiveWorkspaceResources(ctx)
		if err != nil {
			log.Printf("read live sandbox workspaces: %v", err)
			return
		}
		live = e.includeManagedSandboxIDs(live)
		if err := resources.SweepWorkspaceArchives(ctx); err != nil {
			log.Printf("reclaim retired workspace archives: %v", err)
		}
	} else {
		live = e.liveSandboxRunIDs()
		keep = e.workspaces().LiveSandboxDockerfiles()
	}
	if ctx.Err() != nil {
		return
	}
	n, err := e.sandboxes.ReclaimExceptContext(ctx, live)
	if err != nil {
		log.Printf("reclaim sandboxes: %v", err)
	} else if n > 0 {
		log.Printf("reclaimed %d finished sandbox workspace(s)", n)
	}
	if ctx.Err() != nil || e.fixedRunnerRuntime {
		return
	}
	// Containers outlive the directory sweep above: a run whose workspace was
	// already reclaimed, or one deleted outright, still has a container holding
	// gigabytes of writable layer that only an explicit docker rm can release.
	containers, err := e.sandboxes.ReclaimDockerSandboxes(ctx, live)
	if err != nil {
		log.Printf("reclaim docker sandboxes: %v", err)
		return
	}
	if containers > 0 {
		log.Printf("reclaimed %d finished sandbox container(s)", containers)
	}
	if idle := e.discardIdleRunContainers(ctx, time.Now().UTC()); idle > 0 {
		log.Printf("discarded %d idle failed/waiting sandbox container(s)", idle)
	}
	if ctx.Err() != nil {
		return
	}
	for _, profile := range e.repo.Sandboxes() {
		if spec := domain.RunnerSandbox(profile); spec.Dockerfile != nil {
			keep = append(keep, *spec.Dockerfile)
		}
	}
	images, err := e.sandboxes.ReclaimCachedDockerImages(ctx, keep)
	if err != nil {
		log.Printf("reclaim cached docker images: %v", err)
		return
	}
	if images > 0 {
		log.Printf("reclaimed %d unused docker image cache tag(s)", images)
	}
}

// Failed and waiting runs keep their workspace for a retry or a human
// decision, so the live set never releases them. Their containers only sit on
// `sleep infinity` holding memory and a writable layer; after these idle
// periods the container goes and the workspace stays. The next retry, approval
// or resume acquires the environment again, which recreates the container and
// reruns environment installation.
const (
	idleFailedRunContainerTTL  = 30 * time.Minute
	idleWaitingRunContainerTTL = 2 * time.Hour
)

func (e *Engine) discardIdleRunContainers(ctx context.Context, now time.Time) int {
	if ctx.Err() != nil || !e.executes() || e.sandboxes == nil {
		return 0
	}
	candidates := e.workspaces().IdleSandboxRunIDs(now.Add(-idleFailedRunContainerTTL), now.Add(-idleWaitingRunContainerTTL))
	if len(candidates) == 0 {
		return 0
	}
	discarded := map[string]struct{}{}
	// An in-process handle holds the workspace flock, which the docker scan
	// below treats as busy, so those runs are released first.
	for _, runID := range candidates {
		e.runEnvMu.Lock()
		_, held := e.runEnvs[runID]
		e.runEnvMu.Unlock()
		if held && e.discardIdleRunContainer(ctx, runID, now) {
			discarded[runID] = struct{}{}
		}
	}
	withContainer, err := e.sandboxes.RunsWithIdleDockerSandbox(ctx, candidates)
	if err != nil {
		log.Printf("list idle run sandboxes: %v", err)
	}
	for _, runID := range withContainer {
		if _, done := discarded[runID]; done {
			continue
		}
		if e.discardIdleRunContainer(ctx, runID, now) {
			discarded[runID] = struct{}{}
		}
	}
	return len(discarded)
}

// discardIdleRunContainer re-reads the run under stateMu, the lock Retry and
// Approve take before they flip a run back to running.
// discardLocalSandbox removes this host's sandbox container after the run
// moves to a pool runner. The workspace stays for inspection.
func (e *Engine) discardLocalSandbox(runID string) {
	if err := e.releaseRunEnvironment(runID, false); err != nil {
		log.Printf("release local sandbox %s after pool bind: %v", runID, err)
	}
	if e.sandboxes != nil {
		e.sandboxes.DiscardRunContainer(context.Background(), runID)
	}
}

func (e *Engine) discardIdleRunContainer(ctx context.Context, runID string, now time.Time) bool {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	if ctx.Err() != nil {
		return false
	}
	run, ok := e.runLifecycle.RunState(runID)
	// Keep preview's local-container reclamation for runs moved to a runner,
	// while preserving active workspace operations and the new idle deadline.
	if meta, managed := e.workspaces().WorkspaceCheckpoint(runID); managed && (meta.Error != "" || meta.LeaseUntil != nil && meta.LeaseUntil.After(now) || meta.FollowUp && now.Before(meta.LastUsedAt.Add(ConversationWorkspaceIdleTTL))) {
		return false
	}
	if e.WorkspaceActive != nil && e.WorkspaceActive(run) {
		return false
	}
	if !ok || !runContainerIdle(run, now) || e.foreignWorkspaceBind(run) {
		return false
	}
	if err := e.releaseRunEnvironmentContext(ctx, runID, false); err != nil {
		log.Printf("release idle run sandbox %s: %v", runID, err)
	}
	e.sandboxes.DiscardRunContainer(ctx, runID)
	return true
}

func runContainerIdle(run domain.Run, now time.Time) bool {
	if !run.WorkspaceCleanedAt.IsZero() {
		return false
	}
	switch run.Status {
	case "failed":
		if run.UpdatedAt.After(now.Add(-idleFailedRunContainerTTL)) {
			return false
		}
	case "waiting":
		if run.UpdatedAt.After(now.Add(-idleWaitingRunContainerTTL)) {
			return false
		}
	default:
		return false
	}
	for _, node := range run.Nodes {
		if node != nil && (node.Status == "running" || node.Status == "pending_input") {
			return false
		}
	}
	return true
}

// settleOrphan marks an unowned run and its in-flight nodes as failed.
// updateRun already serialises on stateMu and publishes the new snapshot.
func (e *Engine) settleOrphan(runID, reason string) {
	e.stopRunScheduler(runID)
	status := orphanSettleStatus(reason)
	e.updateRun(runID, func(r *domain.Run) {
		now := time.Now().UTC()
		for _, nr := range r.Nodes {
			if nr.Status == "running" || nr.Status == "pending_input" || (status == "cancelled" && nr.Status == "waiting_approval") {
				if status == "cancelled" {
					nr.Status, nr.Error, nr.FinishedAt = "cancelled", "", now
					nr.Activity = "已由用户取消"
				} else {
					nr.Status, nr.Error, nr.FinishedAt = "failed", reason, now
				}
			}
		}
		r.Status = status
		e.event(r, "", "run."+status, reason)
	})
	if status == "cancelled" {
		e.cleanupRunWorkspace(runID)
	}
}

func isLiveStatus(status string) bool {
	return status == "running" || status == "waiting"
}
