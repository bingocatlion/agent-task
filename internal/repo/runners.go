package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	"gorm.io/gorm"
)

// CLI Runner connection store (cli-connect.md). Task state is always
// durable: a runner disconnect only affects delivery, never the task itself.

var (
	ErrRunnerTaskNotClaimable = errors.New("runner task is not claimable")
	ErrRunnerTaskLeaseLost    = runnertaskstore.ErrLeaseLost
	ErrRunnerNotFound         = runnerstore.ErrNotFound
)

var _ runnerstore.Registry = (*RunnersRepo)(nil)
var _ runnerstore.OwnedRunLimitWriter = (*RunnersRepo)(nil)

type runnerTaskPayload struct {
	Prompt            string                           `json:"prompt"`
	Workspace         string                           `json:"workspace,omitempty"`
	Args              []string                         `json:"args,omitempty"`
	ExitCode          *int                             `json:"exitCode,omitempty"`
	Result            string                           `json:"result,omitempty"`
	Error             string                           `json:"error,omitempty"`
	StartedAt         *runnerTaskTime                  `json:"startedAt,omitempty"`
	CompletedAt       *runnerTaskTime                  `json:"completedAt,omitempty"`
	RunID             string                           `json:"runId,omitempty"`
	NodeID            string                           `json:"nodeId,omitempty"`
	Invocation        *domain.RunnerInvocation         `json:"invocation,omitempty"`
	Sandbox           *domain.RunnerSandboxSpec        `json:"sandbox,omitempty"`
	Command           string                           `json:"command,omitempty"`
	Action            string                           `json:"action,omitempty"`
	PreviewArchive    *domain.RunnerPreviewArchiveSpec `json:"previewArchive,omitempty"`
	WorkBranchMessage string                           `json:"workBranchMessage,omitempty"`
	IntegrationLabel  string                           `json:"integrationLabel,omitempty"`
	// Artifacts holds artifact content uploaded by the runner at completion
	// (name → file content) so the engine can write them into the run
	// workspace and reuse the existing verification/handoff pipeline.
	Artifacts map[string]string         `json:"artifacts,omitempty"`
	Outputs   *domain.RunnerTaskOutputs `json:"outputs,omitempty"`

	ProjectCredentialIDs       []string                     `json:"projectCredentialIds,omitempty"`
	ExpectedWorkspaceIdentity  string                       `json:"expectedWorkspaceIdentity,omitempty"`
	WorkspaceCleanupGeneration int                          `json:"workspaceCleanupGeneration,omitempty"`
	NativeFamilyFence          *nativeFamilyRunnerTaskFence `json:"sqlNativeFamilyFence,omitempty"`
}

// runnerTaskTime decodes timestamps written by both write paths: Go struct
// marshaling (RFC3339) and the legacy MySQL JSON_SET DATETIME format
// ("2006-01-02 15:04:05.999999"). An unparseable value must never discard
// the whole payload, so parse failures resolve to the zero time.
type runnerTaskTime struct{ time.Time }

func (t *runnerTaskTime) UnmarshalJSON(raw []byte) error {
	s := strings.Trim(strings.TrimSpace(string(raw)), `"`)
	if s == "" || s == "null" {
		return nil
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05.999999", "2006-01-02T15:04:05.999999"} {
		if parsed, err := time.Parse(layout, s); err == nil {
			t.Time = parsed.UTC()
			return nil
		}
	}
	return nil
}

func (t runnerTaskTime) MarshalJSON() ([]byte, error) {
	return json.Marshal(t.Time.UTC().Format(time.RFC3339Nano))
}

func newRunnerTaskTime(v *time.Time) *runnerTaskTime {
	if v == nil {
		return nil
	}
	return &runnerTaskTime{Time: *v}
}

// toTime collapses a payload timestamp back into a plain pointer, returning
// nil for zero times so JSON output omits them.
func (t *runnerTaskTime) toTime() *time.Time {
	if t == nil || t.Time.IsZero() {
		return nil
	}
	value := t.Time
	return &value
}

func runnerTaskFromRow(row runnerTaskRow) domain.RunnerTask {
	t := domain.RunnerTask{
		ID: row.ID, RunnerID: row.RunnerID, Provider: row.Provider, Status: row.Status,
		LeaseOwner: row.LeaseOwner, DesiredState: row.DesiredState,
		Attempt: row.Attempt, MaxAttempts: row.MaxAttempts,
		CreatedAt: time.Time{}, UpdatedAt: time.Time{},
	}
	if row.LeaseUntil != nil {
		until := *row.LeaseUntil
		t.LeaseUntil = &until
	}
	if row.Created != nil {
		t.CreatedAt = *row.Created
	}
	if row.Updated != nil {
		t.UpdatedAt = *row.Updated
	}
	var p runnerTaskPayload
	if json.Unmarshal(row.Payload, &p) == nil {
		t.Prompt = p.Prompt
		t.Workspace = p.Workspace
		t.Args = p.Args
		t.ExitCode = p.ExitCode
		t.Result = p.Result
		t.Error = p.Error
		t.StartedAt = p.StartedAt.toTime()
		t.CompletedAt = p.CompletedAt.toTime()
		t.RunID = p.RunID
		t.NodeID = p.NodeID
		t.ProjectCredentialIDs = p.ProjectCredentialIDs
		t.ExpectedWorkspaceIdentity = p.ExpectedWorkspaceIdentity
		t.WorkspaceCleanupGeneration = p.WorkspaceCleanupGeneration
		t.Invocation = p.Invocation
		t.Sandbox = p.Sandbox
		t.Command = p.Command
		t.Action = p.Action
		t.PreviewArchive = p.PreviewArchive
		t.WorkBranchMessage = p.WorkBranchMessage
		t.IntegrationLabel = p.IntegrationLabel
		t.Artifacts = p.Artifacts
		t.Outputs = p.Outputs
		if p.NativeFamilyFence != nil {
			t.ExecutionLeaseOwner = p.NativeFamilyFence.Owner
			t.ExecutionLeaseGeneration = p.NativeFamilyFence.Generation
			t.ExecutionNodeAttempt = p.NativeFamilyFence.NodeAttempt
		}
	}
	return t
}

func runnerTaskPayloadBytes(v domain.RunnerTask) []byte {
	if v.Invocation != nil && (len(v.Invocation.GitSSHKeys) > 0 || v.Invocation.GitHTTPCredentials != nil) {
		invocation := *v.Invocation
		invocation.GitSSHKeys = nil
		invocation.GitHTTPCredentials = nil
		v.Invocation = &invocation
	}
	var fence *nativeFamilyRunnerTaskFence
	if v.ExecutionLeaseOwner != "" {
		fence = &nativeFamilyRunnerTaskFence{Owner: v.ExecutionLeaseOwner, Generation: v.ExecutionLeaseGeneration, NodeAttempt: v.ExecutionNodeAttempt}
	}
	return mustJSON(runnerTaskPayload{
		Prompt: v.Prompt, Workspace: v.Workspace, Args: v.Args, ExitCode: v.ExitCode,
		Result: v.Result, Error: v.Error, StartedAt: newRunnerTaskTime(v.StartedAt),
		CompletedAt: newRunnerTaskTime(v.CompletedAt), RunID: v.RunID, NodeID: v.NodeID,
		Invocation: v.Invocation, Sandbox: v.Sandbox, Command: v.Command, Action: v.Action,
		PreviewArchive: v.PreviewArchive, WorkBranchMessage: v.WorkBranchMessage, Artifacts: v.Artifacts,
		Outputs: v.Outputs, IntegrationLabel: v.IntegrationLabel,
		ProjectCredentialIDs: v.ProjectCredentialIDs, ExpectedWorkspaceIdentity: v.ExpectedWorkspaceIdentity,
		WorkspaceCleanupGeneration: v.WorkspaceCleanupGeneration,
		NativeFamilyFence:          fence,
	})
}

func runnerTaskRowValues(v domain.RunnerTask) map[string]any {
	return map[string]any{
		"id": v.ID, "runner_id": v.RunnerID, "provider": v.Provider, "status": v.Status,
		"lease_owner": v.LeaseOwner, "lease_until": v.LeaseUntil, "desired_state": v.DesiredState,
		"attempt": v.Attempt, "max_attempts": v.MaxAttempts, "payload": runnerTaskPayloadBytes(v),
		"created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
	}
}

func takeRunnerTask(db *gorm.DB, id string) (runnerTaskRow, bool) {
	var row runnerTaskRow
	if err := db.Where("id = ?", id).Take(&row).Error; err != nil {
		return runnerTaskRow{}, false
	}
	return row, true
}

// ---------- Runner registry ----------

// PutRunner upserts the row as given. It does not reset sharing, account
// settings or default-runner preferences, so it must not move a machine to
// another owner. Registration goes through RegisterRunner, which only renews
// a row within its current owner scope.
func (r *RunnersRepo) PutRunner(v domain.Runner) error {
	values, err := runnerWriteValues(v)
	if err != nil {
		return err
	}
	updateCols := slices.Sorted(maps.Keys(values))
	if v.OwnerUserID > 0 {
		values["run_limit"] = domain.DefaultRunnerRunLimit
	}
	return upsertColumns(r.DB, "runners", values, updateCols)
}

// RegisterRunner creates a new machine or renews a session in its existing
// owner scope. A renewal cannot replace a row that changed after the lookup.
func (r *RunnersRepo) RegisterRunner(v domain.Runner, renew bool) error {
	values, err := runnerWriteValues(v)
	if err != nil {
		return err
	}
	if !renew {
		if v.OwnerUserID > 0 {
			values["run_limit"] = domain.DefaultRunnerRunLimit
		}
		return r.DB.Table("runners").Create(values).Error
	}
	q := r.DB.Model(&runnerRow{}).Where("id = ?", v.ID)
	if v.OwnerUserID > 0 {
		q = q.Where("owner_user_id = ?", v.OwnerUserID)
	} else {
		q = q.Where("(owner_user_id IS NULL OR owner_user_id = 0)")
	}
	delete(values, "id")
	delete(values, "owner_user_id")
	delete(values, "created_at")
	result := q.Updates(values)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return ErrRunnerNotFound
	}
	return nil
}

func runnerWriteValues(v domain.Runner) (map[string]any, error) {
	if strings.TrimSpace(v.ID) == "" {
		return nil, fmt.Errorf("runner id is required")
	}
	now := time.Now().UTC()
	if v.CreatedAt.IsZero() {
		v.CreatedAt = now
	}
	v.UpdatedAt = now
	if v.Status == "" {
		v.Status = domain.RunnerStatusOffline
	}
	if v.MaxConcurrency < 1 {
		v.MaxConcurrency = 1
	}
	return map[string]any{
		"id": v.ID, "name": v.Name, "status": v.Status, "os": v.OS, "arch": v.Arch,
		"runner_version": v.RunnerVersion, "labels": jsonBytes(v.Labels), "max_concurrency": v.MaxConcurrency,
		"native_sandbox_available": v.NativeSandboxAvailable,
		"owner_user_id":            nullableInt64(v.OwnerUserID), "session_token_hash": v.SessionTokenHash,
		"session_expires_at": v.SessionExpiresAt, "runtimes": jsonBytes(v.Runtimes),
		"last_seen_at": v.LastSeenAt, "created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
	}, nil
}

// SetRunnerRunLimit sets the limit without an actor for existing storage fixtures.
// Requests from a user must use SetOwnedRunnerRunLimit.
func (r *RunnersRepo) SetRunnerRunLimit(id string, limit int) error {
	return r.setRunnerRunLimit(context.Background(), id, 0, limit)
}

func (r *RunnersRepo) SetOwnedRunnerRunLimit(ctx context.Context, id string, ownerID int64, limit int) error {
	if ownerID <= 0 {
		return runnerstore.ErrShareForbidden
	}
	return r.setRunnerRunLimit(ctx, id, ownerID, limit)
}

func (r *RunnersRepo) setRunnerRunLimit(ctx context.Context, id string, ownerID int64, limit int) error {
	if limit < 0 {
		return fmt.Errorf("最多同时运行条数需为非负整数（0 表示不限制）")
	}
	var value any
	if limit > 0 {
		value = limit
	}
	return r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAdmissionGate(r.deps, tx, runnerAdmissionBucketKey(id)); err != nil {
			return err
		}
		write := tx.Model(&runnerRow{}).Where("id = ?", id)
		if ownerID > 0 {
			current, err := r.lockRunner(tx, id)
			if err != nil {
				return err
			}
			if current.OwnerUserID == nil || *current.OwnerUserID != ownerID {
				return runnerstore.ErrShareForbidden
			}
			write = write.Where("owner_user_id = ?", ownerID)
		}
		res := write.Updates(map[string]any{"run_limit": value, "updated_at": time.Now().UTC()})
		if res.Error != nil {
			return res.Error
		}
		// The owned path already locked the matching row. MySQL may report zero
		// changed rows for an otherwise successful repeat of the same limit.
		if ownerID == 0 && res.RowsAffected == 0 {
			return ErrRunnerNotFound
		}
		return nil
	}, r.admissionTxOptions()...)
}

const platformRunnerSettingsID int64 = 1

func (r *RunnersRepo) PlatformRunnerRunLimit() int {
	limit, err := platformRunnerRunLimit(r.DB)
	if err != nil {
		return domain.DefaultRunnerRunLimit
	}
	return limit
}

func platformRunnerRunLimit(tx *gorm.DB) (int, error) {
	var row platformRunnerSettingsRow
	err := tx.Select("run_limit").Take(&row, platformRunnerSettingsID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.DefaultRunnerRunLimit, nil
	}
	return row.RunLimit, err
}

func (r *RunnersRepo) SetPlatformRunnerRunLimit(limit int, actorUserID int64) error {
	if limit < 0 {
		return fmt.Errorf("最多同时运行条数需为非负整数（0 表示不限制）")
	}
	return r.DB.Transaction(func(tx *gorm.DB) error {
		if err := lockAdmissionGate(r.deps, tx, PlatformAdmissionBucketKey); err != nil {
			return err
		}
		return upsert(tx, "platform_runner_settings", map[string]any{
			"id": platformRunnerSettingsID, "run_limit": limit, "updated_by": actorUserID, "updated_at": time.Now().UTC(),
		})
	}, r.admissionTxOptions()...)
}

func (r *RunnersRepo) Runner(id string) (domain.Runner, bool) {
	return r.runnerRow(id)
}

func (r *RunnersRepo) runnerRow(id string) (domain.Runner, bool) {
	var row runnerRow
	if err := r.DB.Where("id = ?", id).Take(&row).Error; err != nil {
		return domain.Runner{}, false
	}
	return runnerFromRow(row), true
}

func runnerFromRow(row runnerRow) domain.Runner {
	v := domain.Runner{
		ID: row.ID, Name: row.Name, Status: row.Status, OS: row.OS, Arch: row.Arch,
		RunnerVersion: row.RunnerVersion, MaxConcurrency: row.MaxConcurrency,
		NativeSandboxAvailable: row.NativeSandboxAvailable,
		AllowPrivilegedSandbox: row.AllowPrivilegedSandbox,
		SessionTokenHash:       row.SessionTokenHash,
	}
	if row.OwnerUserID != nil {
		v.OwnerUserID = *row.OwnerUserID
	}
	if len(row.SharedProjectIDs) > 0 {
		_ = json.Unmarshal(row.SharedProjectIDs, &v.SharedProjectIDs)
	}
	if len(row.LoginModels) > 0 {
		_ = json.Unmarshal(row.LoginModels, &v.LoginModels)
	}
	if row.RunLimit != nil && *row.RunLimit > 0 {
		v.RunLimit = *row.RunLimit
	}
	if len(row.Labels) > 0 {
		_ = json.Unmarshal(row.Labels, &v.Labels)
	}
	if len(row.Runtimes) > 0 {
		_ = json.Unmarshal(row.Runtimes, &v.Runtimes)
	}
	if row.SessionExpiresAt != nil {
		t := *row.SessionExpiresAt
		v.SessionExpiresAt = &t
	}
	if row.LastSeenAt != nil {
		t := *row.LastSeenAt
		v.LastSeenAt = &t
	}
	if row.Created != nil {
		v.CreatedAt = *row.Created
	}
	if row.Updated != nil {
		v.UpdatedAt = *row.Updated
	}
	return v
}

func (r *RunnersRepo) Runners() []domain.Runner {
	var rows []runnerRow
	if err := r.DB.Order("created_at").Find(&rows).Error; err != nil {
		return []domain.Runner{}
	}
	out := make([]domain.Runner, 0, len(rows))
	for _, row := range rows {
		out = append(out, runnerFromRow(row))
	}
	return out
}

// RunnerSessionByHash resolves a session token hash to its runner. Expired
// sessions are rejected so a leaked old session token stops working.
func (r *RunnersRepo) RunnerSessionByHash(hash string) (domain.Runner, bool) {
	hash = strings.TrimSpace(hash)
	if hash == "" {
		return domain.Runner{}, false
	}
	var row runnerRow
	if err := r.DB.Where("session_token_hash = ?", hash).Take(&row).Error; err != nil {
		return domain.Runner{}, false
	}
	if row.SessionExpiresAt != nil && !row.SessionExpiresAt.After(time.Now().UTC()) {
		return domain.Runner{}, false
	}
	return runnerFromRow(row), true
}

// RunnerHeartbeat records liveness and the latest runtime inventory. The
// server-side disabled flag survives: a CLI disabled from the 执行器 page
// stays disabled even though the daemon keeps reporting it online.
func (r *RunnersRepo) RunnerHeartbeat(id string, runtimes []domain.RunnerRuntime, version string, nativeSandboxAvailable bool, now, sessionExpiresAt time.Time) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		row, err := r.lockRunner(tx, id)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(runnerstore.NormalizeRuntimes(runtimes, runnerFromRow(row).Runtimes))
		if err != nil {
			return err
		}
		updates := map[string]any{
			"native_sandbox_available": nativeSandboxAvailable,
			"status":                   domain.RunnerStatusOnline,
			"last_seen_at":             now,
			"runtimes":                 string(raw),
			"session_expires_at":       sessionExpiresAt,
			"updated_at":               now,
		}
		if version = strings.TrimSpace(version); version != "" {
			updates["runner_version"] = version
		}
		return tx.Model(&runnerRow{}).Where("id = ?", id).Updates(updates).Error
	}, r.admissionTxOptions()...)
}

// SetRunnerRuntimeAuthMode is used by trusted callers that already own the
// registry operation. The daemon heartbeat keeps this server-managed preference.
func (r *RunnersRepo) SetRunnerRuntimeAuthMode(runnerID, provider, authMode string, now time.Time) error {
	_, err := r.setRunnerRuntimePreference(context.Background(), runnerID, 0, runnerstore.RuntimePreference{Provider: provider, AuthMode: authMode}, now)
	return err
}

// SetRunnerRuntimeStatus is the trusted operation for enabling or disabling a
// discovered CLI.
func (r *RunnersRepo) SetRunnerRuntimeStatus(runnerID, provider, status string, now time.Time) error {
	_, err := r.setRunnerRuntimePreference(context.Background(), runnerID, 0, runnerstore.RuntimePreference{Provider: provider, Status: status}, now)
	return err
}

func (r *RunnersRepo) SetOwnedRunnerRuntimePreference(ctx context.Context, id string, ownerID int64,
	preference runnerstore.RuntimePreference, now time.Time,
) (domain.Runner, error) {
	if ownerID <= 0 {
		return domain.Runner{}, runnerstore.ErrShareForbidden
	}
	return r.setRunnerRuntimePreference(ctx, id, ownerID, preference, now)
}

func (r *RunnersRepo) setRunnerRuntimePreference(ctx context.Context, id string, ownerID int64,
	preference runnerstore.RuntimePreference, now time.Time,
) (domain.Runner, error) {
	var updated domain.Runner
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		row, err := r.lockRunner(tx, id)
		if err != nil {
			return err
		}
		current := runnerFromRow(row)
		if ownerID != 0 && current.OwnerUserID != ownerID {
			return runnerstore.ErrShareForbidden
		}
		next, err := preference.Apply(current)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(next.Runtimes)
		if err != nil {
			return err
		}
		if err := tx.Model(&runnerRow{}).Where("id = ?", row.ID).Updates(map[string]any{
			"runtimes": string(raw), "updated_at": now,
		}).Error; err != nil {
			return err
		}
		next.UpdatedAt = now
		updated = next
		return nil
	}, r.admissionTxOptions()...)
	if err != nil {
		return domain.Runner{}, err
	}
	return updated, nil
}

// MarkOfflineRunners flags runners whose heartbeat is older than threshold.
// Callers decide their own thresholds; the store only persists the state.
func (r *RunnersRepo) MarkOfflineRunners(threshold time.Duration, now time.Time) {
	if r.DB == nil {
		return
	}
	cutoff := now.Add(-threshold)
	_ = r.DB.Model(&runnerRow{}).
		Where("status <> ? AND last_seen_at IS NOT NULL AND last_seen_at < ?", domain.RunnerStatusOffline, cutoff).
		Updates(map[string]any{"status": domain.RunnerStatusOffline, "updated_at": now})
}

// MarkRunnerOffline records an intentional daemon disconnect while retaining
// the runner identity, session, and user preference for the next restart.
func (r *RunnersRepo) MarkRunnerOffline(id string, now time.Time) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return ErrRunnerNotFound
	}
	res := r.DB.Model(&runnerRow{}).Where("id = ?", id).Updates(map[string]any{
		"status": domain.RunnerStatusOffline, "updated_at": now,
	})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrRunnerNotFound
	}
	return nil
}

// ---------- Runner tasks ----------

var _ runnertaskstore.Store = (*RunnersRepo)(nil)

func (r *RunnersRepo) PutRunnerTask(v domain.RunnerTask) error {
	if r.mysqlNativeFamily != nil && strings.HasPrefix(v.RunID, runstore.NativeRunnerChildRunPrefix) {
		return r.mysqlNativeFamily.PutRunnerTask(v)
	}
	if strings.TrimSpace(v.ID) == "" {
		return fmt.Errorf("runner task id is required")
	}
	if strings.TrimSpace(v.Provider) == "" {
		return fmt.Errorf("runner task provider is required")
	}
	now := time.Now().UTC()
	if v.CreatedAt.IsZero() {
		v.CreatedAt = now
	}
	if v.Status == "" {
		v.Status = domain.RunnerTaskQueued
	}
	if v.MaxAttempts < 1 {
		v.MaxAttempts = 1
	}
	v.ExecutionLeaseOwner, v.ExecutionLeaseGeneration, v.ExecutionNodeAttempt = "", 0, 0
	v.UpdatedAt = now
	return upsert(r.DB, "runner_tasks", runnerTaskRowValues(v))
}

func (r *RunnersRepo) RunnerTask(id string) (domain.RunnerTask, bool) {
	row, ok := takeRunnerTask(r.DB, id)
	if !ok {
		return domain.RunnerTask{}, false
	}
	return runnerTaskFromRow(row), true
}

// RunnerTaskControl reads only the lease and state polled by active runners.
// Prompt, invocation, results and artifact bodies are not needed by this API.
func (r *RunnersRepo) RunnerTaskControl(id string) (domain.RunnerTask, bool) {
	var row runnerTaskRow
	if err := r.DB.Select("id", "desired_state", "status", "lease_owner", "lease_until", "attempt").Where("id = ?", id).Take(&row).Error; err != nil {
		return domain.RunnerTask{}, false
	}
	return domain.RunnerTask{ID: row.ID, DesiredState: row.DesiredState, Status: row.Status, LeaseOwner: row.LeaseOwner, LeaseUntil: row.LeaseUntil, Attempt: row.Attempt}, true
}

func (r *RunnersRepo) RunnerTasks() []domain.RunnerTask {
	// Sort ids only: MySQL filesort fails with "Out of sort memory" when one
	// row's payload (e.g. embedded skill files) exceeds sort_buffer_size.
	var ids []string
	if err := r.DB.Model(&runnerTaskRow{}).Order("created_at DESC").Limit(200).Pluck("id", &ids).Error; err != nil || len(ids) == 0 {
		return []domain.RunnerTask{}
	}
	var rows []runnerTaskRow
	if err := r.DB.Where("id IN ?", ids).Find(&rows).Error; err != nil {
		return []domain.RunnerTask{}
	}
	byID := make(map[string]runnerTaskRow, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	out := make([]domain.RunnerTask, 0, len(rows))
	for _, id := range ids {
		if row, ok := byID[id]; ok {
			out = append(out, runnerTaskFromRow(row))
		}
	}
	return out
}

// RunnerTaskAvailable checks for eligible queued work without taking a lease.
func (r *RunnersRepo) RunnerTaskAvailable(runnerID string, providers []string, allowReclaimed bool) (bool, error) {
	if strings.TrimSpace(runnerID) == "" || len(providers) == 0 {
		return false, nil
	}
	allowed := runnerClaimProviders(providers)
	if len(allowed) == 0 {
		return false, nil
	}
	if r.mysqlNativeFamily != nil {
		_, available, err := r.mysqlNativeFamily.selectRunnerTask(runnerID, allowed, time.Time{}, 0, allowReclaimed, true)
		return available, err
	}
	var rows []runnerTaskRow
	err := r.scopedRunnerTaskQuery(queuedRunnerTasks(r.DB, runnerID, allowed, allowReclaimed)).Select("id").Limit(1).Find(&rows).Error
	return len(rows) > 0, err
}

func (r *RunnersRepo) scopedRunnerTaskQuery(query *gorm.DB) *gorm.DB {
	if r.scyllaMySQLProjectID == "" {
		return query
	}
	return query.Where(`runner_tasks.runner_id <> '' AND EXISTS (SELECT 1 FROM runs
		WHERE CAST(runs.id AS BINARY)=CAST(JSON_UNQUOTE(JSON_EXTRACT(runner_tasks.payload, '$.runId')) AS BINARY)
		AND CAST(JSON_UNQUOTE(JSON_EXTRACT(runs.execution_context, '$.projectId')) AS BINARY)=?)`, r.scyllaMySQLProjectID)
}

func queuedRunnerTasks(db *gorm.DB, runnerID string, providers []string, allowReclaimed bool) *gorm.DB {
	query := db.Where("status = ? AND (runner_id = '' OR runner_id = ?) AND provider IN ?", domain.RunnerTaskQueued, runnerID, providers)
	if !allowReclaimed {
		query = query.Where("attempt = 0")
	}
	return query
}

func runnerClaimProviders(providers []string) []string {
	allowed := make([]string, 0, len(providers))
	for _, provider := range providers {
		if provider = strings.TrimSpace(provider); provider != "" {
			allowed = append(allowed, provider)
		}
	}
	return allowed
}

// ClaimRunnerTask atomically leases the oldest queued task whose provider is
// in the runner's available list and whose runner targeting (if any) matches.
// The transactional claim guarantees exactly one winner even when several
// runners wake up at the same time.
func (r *RunnersRepo) ClaimRunnerTask(runnerID string, providers []string, now time.Time, leaseTTL time.Duration, allowReclaimed bool) (domain.RunnerTask, bool, error) {
	if strings.TrimSpace(runnerID) == "" {
		return domain.RunnerTask{}, false, fmt.Errorf("runner id is required")
	}
	allowed := runnerClaimProviders(providers)
	if len(allowed) == 0 {
		return domain.RunnerTask{}, false, nil
	}
	if r.mysqlNativeFamily != nil {
		if leaseTTL <= 0 {
			return domain.RunnerTask{}, false, fmt.Errorf("runner task lease duration must be positive")
		}
		return r.mysqlNativeFamily.selectRunnerTask(runnerID, allowed, now, leaseTTL, allowReclaimed, true)
	}
	var claimed domain.RunnerTask
	var found bool
	claim := func(tx *gorm.DB) error {
		claimed, found = domain.RunnerTask{}, false
		var rows []runnerTaskRow
		// Select only what the lease update needs; see RunnerTasks.
		if err := r.scopedRunnerTaskQuery(queuedRunnerTasks(r.locking(tx), runnerID, allowed, allowReclaimed)).Select("id", "attempt").
			Order("created_at").Limit(1).
			Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		taskID := rows[0].ID
		res := tx.Model(&runnerTaskRow{}).
			Where("id = ? AND status = ?", taskID, domain.RunnerTaskQueued).
			Updates(map[string]any{
				"status": domain.RunnerTaskLeased, "lease_owner": runnerID,
				"lease_until": now.Add(leaseTTL), "attempt": rows[0].Attempt + 1,
				"desired_state": "", "updated_at": now,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return nil
		}
		row, ok := takeRunnerTask(tx, taskID)
		if !ok {
			return fmt.Errorf("claimed task %s disappeared", taskID)
		}
		claimed = runnerTaskFromRow(row)
		found = true
		return nil
	}
	// Avoid InnoDB gap locks between competing queue scans. Retry only an
	// explicitly rolled-back deadlock so one request cannot get two tasks.
	err := RetryDeadlock(func() error {
		return r.DB.Transaction(claim, r.admissionTxOptions()...)
	})
	if err != nil {
		return domain.RunnerTask{}, false, err
	}
	return claimed, found, nil
}

// StartRunnerTask moves a leased task into running.
func (r *RunnersRepo) StartRunnerTask(id, runnerID string, attempt int, now time.Time) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		row, err := r.takeRunnerTaskForLease(tx, id, runnerID, attempt, now)
		if err != nil {
			return err
		}
		task := runnerTaskFromRow(row)
		task.Status = domain.RunnerTaskRunning
		if task.StartedAt == nil {
			started := now
			task.StartedAt = &started
		}
		task.UpdatedAt = now
		return tx.Model(&runnerTaskRow{}).Where("id = ?", id).Updates(map[string]any{
			"status": task.Status, "payload": runnerTaskPayloadBytes(task), "updated_at": now,
		}).Error
	})
}

func (r *RunnersRepo) runnerTaskLeaseQuery(tx *gorm.DB, id, runnerID string, attempt int, now time.Time) *gorm.DB {
	return r.locking(tx).Where("id = ? AND lease_owner = ? AND attempt = ? AND attempt > 0 AND lease_until > ? AND status IN ?",
		id, runnerID, attempt, now, []string{domain.RunnerTaskLeased, domain.RunnerTaskRunning})
}

func (r *RunnersRepo) takeRunnerTaskForLease(tx *gorm.DB, id, runnerID string, attempt int, now time.Time) (runnerTaskRow, error) {
	var row runnerTaskRow
	err := r.runnerTaskLeaseQuery(tx, id, runnerID, attempt, now).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		err = ErrRunnerTaskLeaseLost
	}
	return row, err
}

// RenewRunnerTaskLease extends the lease and returns the desired state so a
// cancel can travel on the same response without extra polling.
func (r *RunnersRepo) RenewRunnerTaskLease(id, runnerID string, attempt int, ttl time.Duration, now time.Time) (string, error) {
	var desired string
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		row, err := r.takeRunnerTaskForLease(tx, id, runnerID, attempt, now)
		if err != nil {
			return err
		}
		if err := tx.Model(&runnerTaskRow{}).Where("id = ?", id).Updates(map[string]any{
			"lease_until": now.Add(ttl), "updated_at": now,
		}).Error; err != nil {
			return err
		}
		desired = row.DesiredState
		return nil
	})
	return desired, err
}

// CompleteRunnerTask finalizes a task. Only the lease owner may complete it.
// artifacts (legacy, by contract name) and outputs carry what the runner
// reported about its workspace; either may be nil.
func (r *RunnersRepo) CompleteRunnerTask(id, runnerID string, attempt int, status string, exitCode *int, result, errMsg string, artifacts map[string]string, outputs *domain.RunnerTaskOutputs, now time.Time) error {
	if status != domain.RunnerTaskSuccess && status != domain.RunnerTaskFailed && status != domain.RunnerTaskCanceled {
		return fmt.Errorf("invalid final task status %q", status)
	}
	return r.DB.Transaction(func(tx *gorm.DB) error {
		row, err := r.takeRunnerTaskForLease(tx, id, runnerID, attempt, now)
		if err != nil {
			return err
		}
		task := runnerTaskFromRow(row)
		task.Status = status
		task.ExitCode = exitCode
		task.Result = result
		task.Error = errMsg
		if artifacts != nil {
			task.Artifacts = artifacts
		}
		if outputs != nil {
			task.Outputs = outputs
		}
		runnertaskstore.Finish(&task, now)
		return tx.Model(&runnerTaskRow{}).Where("id = ?", id).Updates(runnerTaskRowValues(task)).Error
	})
}

// CancelRunnerTask asks for cancellation. Queued tasks are canceled outright;
// live tasks are flagged and the flag reaches the runner on lease renewal.
func (r *RunnersRepo) CancelRunnerTask(id string, now time.Time) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		res := tx.Model(&runnerTaskRow{}).
			Where("id = ? AND status = ?", id, domain.RunnerTaskQueued).
			Updates(map[string]any{"status": domain.RunnerTaskCanceled, "lease_owner": "", "lease_until": nil, "desired_state": "", "updated_at": now})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected > 0 {
			var row runnerTaskRow
			if err := tx.Where("id = ?", id).Take(&row).Error; err != nil {
				return err
			}
			task := runnerTaskFromRow(row)
			runnertaskstore.Finish(&task, now)
			return tx.Model(&runnerTaskRow{}).Where("id = ?", id).Updates(map[string]any{
				"payload": runnerTaskPayloadBytes(task), "updated_at": now,
			}).Error
		}
		return tx.Model(&runnerTaskRow{}).
			Where("id = ? AND status IN ?", id, []string{domain.RunnerTaskLeased, domain.RunnerTaskRunning}).
			Updates(map[string]any{"desired_state": domain.RunnerTaskDesiredCancel, "updated_at": now}).Error
	})
}

// ExpireRunnerTasks recovers tasks whose lease was never renewed (runner
// slept, crashed, or lost network). Retryable tasks go back to QUEUED;
// exhausted tasks fail. Returns the recovered tasks for observability.
func (r *RunnersRepo) ExpireRunnerTasks(now time.Time) ([]domain.RunnerTask, error) {
	var recovered []domain.RunnerTask
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var rows []runnerTaskRow
		if err := r.locking(tx).
			Where("status IN ? AND lease_until IS NOT NULL AND lease_until < ?", []string{domain.RunnerTaskLeased, domain.RunnerTaskRunning}, now).
			Find(&rows).Error; err != nil {
			return err
		}
		for _, row := range rows {
			task := runnerTaskFromRow(row)
			runnertaskstore.Expire(&task, now)
			if err := tx.Model(&runnerTaskRow{}).Where("id = ?", task.ID).Updates(runnerTaskRowValues(task)).Error; err != nil {
				return err
			}
			recovered = append(recovered, task)
		}
		return nil
	})
	return recovered, err
}

// OutstandingDispatchRunnerWork includes terminal-looking rows produced by
// lease expiry. A lost connection is not an acknowledgement from the Runner.
func (r *RunnersRepo) OutstandingDispatchRunnerWork(runID string) (bool, error) {
	run, failure := r.sqlPayloadJSONText("runId"), r.sqlPayloadJSONText("error")
	active := []string{domain.RunnerTaskQueued, domain.RunnerTaskLeased, domain.RunnerTaskRunning}
	var row struct{ ID string }
	err := r.DB.Model(&runnerTaskRow{}).Select("id").Where(run+" = ?", runID).
		Where("(status IN ? OR (status = ? AND "+failure+" = ?))", active, domain.RunnerTaskFailed, runnertaskstore.LeaseExpiredFailure).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	return err == nil, err
}

// AppendRunnerTaskEvents stores batched runner output. (task_id, seq) is the
// idempotency key: an HTTP retry resends the same seq and is ignored.
func (r *RunnersRepo) AppendRunnerTaskEvents(taskID string, events []domain.RunnerTaskEvent) (int, error) {
	if taskID = strings.TrimSpace(taskID); taskID == "" {
		return 0, fmt.Errorf("task id is required")
	}
	if len(events) == 0 {
		return 0, nil
	}
	var accepted int
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var err error
		accepted, err = appendRunnerTaskEvents(tx, taskID, 0, events)
		return err
	})
	return accepted, err
}

func (r *RunnersRepo) AppendLeasedRunnerTaskEvents(taskID, runnerID string, attempt int, now time.Time, events []domain.RunnerTaskEvent) (int, error) {
	var accepted int
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row runnerTaskRow
		err := r.runnerTaskLeaseQuery(tx, taskID, runnerID, attempt, now).Select("id").Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrRunnerTaskLeaseLost
		}
		if err != nil {
			return err
		}
		// Retries reuse local sequences from 1. Store them in an attempt-specific
		// range so later attempts remain visible to the existing event cursor.
		accepted, err = appendRunnerTaskEvents(tx, taskID, int64(attempt-1)*domain.RunnerEventSequenceLimit, events)
		return err
	})
	return accepted, err
}

func appendRunnerTaskEvents(tx *gorm.DB, taskID string, first int64, events []domain.RunnerTaskEvent) (int, error) {
	accepted := 0
	for _, ev := range events {
		inserted, err := insertIgnore(tx, "runner_task_events", map[string]any{
			"task_id": taskID, "seq": first + ev.Seq, "type": ev.Type, "data": ev.Data, "ts": timePtr(ev.Ts),
		})
		if err != nil {
			return 0, err
		}
		if inserted {
			accepted++
		}
	}
	return accepted, nil
}

func (r *RunnersRepo) RunnerTaskEvents(taskID string) []domain.RunnerTaskEvent {
	return r.RunnerTaskEventsAfter(taskID, 0)
}

// RunnerTaskEventsAfter returns only events newer than the last sequence the
// worker has bridged. This keeps live observability polling proportional to
// new output instead of repeatedly loading an entire CLI transcript.
func (r *RunnersRepo) RunnerTaskEventsAfter(taskID string, after int64) []domain.RunnerTaskEvent {
	var rows []runnerTaskEventReadRow
	// Select existing columns by wildcard. The optional reconciliation
	// column is absent from releases used by ordinary relational runtimes.
	if err := r.DB.Select("*").Where("task_id = ? AND seq > ?", taskID, after).Order("seq").Find(&rows).Error; err != nil {
		return []domain.RunnerTaskEvent{}
	}
	out := make([]domain.RunnerTaskEvent, 0, len(rows))
	for _, row := range rows {
		ev := domain.RunnerTaskEvent{Seq: row.Event.Seq, Type: row.Event.Type, Data: row.Event.Data}
		if row.ExactTSUTC != nil {
			instant, err := time.Parse(time.RFC3339Nano, *row.ExactTSUTC)
			// The DATETIME companion has no zone. Compare its stored wall-clock
			// value, even if a MySQL connection interprets DATETIME in another zone.
			const wallClock = "2006-01-02 15:04:05.000000000"
			if err != nil || instant.UTC().Format(time.RFC3339Nano) != *row.ExactTSUTC || row.Event.Ts == nil ||
				row.Event.Ts.Format(wallClock) != instant.Truncate(time.Microsecond).UTC().Format(wallClock) {
				return []domain.RunnerTaskEvent{}
			}
			ev.Ts = instant.UTC()
		} else if row.Event.Ts != nil {
			ev.Ts = *row.Event.Ts
		}
		out = append(out, ev)
	}
	return out
}

// DeregisterRunner removes a runner and everything that points at it: the
// machine record, default-execution-machine selections that target it, and
// its queued tasks (running tasks recover through lease expiry). Called when
// the daemon uninstalls or stops gracefully.
func (r *RunnersRepo) DeregisterRunner(id string, now time.Time) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return fmt.Errorf("runner id is required")
	}
	return r.DB.Transaction(func(tx *gorm.DB) error {
		if _, err := r.lockRunner(tx, id); err != nil {
			return err
		}
		var rows []runnerTaskRow
		if err := tx.Where("runner_id = ? AND status = ?", id, domain.RunnerTaskQueued).Find(&rows).Error; err != nil {
			return err
		}
		for _, row := range rows {
			task := runnerTaskFromRow(row)
			task.Status = domain.RunnerTaskCanceled
			runnertaskstore.Finish(&task, now)
			if err := tx.Model(&runnerTaskRow{}).Where("id = ?", task.ID).Updates(runnerTaskRowValues(task)).Error; err != nil {
				return err
			}
		}
		if err := tx.Where("default_runner_id = ?", id).Delete(&userRunnerPrefRow{}).Error; err != nil {
			return err
		}
		if err := tx.Where("default_runner_id = ?", id).Delete(&userProjectRunnerPrefRow{}).Error; err != nil {
			return err
		}
		res := tx.Where("id = ?", id).Delete(&runnerRow{})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return ErrRunnerNotFound
		}
		return nil
	})
}

// ---------- default execution machine (执行机器) ----------

// DefaultRunner returns the user's default execution machine, if any. An
// empty result means the cloud mode (control-plane sandbox + platform API
// keys).
func (r *RunnersRepo) DefaultRunner(userID int64) string {
	if userID <= 0 {
		return ""
	}
	var row userRunnerPrefRow
	// A former binding can leave a stale preference after older daemons
	// re-register under another owner. Preserve legacy ownerless pool choices.
	machines := r.DB.Model(&runnerRow{}).Select("id").Where("owner_user_id IS NULL OR owner_user_id IN ?", []int64{0, userID})
	if err := r.DB.Where("user_id = ? AND default_runner_id IN (?)", userID, machines).Take(&row).Error; err != nil {
		return ""
	}
	return strings.TrimSpace(row.DefaultRunnerID)
}

// SetDefaultRunner selects (or clears, with an empty id) the user's default
// execution machine.
func (r *RunnersRepo) SetDefaultRunner(userID int64, runnerID string, now time.Time) error {
	if userID <= 0 {
		return fmt.Errorf("user id is required")
	}
	runnerID = strings.TrimSpace(runnerID)
	if runnerID != "" {
		if _, ok := r.Runner(runnerID); !ok {
			return ErrRunnerNotFound
		}
	}
	if runnerID == "" {
		return r.DB.Where("user_id = ?", userID).Delete(&userRunnerPrefRow{}).Error
	}
	return upsert(r.DB, "user_runner_prefs", map[string]any{
		"user_id": userID, "default_runner_id": runnerID, "updated_at": timePtr(now),
	})
}

// ---------- helpers ----------

func nullableInt64(v int64) any {
	if v == 0 {
		return nil
	}
	return v
}

// sortRunnerTasksByCreated is used by tests that need deterministic order.
func sortRunnerTasksByCreated(tasks []domain.RunnerTask) {
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].CreatedAt.Before(tasks[j].CreatedAt) })
}

// ActiveRunnerTasksForRun lists the queued/leased/running tasks of a Run.
func (r *RunnersRepo) ActiveRunnerTasksForRun(runID string) ([]domain.RunnerTask, error) {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return nil, nil
	}
	run := r.sqlPayloadJSONText("runId")
	var rows []runnerTaskRow
	if err := r.DB.Where(run+" = ?", runID).
		Where("status IN ?", []string{domain.RunnerTaskQueued, domain.RunnerTaskLeased, domain.RunnerTaskRunning}).
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]domain.RunnerTask, 0, len(rows))
	for _, row := range rows {
		out = append(out, runnerTaskFromRow(row))
	}
	return out, nil
}

// CancelRunnerTasksForRun interrupts all active remote work for a Run. Queued
// tasks become terminal immediately; leased/running tasks receive the durable
// desired_state=cancel signal consumed by the runner control channel.
func (r *RunnersRepo) CancelRunnerTasksForRun(runID string, now time.Time) ([]string, error) {
	tasks, err := r.ActiveRunnerTasksForRun(runID)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(tasks))
	for _, task := range tasks {
		if err := r.CancelRunnerTask(task.ID, now); err != nil {
			return ids, err
		}
		ids = append(ids, task.ID)
	}
	return ids, nil
}
