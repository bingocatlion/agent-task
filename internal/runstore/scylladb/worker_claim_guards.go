// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

var (
	ErrWorkerClaimAuthorityBusy = errors.New("ScyllaDB execution authority is busy with another Worker claim")
	ErrWorkerClaimGuardUnknown  = errors.New("ScyllaDB execution Worker claim guard could not be confirmed")
)

type workerClaimAuthority struct {
	enabled  bool
	resolver WorkerClaimGuardResolver
}

func newWorkerClaimAuthority(session *gocql.Session, keyspace string, version int) workerClaimAuthority {
	if version < catalogWorkerClaimVersion {
		return workerClaimAuthority{}
	}
	return workerClaimAuthority{enabled: true, resolver: workerClaimRunRepo(session, keyspace)}
}

func encodeWorkerClaimGuard(guard WorkerClaimGuard) ([]byte, error) {
	if !validWorkerClaimGuard(guard) {
		return nil, errors.New("invalid ScyllaDB execution Worker claim guard")
	}
	return json.Marshal(guard)
}

func decodeWorkerClaimGuard(raw []byte) (WorkerClaimGuard, error) {
	var guard WorkerClaimGuard
	if err := json.Unmarshal(raw, &guard); err != nil {
		return WorkerClaimGuard{}, ErrWorkerClaimGuardUnknown
	}
	check, err := encodeWorkerClaimGuard(guard)
	if err != nil || !bytes.Equal(check, raw) {
		return WorkerClaimGuard{}, ErrWorkerClaimGuardUnknown
	}
	return guard, nil
}

// authorityWriteCondition consumes the exact marker only after the run's
// decision is durable. SET and IF fragments must go into the permission write.
func (a workerClaimAuthority) authorityWriteCondition(ctx context.Context, raw []byte) (set, condition string, arg []any, err error) {
	if !a.enabled {
		return "", "", nil, nil
	}
	if raw == nil {
		return "", " AND worker_claim_guard = null", nil, nil
	}
	guard, err := decodeWorkerClaimGuard(raw)
	if err != nil || a.resolver == nil {
		return "", "", nil, ErrWorkerClaimGuardUnknown
	}
	if err := a.resolver.ResolveWorkerClaimGuard(ctx, guard); err != nil {
		return "", "", nil, err
	}
	return ", worker_claim_guard = null", " AND worker_claim_guard = ?", []any{raw}, nil
}

func (a workerClaimAuthority) projectColumns() projectColumns {
	if a.enabled {
		return projectWorkerClaimGuardColumn
	}
	return 0
}

// WorkerClaimGuards coordinates the project and Runner authority rows with the
// already prepared run command. The run stores the grant/abort decision.
type WorkerClaimGuards struct {
	projects    *ProjectsRepo
	runners     *RunnersRepo
	runs        *RunsRepo
	pinnedRunID string
}

func OpenWorkerClaimGuards(projects *ProjectsRepo, runners *RunnersRepo, runs *RunsRepo) (*WorkerClaimGuards, error) {
	if projects == nil || runners == nil || runs == nil || runners.projects != projects ||
		runners.session != projects.session || runs.session != projects.session ||
		!projects.workerClaims.enabled || !runners.workerClaims.enabled || !runs.workerClaims {
		return nil, errors.New("ScyllaDB execution Worker claims require the v10 project and Runner authorities")
	}
	namespace, valid := strings.CutSuffix(runs.table, "."+runCommandTable)
	if !valid || namespace == "" || projects.projects != namespace+"."+projectTable || runners.registry != namespace+"."+runnerRegistryTable {
		return nil, errors.New("ScyllaDB execution Worker claims require one execution keyspace")
	}
	return &WorkerClaimGuards{projects: projects, runners: runners, runs: runs}, nil
}

func (g *WorkerClaimGuards) AcquireProject(ctx context.Context, guard WorkerClaimGuard, projectID string, actorID, runnerOwnerID int64) error {
	payload, err := encodeWorkerClaimGuard(guard)
	if err != nil {
		return err
	}
	for range maxProjectCASAttempts {
		project, found, err := g.projects.readRecordWith(ctx, projectID, projectWorkerClaimGuardColumn)
		if err != nil {
			return err
		}
		if !found || !runnerstore.WritableProject(project.membership(), projectID, actorID) {
			return runstore.ErrRunDispatchForbidden
		}
		if !runnerstore.WritableProject(project.membership(), projectID, runnerOwnerID) {
			return runstore.ErrRunTargetDenied
		}
		for index, userID := range [2]int64{actorID, runnerOwnerID} {
			if index == 1 && runnerOwnerID == actorID {
				break
			}
			active, err := g.runners.runnerOwnerActive(ctx, userID)
			if err != nil {
				return err
			}
			if !active {
				return runstore.ErrRunDispatchForbidden
			}
		}
		if project.workerClaim != nil {
			if bytes.Equal(project.workerClaim, payload) {
				return nil
			}
			scope := workerClaimGuardRow{g.projects.session, g.projects.projects, "project_id", projectID}
			if recovered, err := g.recoverDecidedGuard(ctx, scope, project.workerClaim); recovered && err == nil {
				continue
			} else if err != nil {
				return err
			}
			return ErrWorkerClaimAuthorityBusy
		}
		query := "UPDATE " + g.projects.projects + " SET worker_claim_guard = ? WHERE project_id = ?" +
			" IF worker_claim_guard = null AND owner_user_id = ? AND roster_version = ? AND archived_at = null"
		scope := workerClaimGuardRow{g.projects.session, g.projects.projects, "project_id", projectID}
		applied, err := scope.install(ctx, payload, query, payload, projectID, project.ownerID, project.rosterVersion)
		if applied || err != nil {
			return err
		}
	}
	return ErrWorkerClaimAuthorityBusy
}

// RunnerOwner identifies the absolute owner who must be covered by the project
// guard. AcquireRunner still checks this owner against the authoritative row.
func (g *WorkerClaimGuards) RunnerOwner(ctx context.Context, runnerID string) (int64, error) {
	runner, err := g.runners.readRunnerFence(ctx, runnerID)
	if errors.Is(err, runnerstore.ErrNotFound) || err == nil && (runner.state != runnerRegistryActive || runner.ownerID <= 0) {
		return 0, runstore.ErrRunTargetDenied
	}
	return runner.ownerID, err
}

func (g *WorkerClaimGuards) AcquireRunner(ctx context.Context, guard WorkerClaimGuard, run domain.Run, runnerOwnerID int64) (time.Time, error) {
	return g.acquireRunner(ctx, guard, run, runnerOwnerID, 0)
}

func (g *WorkerClaimGuards) acquireRunner(ctx context.Context, guard WorkerClaimGuard, run domain.Run, runnerOwnerID, autoSession int64) (time.Time, error) {
	payload, err := encodeWorkerClaimGuard(guard)
	if err != nil {
		return time.Time{}, err
	}
	target := run.ExecutionContext
	sandbox := run.WorkflowSnapshot.SandboxSnapshot
	if run.ID != guard.RunID || !target.ExecutionPinned || target.ExecutionMode != domain.ExecutionModeRunner ||
		!validProjectID(target.ProjectID) || !validRunnerID(target.ExecutionRunnerID) ||
		runnerOwnerID <= 0 || sandbox == nil || !supportsFixedAdmissionSandbox(sandbox.Profile) {
		return time.Time{}, runstore.ErrRunTargetDenied
	}
	for range maxRunnerCASAttempts {
		row, err := g.runners.readRunnerForChange(ctx, target.ExecutionRunnerID, true)
		if errors.Is(err, runnerstore.ErrNotFound) || err == nil && (row.state != runnerRegistryActive ||
			row.ownerID != runnerOwnerID || !slices.Contains(row.shares, target.ProjectID)) {
			return time.Time{}, runstore.ErrRunTargetDenied
		}
		if err != nil {
			return time.Time{}, err
		}
		runner := row.runner()
		if row.status != domain.RunnerStatusOnline || !row.authorizedSession(row.hash) ||
			autoSession != 0 && (row.sessionGeneration != autoSession || !runner.SupportsBoundWorkspaceIdentity()) ||
			hasFamilySOP(run) && (!runner.SupportsFamilyTasks || !runner.SupportsRecoverableWorkspaceCleanup()) ||
			!workerClaimTerminalOnline(runner) || !runner.SupportsNativeSandbox(sandbox.Profile.Driver) ||
			len(run.WorkflowSnapshot.ProjectCredentialIDs) > 0 && !runner.SupportsProjectCredentials() {
			return time.Time{}, runstore.ErrRunTargetUnavailable
		}
		var expiry time.Time
		if row.expiresMS != 0 {
			expiry = time.UnixMilli(row.expiresMS).UTC()
		}
		if row.workerClaim != nil {
			if bytes.Equal(row.workerClaim, payload) {
				return expiry, nil
			}
			scope := workerClaimGuardRow{g.runners.session, g.runners.registry, "runner_id", row.id}
			if recovered, err := g.recoverDecidedGuard(ctx, scope, row.workerClaim); recovered && err == nil {
				continue
			} else if err != nil {
				return time.Time{}, err
			}
			return time.Time{}, ErrWorkerClaimAuthorityBusy
		}
		query := "UPDATE " + g.runners.registry + " SET worker_claim_guard = ? WHERE runner_id = ?" +
			" IF worker_claim_guard = null AND owner_user_id = ? AND runner_state = ? AND runner_status = ?" +
			" AND session_hash = ? AND session_generation = ? AND profile = ? AND shares = ?"
		args := []any{payload, row.id, row.ownerID, row.state, row.status, row.hash, row.sessionGeneration, row.rawProfile, row.rawShares}
		if row.expiresMS == 0 {
			query += " AND session_expires_ms = 0"
		} else {
			// A heartbeating session may extend while the guard is installed.
			// The run command must use the captured expiry as a grant deadline.
			query += " AND session_expires_ms >= ?"
			args = append(args, row.expiresMS)
		}
		scope := workerClaimGuardRow{g.runners.session, g.runners.registry, "runner_id", row.id}
		applied, err := scope.install(ctx, payload, query, args...)
		if applied || err != nil {
			return expiry, err
		}
	}
	return time.Time{}, ErrWorkerClaimAuthorityBusy
}

// An interrupted old installer can race an index sweep. A later claimant can
// remove that exact marker when the run authority proves its decision final.
func (g *WorkerClaimGuards) recoverDecidedGuard(ctx context.Context, row workerClaimGuardRow, raw []byte) (bool, error) {
	prior, err := decodeWorkerClaimGuard(raw)
	if err != nil {
		return false, err
	}
	if g.pinnedRunID != "" && prior.RunID != g.pinnedRunID {
		return false, nil
	}
	current, found, err := g.runs.ReadCurrentFixedWorkerClaim(ctx, prior.RunID)
	if err != nil || !found {
		return false, err
	}
	if current.Guard.Epoch > prior.Epoch ||
		current.Guard == prior && (current.State == FixedWorkerClaimAborted || current.State == FixedWorkerClaimGranted) {
		return true, row.release(ctx, prior, g.runs)
	}
	return false, nil
}

func workerClaimTerminalOnline(runner domain.Runner) bool {
	return slices.ContainsFunc(runner.Runtimes, func(runtime domain.RunnerRuntime) bool {
		return runtime.Provider == "terminal" && runtime.Status == domain.RuntimeStatusOnline
	})
}

// Runner heartbeat writes that extend the current session or only change
// diagnostics preserve the installed guard. A real capability or identity
// change competes with the pending claim.
func workerClaimRunnerAuthorityChanged(current, next runnerRow) bool {
	return current.state != next.state || current.status != next.status ||
		current.ownerID != next.ownerID || current.hash != next.hash || current.sessionGeneration != next.sessionGeneration ||
		current.expiresMS == 0 && next.expiresMS != 0 || next.expiresMS != 0 && next.expiresMS < current.expiresMS ||
		!slices.Equal(current.shares, next.shares) ||
		strings.ToLower(strings.TrimSpace(current.profile.OS)) != strings.ToLower(strings.TrimSpace(next.profile.OS)) ||
		current.profile.NativeSandboxAvailable != next.profile.NativeSandboxAvailable ||
		current.profile.SupportsBoundWorkspaceIdentity() != next.profile.SupportsBoundWorkspaceIdentity() ||
		workerClaimTerminalOnline(current.profile) != workerClaimTerminalOnline(next.profile) ||
		current.profile.SupportsProjectCredentials() != next.profile.SupportsProjectCredentials()
}

func (g *WorkerClaimGuards) ReleaseProject(ctx context.Context, guard WorkerClaimGuard, projectID string) error {
	return (workerClaimGuardRow{g.projects.session, g.projects.projects, "project_id", projectID}).release(ctx, guard, g.runs)
}

func (g *WorkerClaimGuards) ReleaseRunner(ctx context.Context, guard WorkerClaimGuard, runnerID string) error {
	return (workerClaimGuardRow{g.runners.session, g.runners.registry, "runner_id", runnerID}).release(ctx, guard, g.runs)
}

type workerClaimGuardRow struct {
	session        *gocql.Session
	table, key, id string
}

func (r workerClaimGuardRow) read(ctx context.Context) ([]byte, error) {
	var result []byte
	err := r.session.QueryWithContext(ctx, "SELECT worker_claim_guard FROM "+r.table+" WHERE "+r.key+" = ?", r.id).
		Consistency(gocql.LocalSerial).Scan(&result)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, nil
	}
	return result, err
}

func (r workerClaimGuardRow) install(ctx context.Context, payload []byte, query string, args ...any) (bool, error) {
	applied, err := (catalogDB{session: r.session}).catalogLWT(ctx, query, args...)
	if err == nil {
		return applied, nil
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	current, err := r.read(check)
	if err == nil && bytes.Equal(current, payload) {
		return true, nil
	}
	return false, ErrWorkerClaimGuardUnknown
}

func (r workerClaimGuardRow) release(ctx context.Context, guard WorkerClaimGuard, resolver WorkerClaimGuardResolver) error {
	payload, err := encodeWorkerClaimGuard(guard)
	if err != nil {
		return err
	}
	current, err := r.read(ctx)
	if err != nil {
		return catalogFailure(ctx, "could not read ScyllaDB execution Worker claim guard")
	}
	if !bytes.Equal(current, payload) {
		return nil
	}
	if err := resolver.ResolveWorkerClaimGuard(ctx, guard); err != nil {
		return err
	}
	query := "UPDATE " + r.table + " SET worker_claim_guard = null WHERE " + r.key + " = ? IF worker_claim_guard = ?"
	_, err = (catalogDB{session: r.session}).catalogLWT(ctx, query, r.id, payload)
	if err == nil {
		return nil
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	current, err = r.read(check)
	if err == nil && !bytes.Equal(current, payload) {
		return nil
	}
	return ErrWorkerClaimGuardUnknown
}
