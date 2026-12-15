// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const (
	runnerInventoryScope   = "inventory"
	runnerInventoryBuckets = 32
)

func runnerOwnerScope(owner int64) string      { return "owner:" + strconv.FormatInt(owner, 10) }
func runnerProjectScope(project string) string { return "project:" + project }

func (r *RunnersRepo) stageRunnerInventory(ctx context.Context, row runnerRow) error {
	bucket := int(sha256.Sum256([]byte(row.id))[0]) % runnerInventoryBuckets
	if err := r.addRunnerScope(ctx, runnerInventoryScope, bucket, row.id); err != nil {
		return err
	}
	return r.addRunnerScope(ctx, runnerOwnerScope(row.ownerID), 0, row.id)
}

func (r *RunnersRepo) addRunnerScope(ctx context.Context, scope string, bucket int, id string) error {
	query := "INSERT INTO " + r.scopes + " (scope, bucket, runner_id) VALUES (?, ?, ?)"
	if err := r.session.QueryWithContext(ctx, query, scope, bucket, id).Consistency(gocql.LocalQuorum).Idempotent(true).Exec(); err != nil {
		return catalogFailure(ctx, "could not prepare ScyllaDB execution Runner candidate")
	}
	return nil
}

func (r *RunnersRepo) runnerScopeIDs(ctx context.Context, scope string, bucket int) ([]string, error) {
	query := "SELECT runner_id FROM " + r.scopes + " WHERE scope = ? AND bucket = ?"
	rows := r.session.QueryWithContext(ctx, query, scope, bucket).Consistency(gocql.LocalQuorum).PageSize(projectPageSize).Iter()
	var ids []string
	for {
		var id string
		if !rows.Scan(&id) {
			break
		}
		if validRunnerID(id) {
			ids = append(ids, id)
		}
	}
	if err := rows.Close(); err != nil {
		return nil, catalogFailure(ctx, "could not read ScyllaDB execution Runner candidates")
	}
	return ids, nil
}

// SetRunnerSharedProjects replaces the owner-managed grants. The project
// memberships are read serially before publication and again at use time.
func (r *RunnersRepo) SetRunnerSharedProjects(id string, userID int64, projectIDs []string) error {
	if userID <= 0 {
		return runnerstore.ErrShareForbidden
	}
	ids := runnerstore.CanonicalProjectIDs(projectIDs)
	if ids == nil {
		ids = []string{}
	}
	for _, project := range ids {
		if !validProjectID(project) {
			return apperr.New(apperr.Invalid, "无效的共享项目标识")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	id = strings.TrimSpace(id)
	if live, err := r.runnerOwnerActive(ctx, userID); err != nil || !live {
		if err != nil {
			return err
		}
		return runnerstore.ErrShareForbidden
	}
	for range maxRunnerCASAttempts {
		current, err := r.readRunnerForChange(ctx, id, true)
		if err != nil {
			return err
		}
		if current.state != runnerRegistryActive || current.ownerID != userID {
			return runnerstore.ErrShareForbidden
		}
		projects, err := r.projects.readMemberships(ctx, ids)
		if err != nil {
			return err
		}
		for _, projectID := range ids {
			if !runnerstore.WritableProject(projects[projectID], projectID, userID) {
				return runnerstore.ErrProjectDenied
			}
		}
		if slices.Equal(current.shares, ids) {
			return nil
		}
		for _, projectID := range ids {
			if !slices.Contains(current.shares, projectID) {
				if err := r.addRunnerScope(ctx, runnerProjectScope(projectID), 0, id); err != nil {
					return err
				}
			}
		}
		next := current
		next.shares = ids
		if err := advanceRunnerRow(&next, time.Now().UnixMilli()); err != nil {
			return err
		}
		applied, err := r.writeRunner(ctx, current, next, "", []string{"shares"})
		if applied || err != nil {
			return err
		}
	}
	return runnerstore.ErrRegistrationConflict
}

func (r *RunnersRepo) ProjectWritableBy(projectID string, userID int64) bool {
	if userID <= 0 {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	if live, err := r.runnerOwnerActive(ctx, userID); err != nil || !live {
		return false
	}
	project, found, err := r.projects.readMembership(ctx, projectID)
	return err == nil && found && runnerstore.WritableProject(project, projectID, userID)
}

func (r *RunnersRepo) CanUseRunner(runner domain.Runner, projectID string, userID int64) bool {
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	view, found, err := r.currentRunnerView(ctx, runner.ID, projectID, userID)
	return err == nil && found && (view.CanUseInProject || projectID == "" && view.OwnerUserID == userID)
}

// CheckRunnerWorkspaceSession verifies the current share and owner membership
// before giving the original Runner a persisted project's checkpoint bytes.
func (r *RunnersRepo) CheckRunnerWorkspaceSession(ctx context.Context, runnerID, hash, projectID string) (bool, error) {
	canonical, valid := runnerDigest(hash)
	if !valid || !validProjectID(projectID) {
		return false, nil
	}
	for range maxRunnerCASAttempts {
		row, err := r.readRunner(ctx, runnerID, true)
		if errors.Is(err, runnerstore.ErrNotFound) {
			return false, nil
		}
		if err != nil || !row.authorizedSession(canonical) {
			return false, err
		}
		project, found, err := r.projects.readMembership(ctx, projectID)
		if err != nil || !found || !runnerstore.SharedByWritableOwner(row.runner(), project) {
			return false, err
		}
		live, err := r.runnerOwnerActive(ctx, row.ownerID)
		if err != nil || !live {
			return false, err
		}
		latest, err := r.readRunner(ctx, runnerID, false)
		if errors.Is(err, runnerstore.ErrNotFound) {
			return false, nil
		}
		if err != nil || !latest.authorizedSession(canonical) {
			return false, err
		}
		if latest.version == row.version && latest.operation == row.operation {
			return true, nil
		}
	}
	return false, runnerstore.ErrRegistrationConflict
}

func (r *RunnersRepo) CanUseConversationRunner(runner domain.Runner, projectID string, userID int64) bool {
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	view, found, err := r.currentRunnerView(ctx, runner.ID, projectID, userID)
	return err == nil && found && view.CanUseInConversation
}

// Read the Runner revision around the project and identity checks. A
// concurrently revoked Runner grant cannot be combined with a subsequently
// added project member as though the two had overlapped.
func (r *RunnersRepo) currentRunnerView(ctx context.Context, id, projectID string, userID int64) (runnerstore.RunnerProjectView, bool, error) {
	var zero runnerstore.RunnerProjectView
	if userID <= 0 {
		return zero, false, nil
	}
	for range maxRunnerCASAttempts {
		row, err := r.readRunner(ctx, id, true)
		if errors.Is(err, runnerstore.ErrNotFound) {
			return zero, false, nil
		}
		if err != nil || row.state != runnerRegistryActive || row.ownerID <= 0 {
			return zero, false, err
		}
		owned, candidate := row.ownerID == userID, slices.Contains(row.shares, projectID)
		if !owned && !candidate {
			return zero, false, nil
		}
		if live, err := r.runnerOwnerActive(ctx, userID); !live || err != nil {
			return zero, false, err
		}
		if !owned {
			if live, err := r.runnerOwnerActive(ctx, row.ownerID); !live || err != nil {
				return zero, false, err
			}
		}
		var writable, share bool
		if projectID != "" {
			project, found, err := r.projects.readMembership(ctx, projectID)
			if err != nil {
				return zero, false, err
			}
			writable = found && runnerstore.WritableProject(project, projectID, userID)
			share = candidate && writable && runnerstore.WritableProject(project, projectID, row.ownerID)
		}
		if !owned && !share {
			return zero, false, nil
		}
		current, err := r.readRunner(ctx, id, false)
		if errors.Is(err, runnerstore.ErrNotFound) {
			return zero, false, nil
		}
		if err != nil {
			return zero, false, err
		}
		if current.state != runnerRegistryActive {
			return zero, false, nil
		}
		if current.version != row.version || current.operation != row.operation {
			continue
		}
		runner := domain.PublicRunner(row.runner())
		if !owned {
			runner.SharedProjectIDs, runner.LoginModels, runner.Labels = nil, nil, nil
			for i := range runner.Runtimes {
				runner.Runtimes[i].BinaryPath = ""
				runner.Runtimes[i].AuthMode = domain.RuntimeAuthPersonal
			}
		}
		return runnerstore.RunnerProjectView{Runner: runner, CanUseInProject: share,
			SupportsConversation: runner.SupportsConversationCLI(), CanUseInConversation: runnerstore.CanUseInConversation(projectID, owned, share, writable)}, true, nil
	}
	return zero, false, runnerstore.ErrRegistrationConflict
}

func (r *RunnersRepo) RunnersForUser(userID int64, projectID string) []runnerstore.RunnerProjectView {
	out := []runnerstore.RunnerProjectView{}
	if userID <= 0 {
		return out
	}
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	ids, err := r.runnerScopeIDs(ctx, runnerOwnerScope(userID), 0)
	if err != nil {
		return out
	}
	if projectID != "" && r.ProjectWritableBy(projectID, userID) {
		shared, err := r.runnerScopeIDs(ctx, runnerProjectScope(projectID), 0)
		if err != nil {
			return out
		}
		ids = append(ids, shared...)
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(projectReadParallelism)
	views := make([]runnerstore.RunnerProjectView, len(ids))
	for i, id := range ids {
		group.Go(func() error {
			view, found, err := r.currentRunnerView(ctx, id, projectID, userID)
			if found {
				views[i] = view
			}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return out
	}
	for _, view := range views {
		if view.ID != "" {
			out = append(out, view)
		}
	}
	return out
}

// Runners is an operator inventory; user-facing selection uses project and
// owner candidates with authoritative role validation.
func (r *RunnersRepo) Runners() []domain.Runner {
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	out := []domain.Runner{}
	for bucket := range runnerInventoryBuckets {
		ids, err := r.runnerScopeIDs(ctx, runnerInventoryScope, bucket)
		if err != nil {
			return []domain.Runner{}
		}
		for _, id := range ids {
			row, err := r.readRunner(ctx, id, true)
			if errors.Is(err, runnerstore.ErrNotFound) || err == nil && row.state == runnerRegistryRevoked {
				continue
			}
			if err != nil {
				return []domain.Runner{}
			}
			out = append(out, domain.PublicRunner(row.runner()))
		}
	}
	slices.SortFunc(out, func(a, b domain.Runner) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), strings.Compare(a.ID, b.ID))
	})
	return out
}
