package repo

import (
	"errors"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"gorm.io/gorm"
)

var (
	ErrRunnerShareForbidden = runnerstore.ErrShareForbidden
	ErrRunnerProjectDenied  = runnerstore.ErrProjectDenied
)

var _ runnerstore.TeamAccess = (*RunnersRepo)(nil)

type RunnerProjectView = runnerstore.RunnerProjectView
type RunnerDefaults = runnerstore.RunnerDefaults

func (r *RunnersRepo) lockRunner(tx *gorm.DB, id string) (runnerRow, error) {
	var row runnerRow
	err := r.locking(tx).Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return row, ErrRunnerNotFound
	}
	return row, err
}

func (r *RunnersRepo) writableRunnerProject(projectID string, userID int64) (domain.Project, bool) {
	if projectID == "" || userID <= 0 {
		return domain.Project{}, false
	}
	project, err := r.projects.projectWithMembersInTx(r.DB, projectID)
	return project, err == nil && runnerstore.WritableProject(project, projectID, userID)
}

func (r *RunnersRepo) ProjectWritableBy(projectID string, userID int64) bool {
	_, writable := r.writableRunnerProject(projectID, userID)
	return writable
}

// canAssignProjectRun checks current membership and sharing on the admission
// transaction's own connection. A nil runner represents the platform.
func (r *RunnersRepo) canAssignProjectRun(tx *gorm.DB, ec domain.TelemetryContext, runner *domain.Runner) (bool, error) {
	project, err := r.projects.projectWithMembersInTx(tx, ec.ProjectID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !runnerstore.WritableProject(project, ec.ProjectID, ec.ResponsibleUserID) {
		return false, nil
	}
	if runner != nil {
		return runner.ID == ec.ExecutionRunnerID && runnerstore.SharedByWritableOwner(*runner, project), nil
	}
	if ec.ExecutionRunnerID == "" {
		return true, nil
	}
	// A pool-backed platform assignment must still point to an online,
	// platform-owned machine when the slot is granted.
	var row runnerRow
	err = tx.Select("owner_user_id", "status").Where("id = ?", ec.ExecutionRunnerID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	return (row.OwnerUserID == nil || *row.OwnerUserID == 0) && row.Status == domain.RunnerStatusOnline, err
}

func (r *RunnersRepo) CanUseRunner(runner domain.Runner, projectID string, userID int64) bool {
	if projectID == "" {
		return userID > 0 && runner.OwnerUserID == userID
	}
	project, writable := r.writableRunnerProject(projectID, userID)
	return writable && runnerstore.SharedByWritableOwner(runner, project)
}

// CanUseConversationRunner lets a machine owner use it for their own turns
// in a project where they have write access.
func (r *RunnersRepo) CanUseConversationRunner(runner domain.Runner, projectID string, userID int64) bool {
	project, writable := r.writableRunnerProject(projectID, userID)
	owned := userID > 0 && runner.OwnerUserID == userID
	shared := writable && runnerstore.SharedByWritableOwner(runner, project)
	return runnerstore.CanUseInConversation(projectID, owned, shared, writable)
}

func (r *RunnersRepo) RunnersForUser(userID int64, projectID string) []RunnerProjectView {
	project, writable := r.writableRunnerProject(projectID, userID)
	items := r.Runners()
	out := make([]RunnerProjectView, 0, len(items))
	for _, runner := range items {
		owned := userID > 0 && runner.OwnerUserID == userID
		shared := writable && runnerstore.SharedByWritableOwner(runner, project)
		if owned || shared {
			out = append(out, RunnerProjectView{
				Runner:               runner,
				CanUseInProject:      shared,
				CanUseInConversation: runnerstore.CanUseInConversation(projectID, owned, shared, writable),
				SupportsConversation: runner.SupportsConversationCLI(),
			})
		}
	}
	return out
}

// SetRunnerSharedProjects replaces the grant list and clears preferences for
// revoked projects in the same transaction.
func (r *RunnersRepo) SetRunnerSharedProjects(id string, userID int64, projectIDs []string) error {
	projectIDs = runnerstore.CanonicalProjectIDs(projectIDs)
	project := r.scyllaMySQLProjectID
	native := r.mysqlNativeFamily
	nativeAPI := native != nil && native.apiAuthority != nil
	if nativeAPI {
		project = native.proof.ProjectID
	}
	scoped := project != ""
	if scoped && (len(projectIDs) != 1 || projectIDs[0] != project) {
		return runnerstore.ErrProjectDenied
	}
	return r.DB.Transaction(func(tx *gorm.DB) error {
		if nativeAPI {
			if _, err := native.checkPublicationBinding(tx.Statement.Context, tx); err != nil {
				return err
			}
		}
		for _, projectID := range projectIDs {
			if _, err := r.lockWritableRunnerProject(tx, projectID, userID); err != nil {
				return err
			}
		}
		row, err := r.lockRunner(tx, id)
		if err != nil {
			return err
		}
		if userID <= 0 || row.OwnerUserID == nil || *row.OwnerUserID != userID {
			return ErrRunnerShareForbidden
		}
		if err := tx.Model(&runnerRow{}).Where("id = ?", id).Updates(map[string]any{
			"shared_project_ids": jsonBytes(projectIDs),
			"updated_at":         time.Now().UTC(),
		}).Error; err != nil {
			return err
		}
		// The verified candidate has a single project, and this binding
		// retains it. There are no preferences to revoke in this scope.
		if scoped {
			return nil
		}
		revoked := tx.Where("default_runner_id = ?", id)
		if len(projectIDs) > 0 {
			revoked = revoked.Where("project_id NOT IN ?", projectIDs)
		}
		return revoked.Delete(&userProjectRunnerPrefRow{}).Error
	})
}

func (r *RunnersRepo) lockWritableRunnerProject(tx *gorm.DB, projectID string, userID int64) (domain.Project, error) {
	if projectID == "" || userID <= 0 {
		return domain.Project{}, ErrRunnerProjectDenied
	}
	query := r.locking(tx)
	if native := r.mysqlNativeFamily; native != nil && native.apiAuthority != nil {
		query = mysqlNativeFamilyReadLock(tx)
	}
	project, err := r.projects.projectWithMembersInTx(query, projectID)
	if errors.Is(err, gorm.ErrRecordNotFound) || err == nil && !runnerstore.WritableProject(project, projectID, userID) {
		return domain.Project{}, ErrRunnerProjectDenied
	}
	return project, err
}

// ProjectDefaultRunner rechecks both memberships and the grant on each resolution
// so a stale preference cannot allocate a new run on a revoked machine.
func (r *RunnersRepo) ProjectDefaultRunner(userID int64, projectID string) domain.Runner {
	runner, _ := r.projectRunnerPreference(userID, projectID)
	return runner
}

func (r *RunnersRepo) projectRunnerPreference(userID int64, projectID string) (domain.Runner, string) {
	project, writable := r.writableRunnerProject(projectID, userID)
	if !writable {
		return domain.Runner{}, ""
	}
	var pref userProjectRunnerPrefRow
	if err := r.DB.Where("user_id = ? AND project_id = ?", userID, projectID).Take(&pref).Error; err != nil {
		return domain.Runner{}, ""
	}
	switch pref.SelectionMode {
	case domain.RunnerSelectionModeAuto, domain.RunnerSelectionModePlatform:
		return domain.Runner{}, pref.SelectionMode
	}
	runner, ok := r.Runner(pref.DefaultRunnerID)
	if !ok || !runnerstore.SharedByWritableOwner(runner, project) {
		return domain.Runner{}, ""
	}
	return runner, ""
}

// ResolveRunnerDefaults chooses the effective machine and returns the preference
// IDs used by the machine settings, even when a project cannot use the personal default.
func (r *RunnersRepo) ResolveRunnerDefaults(userID int64, projectID string) RunnerDefaults {
	return r.resolveRunnerDefaults(userID, projectID, false)
}

// ResolveConversationRunnerDefaults applies the conversation runtime requirement
// while preserving the saved preference IDs used by the machine settings.
func (r *RunnersRepo) ResolveConversationRunnerDefaults(userID int64, projectID string) RunnerDefaults {
	return r.resolveRunnerDefaults(userID, projectID, true)
}

func (r *RunnersRepo) resolveRunnerDefaults(userID int64, projectID string, conversation bool) RunnerDefaults {
	defaults := RunnerDefaults{PersonalRunnerID: r.DefaultRunner(userID)}
	runner, mode := r.projectRunnerPreference(userID, projectID)
	if mode != "" {
		// Both modes suppress the personal fallback. Conversations use the
		// platform even when SOPs in the same project are assigned automatically.
		defaults.ProjectRunnerMode = mode
		return defaults
	}
	if runner.ID != "" {
		defaults.ProjectRunnerID = runner.ID
		if !conversation || runner.SupportsConversationCLI() {
			defaults.Runner = runner
			return defaults
		}
	}
	if defaults.PersonalRunnerID == "" {
		return defaults
	}
	if runner, ok := r.Runner(defaults.PersonalRunnerID); ok {
		// A personal LOOP can still use a legacy ownerless default.
		switch {
		case conversation:
			if runner.SupportsConversationCLI() && r.CanUseConversationRunner(runner, projectID, userID) {
				defaults.Runner = runner
			}
		case (projectID == "" && runner.OwnerUserID == 0) || r.CanUseRunner(runner, projectID, userID):
			defaults.Runner = runner
		}
	}
	return defaults
}

func (r *RunnersRepo) SetProjectDefaultRunner(userID int64, projectID, runnerID string) error {
	return r.SetProjectRunnerPreference(userID, projectID, runnerID, "")
}

func (r *RunnersRepo) SetProjectRunnerPreference(userID int64, projectID, runnerID, mode string) error {
	return r.setProjectRunnerPreference(userID, projectID, runnerID, mode, false)
}

func (r *RunnersRepo) setProjectRunnerPreference(userID int64, projectID, runnerID, mode string, interactive bool) error {
	if userID <= 0 || projectID == "" {
		return ErrRunnerProjectDenied
	}
	if mode == "" && runnerID == "" {
		return r.DB.Where("user_id = ? AND project_id = ?", userID, projectID).Delete(&userProjectRunnerPrefRow{}).Error
	}
	if err := runnerstore.ValidatePreferenceTarget(projectID, runnerID, mode); err != nil {
		return err
	}
	return r.DB.Transaction(func(tx *gorm.DB) error {
		project, err := r.lockWritableRunnerProject(tx, projectID, userID)
		if err != nil {
			return err
		}
		if runnerID != "" {
			row, err := r.lockRunner(tx, runnerID)
			if err != nil {
				return err
			}
			runner := runnerFromRow(row)
			if !runnerstore.SharedByWritableOwner(runner, project) {
				return ErrRunnerProjectDenied
			}
			if interactive {
				if err := runnerstore.ValidateSelectableRunner(runner); err != nil {
					return err
				}
			}
		}
		return upsert(tx, "user_project_runner_prefs", map[string]any{
			"user_id": userID, "project_id": projectID, "default_runner_id": runnerID, "selection_mode": mode,
		})
	})
}

func (r *RunnersRepo) SelectRunnerPreference(userID int64, projectID, runnerID, mode string, now time.Time) error {
	if projectID != "" {
		return r.setProjectRunnerPreference(userID, projectID, runnerID, mode, true)
	}
	if err := runnerstore.ValidatePreferenceTarget(projectID, runnerID, mode); err != nil {
		return err
	}
	if userID <= 0 {
		return runnerstore.ErrPersonalSelection
	}
	if runnerID == "" {
		return r.SetDefaultRunner(userID, "", now)
	}
	return r.DB.Transaction(func(tx *gorm.DB) error {
		row, err := r.lockRunner(tx, runnerID)
		if err != nil {
			return err
		}
		runner := runnerFromRow(row)
		if runner.OwnerUserID != userID {
			return runnerstore.ErrPersonalSelection
		}
		if err := runnerstore.ValidateSelectableRunner(runner); err != nil {
			return err
		}
		return upsert(tx, "user_runner_prefs", map[string]any{
			"user_id": userID, "default_runner_id": runnerID, "updated_at": timePtr(now),
		})
	})
}

// GrantDesktopRunner authorizes the installed Hub's service identity and
// shares its Runner in one transaction. The project owner initiates the grant.
func (r *RunnersRepo) GrantDesktopRunner(projectID, runnerID string, ownerID, serviceID int64) error {
	if ownerID <= 0 || serviceID <= 0 || ownerID == serviceID {
		return ErrRunnerProjectDenied
	}
	return r.DB.Transaction(func(tx *gorm.DB) error {
		if err := r.projects.grantDesktopProjectMember(r.locking(tx), projectID, ownerID, serviceID); err != nil {
			return err
		}
		row, err := r.lockRunner(tx, runnerID)
		if err != nil {
			return err
		}
		if row.OwnerUserID == nil || *row.OwnerUserID != serviceID {
			return ErrRunnerShareForbidden
		}
		projectIDs := runnerFromRow(row).SharedProjectIDs
		if slices.Contains(projectIDs, projectID) {
			return nil
		}
		projectIDs = append(projectIDs, projectID)
		slices.Sort(projectIDs)
		return tx.Model(&runnerRow{}).Where("id = ?", runnerID).Updates(map[string]any{
			"shared_project_ids": jsonBytes(projectIDs),
			"updated_at":         time.Now().UTC(),
		}).Error
	})
}
