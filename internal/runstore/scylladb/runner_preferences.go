// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/runnerstore"

	"github.com/gocql/gocql"
)

var _ runnerstore.Preferences = (*RunnersRepo)(nil)

// A preference belongs to the account revision. The empty project key is
// personal. A preference grants no access to the Runner or to any project.
type runnerPreference struct {
	RunnerID    string `json:"runnerId,omitempty"`
	Mode        string `json:"mode,omitempty"`
	UpdatedAtNS int64  `json:"updatedAtNs"`
}

func (r *RunnersRepo) SelectRunnerPreference(userID int64, projectID, runnerID, mode string, now time.Time) error {
	if userID <= 0 {
		return runnerstore.ErrPersonalSelection
	}
	if projectID != "" && !validProjectID(projectID) {
		return runnerstore.ErrProjectDenied
	}
	if err := runnerstore.ValidatePreferenceTarget(projectID, runnerID, mode); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()

	var accountIdentity gocql.UUID
	for range accountWriteLimit {
		account, err := r.accounts.readAccount(ctx, userID, false)
		if err != nil {
			return err
		}
		if account.state != accountActive || accountIdentity != (gocql.UUID{}) && accountIdentity != account.nonce {
			return runnerstore.ErrPersonalSelection
		}
		accountIdentity = account.nonce
		if err := r.checkPreferenceSelection(ctx, userID, projectID, runnerID); err != nil {
			return err
		}
		prefs := account.profile.RunnerPreferences
		current, exists := prefs[projectID]
		if runnerID == "" && mode == "" {
			if !exists {
				return nil
			}
			delete(prefs, projectID)
		} else {
			if exists && current.RunnerID == runnerID && current.Mode == mode {
				return nil
			}
			if prefs == nil {
				prefs = make(map[string]runnerPreference)
				account.profile.RunnerPreferences = prefs
			}
			prefs[projectID] = runnerPreference{RunnerID: runnerID, Mode: mode, UpdatedAtNS: now.UnixNano()}
		}
		written, err := r.accounts.writeAccount(ctx, account, false)
		if err != nil || written {
			return err
		}
	}
	return apperr.New(apperr.Conflict, "执行机器偏好已更改，请重试")
}

func (r *RunnersRepo) checkPreferenceSelection(ctx context.Context, userID int64, projectID, runnerID string) error {
	if runnerID == "" {
		if projectID == "" {
			return nil
		}
		allowed, err := r.preferenceProjectWritable(ctx, userID, projectID)
		if err == nil && !allowed {
			return runnerstore.ErrProjectDenied
		}
		return err
	}
	view, found, err := r.currentRunnerView(ctx, runnerID, projectID, userID)
	if err != nil {
		return err
	}
	if projectID != "" {
		if !found || !view.CanUseInProject {
			return runnerstore.ErrProjectDenied
		}
	} else if !found || view.OwnerUserID != userID {
		return runnerstore.ErrPersonalSelection
	}
	return runnerstore.ValidateSelectableRunner(view.Runner)
}

func (r *RunnersRepo) preferenceProjectWritable(ctx context.Context, userID int64, projectID string) (bool, error) {
	project, found, err := r.projects.readMembership(ctx, projectID)
	return found && runnerstore.WritableProject(project, projectID, userID), err
}

func (r *RunnersRepo) ResolveRunnerDefaults(userID int64, projectID string) runnerstore.RunnerDefaults {
	return r.resolveRunnerDefaults(userID, projectID, false)
}

func (r *RunnersRepo) ResolveConversationRunnerDefaults(userID int64, projectID string) runnerstore.RunnerDefaults {
	return r.resolveRunnerDefaults(userID, projectID, true)
}

func (r *RunnersRepo) resolveRunnerDefaults(userID int64, projectID string, conversation bool) runnerstore.RunnerDefaults {
	var defaults runnerstore.RunnerDefaults
	if userID <= 0 || projectID != "" && !validProjectID(projectID) {
		return defaults
	}
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	account, err := r.accounts.readAccount(ctx, userID, false)
	if err != nil || account.state != accountActive {
		return defaults
	}
	prefs := account.profile.RunnerPreferences
	personalID := prefs[""].RunnerID
	if personalID != "" {
		view, found, err := r.currentRunnerView(ctx, personalID, "", userID)
		if err != nil {
			return runnerstore.RunnerDefaults{}
		}
		if found && view.OwnerUserID == userID {
			defaults.PersonalRunnerID = view.ID
			if projectID == "" && (!conversation || view.SupportsConversation) {
				defaults.Runner = view.Runner
			}
		}
	}
	if projectID == "" {
		return defaults
	}
	saved := prefs[projectID]
	if saved.Mode != "" {
		allowed, err := r.preferenceProjectWritable(ctx, userID, projectID)
		if err != nil {
			return runnerstore.RunnerDefaults{}
		}
		if allowed {
			defaults.ProjectRunnerMode = saved.Mode
			return defaults
		}
	}
	if saved.RunnerID != "" {
		view, found, err := r.currentRunnerView(ctx, saved.RunnerID, projectID, userID)
		if err != nil {
			return runnerstore.RunnerDefaults{}
		}
		if found && view.CanUseInProject {
			defaults.ProjectRunnerID = view.ID
			if !conversation || view.SupportsConversation {
				defaults.Runner = view.Runner
				return defaults
			}
		}
	}
	if defaults.PersonalRunnerID != "" {
		view, found, err := r.currentRunnerView(ctx, defaults.PersonalRunnerID, projectID, userID)
		if err != nil {
			return runnerstore.RunnerDefaults{}
		}
		if found && ((!conversation && view.CanUseInProject) || (conversation && view.CanUseInConversation && view.SupportsConversation)) {
			defaults.Runner = view.Runner
		}
	}
	return defaults
}
