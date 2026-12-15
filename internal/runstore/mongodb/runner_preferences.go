// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const runnerPreferences = "execution_runner_preferences"

type runnerPreferenceID struct {
	UserID    int64  `bson:"user_id"`
	ProjectID string `bson:"project_id"`
}

type runnerPreferenceDoc struct {
	ID            runnerPreferenceID `bson:"_id"`
	RunnerID      string             `bson:"runner_id"`
	SelectionMode string             `bson:"selection_mode"`
	UpdatedAtNS   int64              `bson:"updated_at_ns"`
}

func (r *RunnersRepo) lockWritableRunnerProject(ctx context.Context, projectID string, userID int64) (domain.Project, error) {
	if projectID == "" || userID <= 0 {
		return domain.Project{}, runnerstore.ErrProjectDenied
	}
	projects := ProjectsRepo{db: r.db}
	doc, err := projects.lockProject(ctx, projectID, runnerProjectProjection())
	project := runnerProject(doc)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && !runnerstore.WritableProject(project, projectID, userID) {
		return domain.Project{}, runnerstore.ErrProjectDenied
	}
	return project, err
}

func (r *RunnersRepo) lockActiveRunner(ctx context.Context, id string) (domain.Runner, error) {
	filter := append(idFilter(id), activeRunnerRegistryEntries())
	var doc runnerRegistryDoc
	if err := r.lockRunnerRegistry(ctx, filter, &doc); err != nil {
		return domain.Runner{}, runnerRegistryWriteError(err)
	}
	return doc.runner(), nil
}

// SetRunnerSharedProjects locks the canonical project list before the Runner.
// Preference writers take the same project → Runner → preference order.
func (r *RunnersRepo) SetRunnerSharedProjects(id string, userID int64, projectIDs []string) error {
	id = strings.TrimSpace(id)
	projectIDs = runnerstore.CanonicalProjectIDs(projectIDs)
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		for _, projectID := range projectIDs {
			if _, err := r.lockWritableRunnerProject(ctx, projectID, userID); err != nil {
				return struct{}{}, err
			}
		}
		runner, err := r.lockActiveRunner(ctx, id)
		if err != nil {
			return struct{}{}, err
		}
		if userID <= 0 || runner.OwnerUserID != userID {
			return struct{}{}, runnerstore.ErrShareForbidden
		}
		if err := r.writeRunnerProjects(ctx, id, projectIDs, time.Now()); err != nil {
			return struct{}{}, err
		}
		projects := bson.D{{Key: "$ne", Value: ""}}
		if len(projectIDs) > 0 {
			projects = append(projects, bson.E{Key: "$nin", Value: projectIDs})
		}
		filter := bson.D{{Key: "runner_id", Value: id}, {Key: "_id.project_id", Value: projects}}
		_, err = r.db.Collection(runnerPreferences).DeleteMany(ctx, filter)
		return struct{}{}, err
	})
	return err
}

func (r *RunnersRepo) writeRunnerProjects(ctx context.Context, runnerID string, projects []string, now time.Time) error {
	fields := bson.D{{Key: "shared_project_ids", Value: projects}, {Key: "updated_at_ns", Value: now.UnixNano()}}
	_, err := r.db.Collection(runnerRegistryEntries).UpdateOne(ctx, idFilter(runnerID), bson.D{{Key: "$set", Value: fields}})
	return err
}

// SetOwnedRunnerRunLimit updates the same Runner row fenced by slot
// admission. A lost or transferred registration cannot change the limit.
func (r *RunnersRepo) SetOwnedRunnerRunLimit(ctx context.Context, id string, userID int64, limit int) error {
	if userID <= 0 || limit < 0 || id == "" {
		return runnerstore.ErrShareForbidden
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := append(idFilter(id), activeRunnerRegistryEntries(), bson.E{Key: "owner_user_id", Value: userID})
	fields := bson.D{{Key: "run_limit", Value: limit}, {Key: "updated_at_ns", Value: time.Now().UTC().UnixNano()}}
	result, err := r.db.Collection(runnerRegistryEntries).UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: fields}})
	if err == nil && result.MatchedCount == 0 {
		return runnerstore.ErrShareForbidden
	}
	return err
}

func (r *RunnersRepo) SetDefaultRunner(userID int64, runnerID string, now time.Time) error {
	return r.setRunnerPreference(userID, "", runnerID, "", now, false)
}

func (r *RunnersRepo) SetProjectDefaultRunner(userID int64, projectID, runnerID string) error {
	return r.SetProjectRunnerPreference(userID, projectID, runnerID, "")
}

func (r *RunnersRepo) SetProjectRunnerPreference(userID int64, projectID, runnerID, mode string) error {
	if projectID == "" {
		return runnerstore.ErrProjectDenied
	}
	return r.setRunnerPreference(userID, projectID, runnerID, mode, time.Now(), false)
}

func (r *RunnersRepo) SelectRunnerPreference(userID int64, projectID, runnerID, mode string, now time.Time) error {
	return r.setRunnerPreference(userID, projectID, runnerID, mode, now, true)
}

func (r *RunnersRepo) setRunnerPreference(userID int64, projectID, runnerID, mode string, now time.Time, interactive bool) error {
	runnerID = strings.TrimSpace(runnerID)
	if userID <= 0 {
		if projectID == "" {
			return runnerstore.ErrPersonalSelection
		}
		return runnerstore.ErrProjectDenied
	}
	if err := runnerstore.ValidatePreferenceTarget(projectID, runnerID, mode); err != nil {
		return err
	}
	id := runnerPreferenceID{UserID: userID, ProjectID: projectID}
	if runnerID == "" && mode == "" {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		defer cancel()
		_, err := r.db.Collection(runnerPreferences).DeleteOne(ctx, idFilter(id))
		return err
	}
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		var project domain.Project
		if projectID != "" {
			var err error
			project, err = r.lockWritableRunnerProject(ctx, projectID, userID)
			if err != nil {
				return struct{}{}, err
			}
		}
		if runnerID != "" {
			runner, err := r.lockActiveRunner(ctx, runnerID)
			if err != nil {
				return struct{}{}, err
			}
			if projectID != "" && !runnerstore.SharedByWritableOwner(runner, project) {
				return struct{}{}, runnerstore.ErrProjectDenied
			}
			if interactive {
				if projectID == "" && runner.OwnerUserID != userID {
					return struct{}{}, runnerstore.ErrPersonalSelection
				}
				if err := runnerstore.ValidateSelectableRunner(runner); err != nil {
					return struct{}{}, err
				}
			}
		}
		doc := runnerPreferenceDoc{ID: id, RunnerID: runnerID, SelectionMode: mode, UpdatedAtNS: now.UnixNano()}
		_, err := r.db.Collection(runnerPreferences).ReplaceOne(ctx, idFilter(id), doc, options.Replace().SetUpsert(true))
		if mongo.IsDuplicateKeyError(err) {
			return struct{}{}, errWriteRace
		}
		return struct{}{}, err
	})
	return err
}

func (r *RunnersRepo) readRunnerPreference(ctx context.Context, userID int64, projectID string) (runnerPreferenceDoc, error) {
	var doc runnerPreferenceDoc
	err := r.db.Collection(runnerPreferences).FindOne(ctx, idFilter(runnerPreferenceID{UserID: userID, ProjectID: projectID})).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return runnerPreferenceDoc{}, nil
	}
	return doc, err
}

func (r *RunnersRepo) preferenceRunner(ctx context.Context, id string) (domain.Runner, error) {
	if id == "" {
		return domain.Runner{}, nil
	}
	runner, err := r.findActiveRunner(ctx, id)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Runner{}, nil
	}
	return runner, err
}

func (r *RunnersRepo) personalPreferenceRunner(ctx context.Context, userID int64) (domain.Runner, error) {
	pref, err := r.readRunnerPreference(ctx, userID, "")
	if err != nil {
		return domain.Runner{}, err
	}
	runner, err := r.preferenceRunner(ctx, pref.RunnerID)
	if err == nil && runner.OwnerUserID != userID && runner.OwnerUserID != 0 {
		return domain.Runner{}, nil
	}
	return runner, err
}

func (r *RunnersRepo) projectPreferenceRunner(ctx context.Context, userID int64, project domain.Project, projectID string) (domain.Runner, string, error) {
	if !runnerstore.WritableProject(project, projectID, userID) {
		return domain.Runner{}, "", nil
	}
	pref, err := r.readRunnerPreference(ctx, userID, projectID)
	if err != nil {
		return domain.Runner{}, "", err
	}
	switch pref.SelectionMode {
	case domain.RunnerSelectionModeAuto, domain.RunnerSelectionModePlatform:
		return domain.Runner{}, pref.SelectionMode, nil
	case "":
		runner, err := r.preferenceRunner(ctx, pref.RunnerID)
		if err != nil {
			return domain.Runner{}, "", err
		}
		if runnerstore.SharedByWritableOwner(runner, project) {
			return runner, "", nil
		}
	}
	return domain.Runner{}, "", nil
}

func (r *RunnersRepo) DefaultRunner(userID int64) string {
	if userID <= 0 {
		return ""
	}
	runner, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.Runner, error) {
		return r.personalPreferenceRunner(ctx, userID)
	})
	if err != nil {
		return ""
	}
	return runner.ID
}

func (r *RunnersRepo) ProjectDefaultRunner(userID int64, projectID string) domain.Runner {
	if userID <= 0 || projectID == "" {
		return domain.Runner{}
	}
	runner, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.Runner, error) {
		project, err := r.readRunnerProject(ctx, projectID)
		if err != nil {
			return domain.Runner{}, err
		}
		runner, _, err := r.projectPreferenceRunner(ctx, userID, project, projectID)
		return runner, err
	})
	if err != nil {
		return domain.Runner{}
	}
	return runner
}

func (r *RunnersRepo) ResolveRunnerDefaults(userID int64, projectID string) runnerstore.RunnerDefaults {
	return r.resolveRunnerDefaults(userID, projectID, false)
}

func (r *RunnersRepo) ResolveConversationRunnerDefaults(userID int64, projectID string) runnerstore.RunnerDefaults {
	return r.resolveRunnerDefaults(userID, projectID, true)
}

func (r *RunnersRepo) resolveRunnerDefaults(userID int64, projectID string, conversation bool) runnerstore.RunnerDefaults {
	if userID <= 0 {
		return runnerstore.RunnerDefaults{}
	}
	defaults, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (runnerstore.RunnerDefaults, error) {
		var defaults runnerstore.RunnerDefaults
		project, err := r.readRunnerProject(ctx, projectID)
		if err != nil {
			return defaults, err
		}
		personal, err := r.personalPreferenceRunner(ctx, userID)
		if err != nil {
			return defaults, err
		}
		selected, mode, err := r.projectPreferenceRunner(ctx, userID, project, projectID)
		if err != nil {
			return defaults, err
		}
		defaults.PersonalRunnerID, defaults.ProjectRunnerID, defaults.ProjectRunnerMode = personal.ID, selected.ID, mode
		if mode != "" {
			return defaults, nil
		}
		if selected.ID != "" && (!conversation || selected.SupportsConversationCLI()) {
			defaults.Runner = selected
			return defaults, nil
		}
		if personal.ID != "" && (!conversation || personal.SupportsConversationCLI()) &&
			((!conversation && projectID == "" && personal.OwnerUserID == 0) ||
				currentRunnerUseAllowed(personal, project, projectID, userID, conversation)) {
			defaults.Runner = personal
		}
		return defaults, nil
	})
	if err != nil {
		return runnerstore.RunnerDefaults{}
	}
	return defaults
}

func (r *RunnersRepo) GrantDesktopRunner(projectID, runnerID string, ownerID, serviceID int64) error {
	if ownerID <= 0 || serviceID <= 0 || ownerID == serviceID {
		return runnerstore.ErrProjectDenied
	}
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		project, err := r.lockWritableRunnerProject(ctx, projectID, ownerID)
		if err != nil {
			return struct{}{}, err
		}
		if project.OwnerID != ownerID {
			return struct{}{}, runnerstore.ErrProjectDenied
		}
		runner, err := r.lockActiveRunner(ctx, runnerID)
		if err != nil {
			return struct{}{}, err
		}
		if runner.OwnerUserID != serviceID {
			return struct{}{}, runnerstore.ErrShareForbidden
		}
		now := time.Now()
		if !project.HasWritableMember(serviceID) {
			members := append(project.Members, domain.ProjectMember{UserID: serviceID, Role: domain.ProjectRoleMember})
			roster, err := sortedProjectMembers(members)
			if err != nil {
				return struct{}{}, err
			}
			fields := bson.D{{Key: "members", Value: roster}, {Key: "member_count", Value: len(roster)}, {Key: "updated_at_ns", Value: now.UnixNano()}}
			if _, err := r.db.Collection(projectEntries).UpdateOne(ctx, idFilter(projectID), bson.D{{Key: "$set", Value: fields}}); err != nil {
				return struct{}{}, err
			}
		}
		if slices.Contains(runner.SharedProjectIDs, projectID) {
			return struct{}{}, nil
		}
		projects := runnerstore.CanonicalProjectIDs(append(runner.SharedProjectIDs, projectID))
		return struct{}{}, r.writeRunnerProjects(ctx, runnerID, projects, now)
	})
	return err
}
