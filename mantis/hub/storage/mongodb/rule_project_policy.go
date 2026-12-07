// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

const ruleOverrideCollection = "project_rule_overrides"

type ruleVariableState struct {
	Name     string `bson:"name"`
	Raw      string `bson:"json"`
	Revision int    `bson:"revision"`
}

type ruleOverrideID struct {
	Scope      projectID `bson:",inline"`
	Repository string    `bson:"repository"`
	Path       string    `bson:"path"`
	Target     string    `bson:"target"`
}

type ruleOverrideDocument struct {
	ID                ruleOverrideID       `bson:"_id"`
	Version           int                  `bson:"version"`
	Author            string               `bson:"author"`
	ModifiedAt        time.Time            `bson:"modified_at"`
	Value             storage.RuleOverride `bson:"value"`
	ModifiedSubmillis int                  `bson:"modified_submillis,omitempty"`
}

// ReadRuntimeRuleVariables returns the Owner's current project variable revision.
func (s *Store) ReadRuntimeRuleVariables(ctx context.Context, key storage.ProjectKey, token string) (storage.ProjectRuleVariables, error) {
	var empty storage.ProjectRuleVariables
	if !validProjectKey(key) {
		return empty, fault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.ProjectRuleVariables, error) {
		if _, err := s.fenceRuleOwner(ctx, key.Tenant, token); err != nil {
			return empty, err
		}
		p, err := s.readProject(ctx, keyForProject(key))
		if err != nil {
			return empty, err
		}
		return projectRuleVariables(p)
	})
}

func projectRuleVariables(p projectState) (storage.ProjectRuleVariables, error) {
	out := storage.ProjectRuleVariables{Project: p.ID.Project, Name: p.ID.Project, Variables: map[string]any{}}
	if p.RuleVars == nil {
		return out, nil
	}
	vars := *p.RuleVars
	if vars.Revision < 1 || !validRuleDisplayName(vars.Name) {
		return storage.ProjectRuleVariables{}, errors.New("MongoDB project rule variables have invalid metadata")
	}
	values, err := decodeRuleSetDefaults(vars.Raw)
	if vars.Name != "" {
		out.Name = vars.Name
	}
	out.Variables, out.Revision = values, vars.Revision
	return out, err
}

func validRuleDisplayName(name string) bool {
	return len(name) <= 256 && utf8.ValidString(name)
}

// WriteRuntimeRuleVariables updates the project revision and audit event together.
func (s *Store) WriteRuntimeRuleVariables(ctx context.Context, key storage.ProjectKey, token string, in storage.ProjectRuleVariablesInput, raw string) (storage.ProjectRuleVariables, error) {
	var empty storage.ProjectRuleVariables
	in.Name = strings.TrimSpace(in.Name)
	if !validProjectKey(key) || in.Project != key.Project || in.ExpectedRevision == nil || *in.ExpectedRevision < 0 ||
		*in.ExpectedRevision == math.MaxInt || !validRuleDisplayName(in.Name) {
		return empty, fault("VALIDATION", "Supply the expected rule variable revision and an optional project name.")
	}
	if _, err := decodeRuleSetDefaults(raw); err != nil {
		return empty, fault("VALIDATION", "Supply project variables as a JSON object up to 32 KiB.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	apply := func(ctx context.Context) (storage.ProjectRuleVariables, error) {
		actor, p, err := s.fenceOwnerProject(ctx, key, token)
		if err != nil {
			return empty, err
		}
		if p.ID != keyForProject(key) {
			return empty, errors.New("MongoDB returned an invalid fenced rule project")
		}
		return in.Record(ctx, credentialReceipts{store: s, tenant: key.Tenant}, raw, func() (storage.ProjectRuleVariables, error) {
			state, err := projectRuleVariables(p)
			if err != nil {
				return empty, err
			}
			if state.Revision != *in.ExpectedRevision {
				return empty, fault("VERSION_CONFLICT", "Project rule variables changed. Read their current revision.")
			}
			p.RuleVars = &ruleVariableState{Name: in.Name, Raw: raw, Revision: state.Revision + 1}
			set := bson.D{{Key: "$set", Value: bson.D{{Key: "rule_variables", Value: p.RuleVars}}}}
			result, err := s.db.Collection(projectCollection).UpdateByID(ctx, p.ID, set)
			if err != nil {
				return empty, err
			}
			if result.MatchedCount != 1 {
				return empty, errors.New("MongoDB fenced rule project disappeared")
			}
			out, err := projectRuleVariables(p)
			if err != nil {
				return empty, err
			}
			return out, s.appendLeaseEvent(ctx, &p, "", actor.ID, "project.rules_changed", "variables")
		})
	}
	if in.RequestID != "" {
		// A committed acknowledgement can be read without taking the project fence.
		// The receipt guard stops a missing key before the mutation callback runs.
		var missing bool
		prior, err := runReceiptSnapshot(ctx, s.db.Client(), func(ctx context.Context) (storage.ProjectRuleVariables, error) {
			out, err := apply(ctx)
			missing = errors.Is(err, errMutationReceiptUnconfirmed)
			if missing {
				return empty, nil
			}
			return out, err
		})
		if err != nil || !missing {
			return prior, err
		}
	}
	return runCredentialMutation(ctx, s, keyForProject(key), in.RequestID, "", apply)
}

// ReadRuntimeRuleOverride resolves the current version with Owner or delegated access.
func (s *Store) ReadRuntimeRuleOverride(ctx context.Context, key storage.ProjectKey, token string, in storage.RuleOverrideQuery) (storage.RuleOverride, error) {
	var empty storage.RuleOverride
	id := ruleOverrideID{Scope: keyForProject(key), Repository: in.RepositoryID, Path: in.LogicalPath, Target: in.Target}
	if in.Project != key.Project || !id.valid() {
		return empty, fault("VALIDATION", "Supply a project, optional repository, logical path and supported target.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuleOverride, error) {
		if _, err := s.authorizeRuleDelegate(ctx, key, token, storage.ProjectRuleResource, key.Project, storage.EditRuleOverride); err != nil {
			return empty, err
		}
		if _, err := s.readProject(ctx, id.Scope); err != nil {
			return empty, err
		}
		if err := s.requireRuleOverrideRepository(ctx, id); err != nil {
			return empty, err
		}
		var row ruleOverrideDocument
		err := s.db.Collection(ruleOverrideCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return empty, fault("NOT_FOUND", "Project rule override not found.")
		}
		if err != nil {
			return empty, err
		}
		if row.ID != id || !row.valid() {
			return empty, errors.New("MongoDB returned inconsistent rule override coordinates")
		}
		out := row.Value
		out.ExpectedVersion = &row.Version
		return out, nil
	})
}

// WriteRuntimeRuleOverride creates or replaces a project or repository override.
func (s *Store) WriteRuntimeRuleOverride(ctx context.Context, key storage.ProjectKey, token string, in storage.RuleOverrideInput, template bool) (storage.RuleOverride, error) {
	var empty storage.RuleOverride
	id := ruleOverrideID{Scope: keyForProject(key), Repository: in.RepositoryID, Path: in.LogicalPath, Target: in.Target}
	if in.Project != key.Project || !id.valid() || in.ExpectedVersion == nil || *in.ExpectedVersion < 0 ||
		*in.ExpectedVersion == math.MaxInt || !validRuleOverrideBody(in.MergeMode, in.Body) {
		return empty, fault("VALIDATION", "Supply a rule override, expected version and valid body.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runCredentialMutation(ctx, s, keyForProject(key), in.RequestID, "", func(ctx context.Context) (storage.RuleOverride, error) {
		actor, err := s.authorizeRuleDelegate(ctx, key, token, storage.ProjectRuleResource, key.Project, storage.EditRuleOverride)
		if err != nil {
			return empty, err
		}
		p, err := s.fenceLeaseProject(ctx, key)
		if err != nil {
			return empty, err
		}
		if p.ID != id.Scope {
			return empty, errors.New("MongoDB returned an invalid fenced rule project")
		}
		if err := s.requireRuleOverrideRepository(ctx, id); err != nil {
			return empty, err
		}
		return in.Record(ctx, credentialReceipts{store: s, tenant: key.Tenant}, actor, digestCredential(token), template, func(in storage.RuleOverrideInput) (storage.RuleOverride, error) {
			out := storage.RuleOverride{RuleOverrideInput: in, Version: *in.ExpectedVersion + 1}
			out.Template = &template
			row := ruleOverrideDocument{ID: id, Version: out.Version, Author: actor.ID, ModifiedAt: p.LeaseClock, Value: out}
			row.Value.ExpectedVersion = nil
			if err := s.saveRuleOverride(ctx, row, *in.ExpectedVersion); err != nil {
				return empty, err
			}
			return out, s.appendLeaseEvent(ctx, &p, "", actor.ID, "project.rules_changed", id.Path)
		})
	})
}

func (s *Store) requireRuleOverrideRepository(ctx context.Context, id ruleOverrideID) error {
	if id.Repository == "" {
		return nil
	}
	return s.requireRuntimeRepository(ctx, repositoryID{Scope: id.Scope, Repo: id.Repository})
}

func (id ruleOverrideID) valid() bool {
	return identifier.MatchString(id.Scope.Tenant) && identifier.MatchString(id.Scope.Project) &&
		(id.Repository == "" || identifier.MatchString(id.Repository)) && id.Path != "." && repoidentity.OpenSpecRoot(id.Path) &&
		(id.Target == "all" || id.Target == "codex" || id.Target == "claude" || id.Target == "cursor")
}

func validRuleOverrideBody(mode, body string) bool {
	if mode == "remove" {
		return body == ""
	}
	return (mode == "append" || mode == "replace") && len(body) <= 64*1024 && utf8.ValidString(body) && strings.TrimSpace(body) != ""
}

func (row ruleOverrideDocument) valid() bool {
	in := row.Value
	return row.Version >= 1 && row.Version == in.Version && in.Project == row.ID.Scope.Project && in.RepositoryID == row.ID.Repository &&
		in.LogicalPath == row.ID.Path && in.Target == row.ID.Target && in.ExpectedVersion == nil && in.RequestID == "" && in.Template != nil &&
		row.Author != "" && !row.ModifiedAt.IsZero() && validRuleSubmillis(row.ModifiedSubmillis) && validRuleOverrideBody(in.MergeMode, in.Body)
}

func (s *Store) saveRuleOverride(ctx context.Context, row ruleOverrideDocument, prior int) error {
	collection := s.db.Collection(ruleOverrideCollection)
	const changed = "The rule override changed. Read its current version before editing."
	if prior == 0 {
		_, err := collection.InsertOne(ctx, row)
		if mongo.IsDuplicateKeyError(err) {
			return fault("VERSION_CONFLICT", changed)
		}
		return err
	}
	filter := bson.D{{Key: "_id", Value: row.ID}, {Key: "version", Value: prior}}
	result, err := collection.ReplaceOne(ctx, filter, row)
	if err == nil && result.MatchedCount != 1 {
		return fault("VERSION_CONFLICT", changed)
	}
	return err
}
