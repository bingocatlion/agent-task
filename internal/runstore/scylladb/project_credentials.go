// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"

	"github.com/gocql/gocql"
)

const (
	credentialMetadataLimit = 256 << 10
	credentialValuesLimit   = 4 << 20
)

var (
	_ projectcredentialstore.Store      = (*ProjectCredentialsRepo)(nil)
	_ projectcredentialstore.ActorStore = (*ProjectCredentialsRepo)(nil)

	errProjectCredentialData = errors.New("无效的项目凭据存储记录")
)

// ProjectCredentialsRepo reads credential state in the same serial snapshot
// as the project roster and uses the project authority to fence every write.
type ProjectCredentialsRepo struct {
	projects *ProjectsRepo
	accounts *AccountsRepo
}

func OpenProjectCredentialsRepo(ctx context.Context, session *gocql.Session, keyspace string, projects *ProjectsRepo, accounts *AccountsRepo) (*ProjectCredentialsRepo, error) {
	if projects == nil || accounts == nil || projects.session != session || accounts.session != session ||
		projects.projects != qualifiedTable(keyspace, projectTable) || accounts.table != qualifiedTable(keyspace, accountsTable) {
		return nil, errors.New("ScyllaDB project credentials require execution projects and accounts in the same keyspace")
	}
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < 5 || audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB project credentials require a current execution catalog")
	}
	return &ProjectCredentialsRepo{projects: projects, accounts: accounts}, nil
}

type projectCredentialSnapshot struct {
	project  projectRecord
	metadata map[string]domain.ProjectCredential
	values   map[string][]byte
}

func (r *ProjectCredentialsRepo) snapshot(ctx context.Context, projectID string, actor *projectcredentialstore.Actor,
	manage, includeValues bool,
) (projectCredentialSnapshot, error) {
	columns := projectCredentialMetadataColumn
	if includeValues {
		columns |= projectCredentialValuesColumn
	}
	project, found, err := r.projects.readRecordWith(ctx, projectID, columns)
	if err != nil {
		return projectCredentialSnapshot{}, err
	}
	if !found || !project.archived.IsZero() {
		return projectCredentialSnapshot{}, projectcredentialstore.ErrUnavailable
	}
	if err := r.authorizeCredentialActor(ctx, project, actor, manage); err != nil {
		return projectCredentialSnapshot{}, err
	}
	snapshot := projectCredentialSnapshot{
		project: project, metadata: make(map[string]domain.ProjectCredential), values: make(map[string][]byte),
	}
	if len(project.credentialMetadata) != 0 {
		if len(project.credentialMetadata) > credentialMetadataLimit ||
			json.Unmarshal(project.credentialMetadata, &snapshot.metadata) != nil || snapshot.metadata == nil {
			return projectCredentialSnapshot{}, errProjectCredentialData
		}
		for id, item := range snapshot.metadata {
			if !validCredentialMetadata(projectID, id, item) {
				return projectCredentialSnapshot{}, errProjectCredentialData
			}
		}
	}
	if includeValues {
		if len(project.credentialValues) != 0 && (len(project.credentialValues) > credentialValuesLimit ||
			json.Unmarshal(project.credentialValues, &snapshot.values) != nil || snapshot.values == nil) {
			return projectCredentialSnapshot{}, errProjectCredentialData
		}
		if len(snapshot.values) != len(snapshot.metadata) {
			return projectCredentialSnapshot{}, errProjectCredentialData
		}
		for id := range snapshot.metadata {
			if len(snapshot.values[id]) == 0 {
				return projectCredentialSnapshot{}, errProjectCredentialData
			}
		}
	}
	return snapshot, nil
}

func validCredentialMetadata(projectID, id string, item domain.ProjectCredential) bool {
	if item.ID != id || !validProjectID(id) || item.ProjectID != projectID || strings.TrimSpace(item.Name) != item.Name || item.UpdatedAt.IsZero() {
		return false
	}
	input := domain.ProjectCredentialInput{Name: item.Name, Kind: item.Kind}
	for _, variable := range item.Variables {
		input.Fields = append(input.Fields, domain.ProjectCredentialVariableInput{Name: variable})
	}
	return input.Validate() == nil
}

func (r *ProjectCredentialsRepo) authorizeCredentialActor(ctx context.Context, project projectRecord,
	actor *projectcredentialstore.Actor, manage bool,
) error {
	if actor == nil {
		return nil
	}
	if actor.UserID <= 0 || actor.UserID > maxAccountID {
		return projectcredentialstore.ErrForbidden
	}
	// Account state has its own serial read and is rechecked on each
	// mutation attempt. The project LWT can fence roster/archive changes
	// and cannot also compare account state in a separate partition.
	account, err := r.accounts.readAccount(ctx, actor.UserID, false)
	if err != nil {
		return err
	}
	if account.state != accountActive {
		return projectcredentialstore.ErrForbidden
	}
	admin := actor.AllowlistedAdmin || actor.PlatformAdmin && domain.IsPlatformAdmin(account.identity())
	use, canManage := domain.ProjectCredentialAccess(project.membership(), actor.UserID, admin)
	if !use || manage && !canManage {
		return projectcredentialstore.ErrForbidden
	}
	return nil
}

func compareProjectCredentialNames(a, b domain.ProjectCredential) int {
	return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
}

func (r *ProjectCredentialsRepo) ProjectCredentials(ctx context.Context, projectID string) ([]domain.ProjectCredential, error) {
	return r.listCredentials(ctx, projectID, nil)
}

func (r *ProjectCredentialsRepo) ProjectCredentialsForActor(ctx context.Context, projectID string, actor projectcredentialstore.Actor) ([]domain.ProjectCredential, error) {
	return r.listCredentials(ctx, projectID, &actor)
}

func (r *ProjectCredentialsRepo) listCredentials(ctx context.Context, projectID string, actor *projectcredentialstore.Actor) ([]domain.ProjectCredential, error) {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	current, err := r.snapshot(ctx, projectID, actor, false, false)
	if err != nil {
		return nil, err
	}
	items := make([]domain.ProjectCredential, 0, len(current.metadata))
	for _, item := range current.metadata {
		items = append(items, item)
	}
	slices.SortFunc(items, compareProjectCredentialNames)
	return items, nil
}

func (r *ProjectCredentialsRepo) ValidateWorkflowCredentialBindings(ctx context.Context, workflow domain.WorkflowDefinition) error {
	_, err := r.ProjectCredentialVariableNames(ctx, workflow.ProjectID, workflow.ProjectCredentialIDs)
	return err
}

func (r *ProjectCredentialsRepo) ProjectCredentialVariableNames(ctx context.Context, projectID string, ids []string) ([]string, error) {
	return r.credentialNames(ctx, projectID, ids, nil)
}

func (r *ProjectCredentialsRepo) ProjectCredentialVariableNamesForActor(ctx context.Context, projectID string, ids []string, actor projectcredentialstore.Actor) ([]string, error) {
	return r.credentialNames(ctx, projectID, ids, &actor)
}

func (r *ProjectCredentialsRepo) credentialNames(ctx context.Context, projectID string, ids []string, actor *projectcredentialstore.Actor) ([]string, error) {
	items, _, err := r.selectCredentials(ctx, projectID, ids, actor, true, false)
	if err != nil {
		return nil, err
	}
	return projectcredentialstore.VariableNames(items)
}

func (r *ProjectCredentialsRepo) AvailableProjectCredentialMetadata(ctx context.Context, projectID string, ids []string) ([]domain.ProjectCredential, error) {
	return r.availableCredentialMetadata(ctx, projectID, ids, nil)
}

func (r *ProjectCredentialsRepo) AvailableProjectCredentialMetadataForActor(ctx context.Context, projectID string, ids []string, actor projectcredentialstore.Actor) ([]domain.ProjectCredential, error) {
	return r.availableCredentialMetadata(ctx, projectID, ids, &actor)
}

func (r *ProjectCredentialsRepo) availableCredentialMetadata(ctx context.Context, projectID string, ids []string, actor *projectcredentialstore.Actor) ([]domain.ProjectCredential, error) {
	items, _, err := r.selectCredentials(ctx, projectID, ids, actor, false, false)
	if err != nil {
		return nil, err
	}
	if _, err := projectcredentialstore.VariableNames(items); err != nil {
		return nil, err
	}
	return items, nil
}

func (r *ProjectCredentialsRepo) ResolveProjectCredentialEnv(ctx context.Context, projectID string, ids []string) (map[string]string, error) {
	return r.resolveCredentials(ctx, projectID, ids, nil, true)
}

func (r *ProjectCredentialsRepo) ResolveAvailableProjectCredentialEnv(ctx context.Context, projectID string, ids []string) (map[string]string, error) {
	return r.resolveCredentials(ctx, projectID, ids, nil, false)
}

func (r *ProjectCredentialsRepo) ResolveProjectCredentialEnvForActor(ctx context.Context, projectID string, ids []string,
	actor projectcredentialstore.Actor, strict bool,
) (map[string]string, error) {
	return r.resolveCredentials(ctx, projectID, ids, &actor, strict)
}

func (r *ProjectCredentialsRepo) resolveCredentials(ctx context.Context, projectID string, ids []string,
	actor *projectcredentialstore.Actor, strict bool,
) (map[string]string, error) {
	items, ciphertext, err := r.selectCredentials(ctx, projectID, ids, actor, strict, true)
	if err != nil {
		return nil, err
	}
	rows := make([]projectcredentialstore.SealedCredential, 0, len(items))
	for _, item := range items {
		rows = append(rows, projectcredentialstore.SealedCredential{Metadata: item, Ciphertext: ciphertext[item.ID]})
	}
	env, err := projectcredentialstore.Environment(rows)
	if err != nil {
		return nil, err
	}
	expected := 0
	for _, item := range items {
		expected += len(item.Variables)
		for _, name := range item.Variables {
			if _, exists := env[name]; !exists {
				return nil, errProjectCredentialData
			}
		}
	}
	if len(env) != expected {
		return nil, errProjectCredentialData
	}
	return env, nil
}

func (r *ProjectCredentialsRepo) selectCredentials(ctx context.Context, projectID string, ids []string,
	actor *projectcredentialstore.Actor, strict, includeValues bool,
) ([]domain.ProjectCredential, map[string][]byte, error) {
	if len(ids) == 0 {
		return []domain.ProjectCredential{}, nil, nil
	}
	if err := projectcredentialstore.BindingIDs(ids); err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	current, err := r.snapshot(ctx, projectID, actor, false, includeValues)
	if err != nil {
		return nil, nil, err
	}
	items := make([]domain.ProjectCredential, 0, len(ids))
	for _, id := range ids {
		item, exists := current.metadata[id]
		if !exists || item.Disabled {
			if strict {
				return nil, nil, projectcredentialstore.ErrUnavailable
			}
			continue
		}
		items = append(items, item)
	}
	slices.SortFunc(items, compareProjectCredentialNames)
	return items, current.values, nil
}
