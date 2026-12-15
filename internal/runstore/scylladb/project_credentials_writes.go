// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"math"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"

	"github.com/gocql/gocql"
)

func credentialsConflict() error {
	return apperr.New(apperr.Conflict, "项目凭据正在变更，请刷新后重试")
}

func (r *ProjectCredentialsRepo) SaveProjectCredential(ctx context.Context, projectID, id string, create bool,
	input domain.ProjectCredentialInput,
) (domain.ProjectCredential, error) {
	return r.saveCredential(ctx, projectID, id, create, input, nil)
}

func (r *ProjectCredentialsRepo) SaveProjectCredentialForActor(ctx context.Context, projectID, id string, create bool,
	input domain.ProjectCredentialInput, actor projectcredentialstore.Actor,
) (domain.ProjectCredential, error) {
	return r.saveCredential(ctx, projectID, id, create, input, &actor)
}

func (r *ProjectCredentialsRepo) saveCredential(ctx context.Context, projectID, id string, create bool,
	input domain.ProjectCredentialInput, actor *projectcredentialstore.Actor,
) (domain.ProjectCredential, error) {
	if err := input.Validate(); err != nil {
		return domain.ProjectCredential{}, err
	}
	input.Name = strings.TrimSpace(input.Name)
	var saved domain.ProjectCredential
	change := func(current *projectCredentialSnapshot) error {
		for existingID, item := range current.metadata {
			if existingID != id && strings.EqualFold(item.Name, input.Name) {
				return projectcredentialstore.ErrName
			}
		}
		box, err := projectcredentialstore.Cipher()
		if err != nil {
			return err
		}
		names, ciphertext, err := projectcredentialstore.Seal(box, projectID, id, input, current.values[id])
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		if previous := current.metadata[id].UpdatedAt; !now.After(previous) {
			now = previous.Add(time.Nanosecond)
		}
		saved = domain.ProjectCredential{
			ID: id, ProjectID: projectID, Name: input.Name, Kind: input.Kind,
			Variables: names, Disabled: input.Disabled, UpdatedAt: now,
		}
		current.metadata[id], current.values[id] = saved, ciphertext
		return nil
	}
	if err := r.mutateCredential(ctx, projectID, id, actor, create, change); err != nil {
		return domain.ProjectCredential{}, err
	}
	return saved, nil
}

func (r *ProjectCredentialsRepo) DeleteProjectCredential(ctx context.Context, projectID, id string) error {
	return r.deleteCredential(ctx, projectID, id, nil)
}

func (r *ProjectCredentialsRepo) DeleteProjectCredentialForActor(ctx context.Context, projectID, id string, actor projectcredentialstore.Actor) error {
	return r.deleteCredential(ctx, projectID, id, &actor)
}

func (r *ProjectCredentialsRepo) deleteCredential(ctx context.Context, projectID, id string, actor *projectcredentialstore.Actor) error {
	return r.mutateCredential(ctx, projectID, id, actor, false, func(current *projectCredentialSnapshot) error {
		delete(current.metadata, id)
		delete(current.values, id)
		return nil
	})
}

func (r *ProjectCredentialsRepo) mutateCredential(ctx context.Context, projectID, id string, actor *projectcredentialstore.Actor,
	create bool, change func(*projectCredentialSnapshot) error,
) error {
	if !validProjectID(projectID) || !validProjectID(id) {
		return projectcredentialstore.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	var expectedValue [sha256.Size]byte
	var expectedUpdate time.Time
	reserved := false
	for attempt := range maxProjectCASAttempts {
		current, err := r.snapshot(ctx, projectID, actor, true, true)
		if err != nil {
			return err
		}
		before, exists := current.metadata[id]
		switch {
		case create && exists:
			return projectcredentialstore.ErrName
		case !create && !exists:
			return projectcredentialstore.ErrUnavailable
		case !create:
			observedValue := sha256.Sum256(current.values[id])
			if attempt > 0 && (observedValue != expectedValue || !before.UpdatedAt.Equal(expectedUpdate)) {
				return credentialsConflict()
			}
			expectedValue, expectedUpdate = observedValue, before.UpdatedAt
		}
		if err := change(&current); err != nil {
			return err
		}
		metadata, values, err := encodeProjectCredentials(current)
		if err != nil {
			return err
		}
		if create && !reserved {
			if err := r.reserveCredentialID(ctx, projectID, id); err != nil {
				return err
			}
			reserved = true
		}
		applied, err := r.commitProjectCredentials(ctx, current.project, metadata, values)
		if applied || err != nil {
			return err
		}
	}
	return credentialsConflict()
}

func encodeProjectCredentials(current projectCredentialSnapshot) ([]byte, []byte, error) {
	metadata, err := json.Marshal(current.metadata)
	if err != nil || len(metadata) > credentialMetadataLimit {
		return nil, nil, apperr.New(apperr.Invalid, "项目凭据元数据超过 256 KiB 存储限制")
	}
	values, err := json.Marshal(current.values)
	if err != nil || len(values) > credentialValuesLimit {
		return nil, nil, apperr.New(apperr.Invalid, "项目凭据密文超过 4 MiB 存储限制")
	}
	return metadata, values, nil
}

func (r *ProjectCredentialsRepo) reserveCredentialID(ctx context.Context, projectID, id string) error {
	key := "credential:" + id
	inserted, err := r.projects.reserveProjectResource(ctx, key, projectID)
	if inserted || err != nil {
		return err
	}
	owner, found, err := r.projects.projectResourceProject(ctx, key)
	if err != nil {
		return err
	}
	if !found || owner != projectID {
		return projectcredentialstore.ErrName
	}
	return nil
}

func (r *ProjectCredentialsRepo) commitProjectCredentials(ctx context.Context, current projectRecord, metadata, values []byte) (bool, error) {
	if current.version == math.MaxInt64 {
		return false, credentialsConflict()
	}
	next := current
	next.version++
	var err error
	next.operation, err = gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	query := "UPDATE " + r.projects.projects + " SET credential_metadata = ?, credential_values = ?, project_version = ?, operation_id = ?" +
		" WHERE project_id = ? IF project_version = ? AND operation_id = ?"
	return r.projects.commitProject(ctx, next, query, metadata, values, next.version, next.operation, current.id, current.version, current.operation)
}
