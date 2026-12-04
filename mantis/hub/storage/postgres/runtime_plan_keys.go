// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/hmac"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type runtimePlanKeys struct {
	keyring        *storage.ContentKeyring
	project, scope string
}

const runtimePlanKeyNamespace = "mantis-postgres-plan/v1:"

func (s *Schema) runtimePlanKeys(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, recordActive bool) (runtimePlanKeys, error) {
	r, err := s.contentKeys()
	if err != nil {
		return runtimePlanKeys{}, err
	}
	keys := runtimePlanKeys{keyring: r, project: key.Project, scope: runtimePlanKeyNamespace + key.Tenant}
	rows, err := tx.Query(ctx, `SELECT key_id,verification_tag FROM mantis.plan_content_keys WHERE tenant_id=$1 AND project_id=$2`, key.Tenant, key.Project)
	if err != nil {
		return runtimePlanKeys{}, err
	}
	for rows.Next() {
		var id string
		var tag []byte
		if err := rows.Scan(&id, &tag); err != nil {
			rows.Close()
			return runtimePlanKeys{}, err
		}
		known, err := r.VerificationTag(id, keys.scope)
		if err != nil || !hmac.Equal(known, tag) {
			rows.Close()
			return runtimePlanKeys{}, errors.New("the Hub content keyring does not match the PostgreSQL project")
		}
	}
	if err := rows.Err(); err != nil {
		return runtimePlanKeys{}, err
	}
	if !recordActive {
		return keys, nil
	}
	id := r.ActiveID()
	tag, err := r.VerificationTag(id, keys.scope)
	if err != nil {
		return runtimePlanKeys{}, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO mantis.plan_content_keys(tenant_id,project_id,key_id,verification_tag) VALUES($1,$2,$3,$4)
		ON CONFLICT DO NOTHING`, key.Tenant, key.Project, id, tag)
	return keys, err
}

func (p runtimePlanKeys) seal(body []byte, coordinates ...string) ([]byte, error) {
	binding, err := json.Marshal(coordinates)
	if err != nil {
		return nil, err
	}
	return p.keyring.Seal(p.scope, p.project, binding, body)
}

func (p runtimePlanKeys) open(body []byte, coordinates ...string) ([]byte, error) {
	binding, err := json.Marshal(coordinates)
	if err != nil {
		return nil, err
	}
	return p.keyring.Open(p.scope, p.project, binding, body)
}
