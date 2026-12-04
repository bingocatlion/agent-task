// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"mantis.local/mantis/hub/storage"
)

// mongoStageGrantEpochs preserves source grant counters and the counter at
// issuance. Implicit epoch one requires no row. PostgreSQL authorizes requests
// using its existing grants and the imported credential's revocation state.
func mongoStageGrantEpochs(image storage.RuntimeArchive) (mongoStageProjection, error) {
	type grantScope struct{ project, agent string }
	epochs := make(map[grantScope]int64, len(image.Authority.Grants))
	var grants, credentials [][]any
	for _, grant := range image.Authority.Grants {
		if grant.CredentialEpoch < 1 {
			return mongoStageProjection{}, errors.New("invalid project grant epoch in MongoDB cutover")
		}
		epochs[grantScope{grant.Project, grant.AgentID}] = grant.CredentialEpoch
		if grant.CredentialEpoch > 1 {
			grants = append(grants, []any{image.Tenant, grant.Project, grant.AgentID, grant.CredentialEpoch})
		}
	}
	for _, credential := range image.Authority.Credentials {
		if credential.AgentID == "owner" && credential.GrantEpoch == 0 {
			continue
		}
		epoch := epochs[grantScope{credential.Project, credential.AgentID}]
		if credential.GrantEpoch < 1 || credential.GrantEpoch > epoch || (credential.GrantEpoch < epoch && !credential.Revoked) {
			return mongoStageProjection{}, errors.New("invalid credential grant epoch or revocation in MongoDB cutover")
		}
		if credential.GrantEpoch > 1 {
			credentials = append(credentials, []any{image.Tenant, credential.ID, credential.GrantEpoch})
		}
	}
	out := mongoStageProjection{oldDeferred: map[string]int64{
		"project_grants.credential_epoch": int64(len(grants)), "credentials.grant_epoch": int64(len(credentials)),
	}}
	if len(grants) != 0 {
		table := scyllaStageTable("mongo_project_grant_epochs", "project_id agent_id epoch", grants)
		out.batches = append(out.batches, mongoStageBatch{table, int64(len(grants))})
	}
	if len(credentials) != 0 {
		table := scyllaStageTable("mongo_credential_grant_epochs", "token_id epoch", credentials)
		out.batches = append(out.batches, mongoStageBatch{table, int64(len(credentials))})
	}
	return out, nil
}

func checkMongoGrantEpochCatalog(ctx context.Context, db catalog) error {
	var columns, constraints bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=7 FROM pg_attribute WHERE attnotnull AND NOT attisdropped AND (
			(attrelid='mantis.mongo_project_grant_epochs'::regclass AND attname IN ('tenant_id','project_id','agent_id') AND atttypid='text'::regtype)
			OR (attrelid='mantis.mongo_credential_grant_epochs'::regclass AND attname IN ('tenant_id','token_id') AND atttypid='text'::regtype)
			OR (attrelid IN ('mantis.mongo_project_grant_epochs'::regclass,'mantis.mongo_credential_grant_epochs'::regclass)
				AND attname='epoch' AND atttypid='bigint'::regtype))),
		(SELECT count(*)=6 FROM pg_constraint WHERE convalidated AND (
			(conrelid='mantis.mongo_project_grant_epochs'::regclass AND (
				(contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id, agent_id)')
				OR (contype='f' AND confrelid='mantis.project_grants'::regclass
					AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id, agent_id) REFERENCES %project_grants(tenant_id, project_id, agent_id)')
				OR (contype='c' AND pg_get_constraintdef(oid)='CHECK ((epoch > 1))')))
			OR (conrelid='mantis.mongo_credential_grant_epochs'::regclass AND (
				(contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, token_id)')
				OR (contype='f' AND confrelid='mantis.agent_tokens'::regclass
					AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, token_id) REFERENCES %agent_tokens(tenant_id, token_id)')
				OR (contype='c' AND pg_get_constraintdef(oid)='CHECK ((epoch > 1))')))))`).Scan(&columns, &constraints)
	if err != nil {
		return err
	}
	if !columns || !constraints {
		return errors.New("PostgreSQL MongoDB credential grant epochs differ from the migration catalog")
	}
	return checkCutoverTarget(ctx, db)
}
