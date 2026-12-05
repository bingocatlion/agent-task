// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnAuthority keeps the PostgreSQL source frozen through target authority staging.
func (s *Schema) WithVerifiedMongoReturnAuthority(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnAuthority) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		image, err := readMongoReturnAuthority(ctx, tx, source)
		if err != nil {
			return err
		}
		return consume(ctx, image)
	})
}

func readMongoReturnAuthority(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) (storage.MongoReturnAuthority, error) {
	image := storage.MongoReturnAuthority{Source: source, Deferred: make(map[string]int64)}
	tenant := source.PostgresReturn.Tenant
	var err error
	image.ProjectIDs, err = collectMongoReturnRows(ctx, tx, tenant,
		`SELECT id FROM mantis.projects WHERE tenant_id=$1 ORDER BY id COLLATE "C"`, pgx.RowTo[string])
	if err != nil {
		return image, err
	}
	if err := readMongoReturnAgents(ctx, tx, tenant, &image); err != nil {
		return image, err
	}
	if err := readMongoReturnGrants(ctx, tx, tenant, &image); err != nil {
		return image, err
	}
	if err := readMongoReturnCredentials(ctx, tx, tenant, &image); err != nil {
		return image, err
	}
	return image, nil
}

func readMongoReturnAgents(ctx context.Context, tx pgx.Tx, tenant string, image *storage.MongoReturnAuthority) error {
	type archivedAgent struct {
		agent         storage.RuntimeArchiveAgent
		presence      storage.RuntimeArchivePresence
		lastHeartbeat *time.Time
	}
	rows, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT a.id,a.name,COALESCE(a.home_project,''),a.disabled_at IS NOT NULL,
		o.agent_id IS NOT NULL,CASE WHEN o.agent_id IS NOT NULL THEN 0 ELSE COALESCE(g.latest,0) END,
		COALESCE(p.machine,''),COALESCE(p.model,''),p.last_heartbeat_at
		FROM mantis.agents a LEFT JOIN mantis.runtime_owners o ON (o.tenant_id,o.agent_id)=(a.tenant_id,a.id)
		LEFT JOIN mantis.agent_presence p ON (p.tenant_id,p.agent_id)=(a.tenant_id,a.id)
		LEFT JOIN LATERAL (SELECT max(t.generation) AS latest FROM mantis.agent_tokens t
			WHERE (t.tenant_id,t.agent_id)=(a.tenant_id,a.id)) g ON true
		WHERE a.tenant_id=$1 ORDER BY a.id COLLATE "C"`, func(row pgx.CollectableRow) (archivedAgent, error) {
		var out archivedAgent
		a := &out.agent
		err := row.Scan(&a.ID, &a.Name, &a.Home, &a.Disabled, &a.Owner, &a.Generation,
			&out.presence.Machine, &out.presence.Model, &out.lastHeartbeat)
		return out, err
	})
	if err != nil {
		return err
	}
	for _, row := range rows {
		image.Authority.Agents = append(image.Authority.Agents, row.agent)
		if row.agent.Disabled {
			image.Deferred["agents.disabled_at"]++
		}
		if row.lastHeartbeat != nil {
			row.presence.AgentID, row.presence.SeenAt = row.agent.ID, row.lastHeartbeat.UTC()
			image.Presence = append(image.Presence, row.presence)
		}
	}
	return nil
}

func readMongoReturnGrants(ctx context.Context, tx pgx.Tx, tenant string, image *storage.MongoReturnAuthority) error {
	type archivedGrant struct {
		grant storage.RuntimeArchiveGrant
		owner bool
	}
	rows, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT g.agent_id,g.project_id,g.scope,g.reviewer,g.enabled,
		g.version,g.is_owner,COALESCE(e.epoch,1),COALESCE(g.project_id=a.home_project,false)
		FROM mantis.project_grants g JOIN mantis.agents a ON (a.tenant_id,a.id)=(g.tenant_id,g.agent_id)
		LEFT JOIN mantis.mongo_project_grant_epochs e ON (e.tenant_id,e.project_id,e.agent_id)=(g.tenant_id,g.project_id,g.agent_id)
		WHERE g.tenant_id=$1 ORDER BY g.project_id COLLATE "C",g.agent_id COLLATE "C"`, func(row pgx.CollectableRow) (archivedGrant, error) {
		var out archivedGrant
		g := &out.grant
		err := row.Scan(&g.AgentID, &g.Project, &g.Scope, &g.Reviewer, &g.Enabled, &g.Version, &out.owner, &g.CredentialEpoch, &g.Primary)
		return out, err
	})
	if err != nil {
		return err
	}
	for _, row := range rows {
		if row.owner {
			if row.grant.AgentID != "owner" || row.grant.CredentialEpoch != 1 {
				return claimFault("SOURCE_MISMATCH", "The PostgreSQL return Owner grant has unexpected identity or epoch.")
			}
			image.OwnerGrants = append(image.OwnerGrants, row.grant.AgentProjectGrant)
		} else {
			image.Authority.Grants = append(image.Authority.Grants, row.grant)
		}
	}
	return nil
}

func readMongoReturnCredentials(ctx context.Context, tx pgx.Tx, tenant string, image *storage.MongoReturnAuthority) error {
	// PostgreSQL-native tokens have no MongoDB issuance epoch record. An active
	// token inherits the current grant's epoch. A revoked token stays revoked.
	rows, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT t.token_id,t.agent_id,COALESCE(t.project_id,a.home_project,''),
		t.label,t.channel,t.token_hash,t.permission_policy,t.generation,t.expires_at,t.revoked_at,u.last_used_at,NOT t.independent,
		CASE WHEN o.token_id IS NOT NULL THEN COALESCE(e.epoch,0) ELSE COALESCE(e.epoch, CASE WHEN t.revoked_at IS NULL AND g.enabled
			THEN COALESCE(ge.epoch,1) ELSE 1 END) END
		FROM mantis.agent_tokens t JOIN mantis.agents a ON (a.tenant_id,a.id)=(t.tenant_id,t.agent_id)
		LEFT JOIN mantis.runtime_owners o ON (o.tenant_id,o.agent_id,o.token_id)=(t.tenant_id,t.agent_id,t.token_id)
		LEFT JOIN mantis.project_grants g ON (g.tenant_id,g.agent_id,g.project_id)=(t.tenant_id,t.agent_id,COALESCE(t.project_id,a.home_project))
		LEFT JOIN mantis.mongo_project_grant_epochs ge ON (ge.tenant_id,ge.project_id,ge.agent_id)=(g.tenant_id,g.project_id,g.agent_id)
		LEFT JOIN mantis.mongo_credential_grant_epochs e ON (e.tenant_id,e.token_id)=(t.tenant_id,t.token_id)
		LEFT JOIN mantis.agent_token_activity u ON (u.tenant_id,u.token_id)=(t.tenant_id,t.token_id)
		WHERE t.tenant_id=$1 ORDER BY t.agent_id COLLATE "C",t.generation`, func(row pgx.CollectableRow) (storage.RuntimeArchiveCredential, error) {
		var c storage.RuntimeArchiveCredential
		err := row.Scan(&c.ID, &c.AgentID, &c.Project, &c.Label, &c.Channel, &c.Digest, &c.Policy, &c.Generation,
			&c.Expires, &c.RevokedAt, &c.LastUsedAt, &c.Primary, &c.GrantEpoch)
		c.Revoked = c.RevokedAt != nil
		return c, err
	})
	if err != nil {
		return err
	}
	for _, token := range rows {
		if token.AgentID == "owner" && token.LastUsedAt != nil {
			image.Deferred["agent_token_activity.owner"]++
		}
	}
	image.Authority.Credentials = rows
	return nil
}
