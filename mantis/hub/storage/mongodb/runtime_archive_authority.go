// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

const archiveOwner = "owner"

type archivedMongoAgent struct {
	Identity                   managedAgent `bson:",inline"`
	Owner                      bool
	BootstrapDigest            string     `bson:"bootstrap_digest,omitempty"`
	Machine                    *string    `bson:"machine,omitempty"`
	Model                      *string    `bson:"model,omitempty"`
	LastHeartbeat              *time.Time `bson:"last_heartbeat_at,omitempty"`
	HeartbeatBeforeMillisecond int        `bson:"heartbeat_before_millisecond,omitempty"`
}

type archivedMongoCredential struct {
	Token    credentialDocument `bson:",inline"`
	OwnerKey bool               `bson:"owner_key,omitempty"`
}

func (rows *mongoArchiveRows) projectAuthority(ctx context.Context) (storage.RuntimeArchiveAuthority, error) {
	var empty storage.RuntimeArchiveAuthority
	ownerID := agentID{Tenant: rows.tenant, Actor: archiveOwner}
	owner, found := rows.agents[ownerID]
	if !found || !owner.Owner || !owner.Identity.Active || owner.Identity.Home != "" || owner.Identity.Generation != 0 || !archiveDigest(owner.BootstrapDigest) {
		return empty, errors.New("MongoDB archive is missing the selected tenant's Owner authority")
	}

	// BSON 001–005 kept home and first generation on the initial token.
	legacyHomes := make(map[agentID]string)
	for _, archived := range rows.credentials {
		token := archived.Token
		actor := agentID{Tenant: rows.tenant, Actor: token.Authority.Actor}
		if archived.OwnerKey || (token.Generation != 0 && token.Generation != 1) || token.Independent {
			continue
		}
		if _, exists := legacyHomes[actor]; exists {
			return empty, errors.New("MongoDB archive has more than one first credential for an Agent")
		}
		legacyHomes[actor] = token.Authority.Project
	}
	var out storage.RuntimeArchiveAuthority
	for id, archived := range rows.agents {
		agent := archived.Identity
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		if id.Tenant != rows.tenant || !identifier.MatchString(id.Actor) || !storage.ValidTaskText(agent.Name) ||
			strings.TrimSpace(agent.Name) == "" || len(agent.Name) > 256 || archived.Owner != (id == ownerID) {
			return empty, errors.New("MongoDB archive has invalid Agent authority")
		}
		if !archived.Owner {
			if agent.Home == "" {
				agent.Home = legacyHomes[id]
			}
			if _, exists := rows.projects[projectID{Tenant: rows.tenant, Project: agent.Home}]; !exists ||
				agent.Generation < 0 || archived.BootstrapDigest != "" {
				return empty, errors.New("MongoDB archive Agent has invalid home project or generation")
			}
			agent.Generation = max(agent.Generation, 1)
			archived.Identity = agent
			rows.agents[id] = archived
		}
		out.Agents = append(out.Agents, storage.RuntimeArchiveAgent{ID: id.Actor, Name: agent.Name, Home: agent.Home,
			Owner: archived.Owner, Disabled: !agent.Active, Generation: agent.Generation})
	}

	for id, row := range rows.grants {
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		agent, known := rows.agents[agentID{Tenant: rows.tenant, Actor: id.Actor}]
		_, projectExists := rows.projects[projectID{Tenant: rows.tenant, Project: id.Project}]
		if id.Tenant != rows.tenant || !projectExists || !known || agent.Owner || !validAgentScope(row.Scope) ||
			row.Version < 0 || row.CredentialEpoch < 0 ||
			(agent.Identity.Home == id.Project && !row.Active) {
			return empty, errors.New("MongoDB archive grant crosses an authority boundary or has invalid versions")
		}
		out.Grants = append(out.Grants, storage.RuntimeArchiveGrant{AgentID: id.Actor, CredentialEpoch: max(row.CredentialEpoch, 1),
			AgentProjectGrant: storage.AgentProjectGrant{Project: id.Project, Scope: row.Scope, Reviewer: row.Reviewer,
				Enabled: row.Active, Primary: id.Project == agent.Identity.Home, Version: max(row.Version, 1)}})
	}
	credentials, err := rows.projectCredentials(ctx, owner)
	if err != nil {
		return empty, err
	}
	out.Credentials = credentials
	slices.SortFunc(out.Agents, func(a, b storage.RuntimeArchiveAgent) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(out.Grants, func(a, b storage.RuntimeArchiveGrant) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.AgentID, b.AgentID))
	})
	return out, nil
}

func (rows *mongoArchiveRows) projectCredentials(ctx context.Context, owner archivedMongoAgent) ([]storage.RuntimeArchiveCredential, error) {
	tokens := make(map[agentID]map[string]bool)
	generations := make(map[agentID]map[int64]bool)
	latest := make(map[agentID]int64)
	ownerKeyFound := false
	out := make([]storage.RuntimeArchiveCredential, 0, len(rows.credentials))
	for id, archived := range rows.credentials {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		token := archived.Token
		actor := agentID{Tenant: rows.tenant, Actor: token.Authority.Actor}
		agent, found := rows.agents[actor]
		if !found || id.Tenant != rows.tenant || !archiveDigest(id.Digest) || archived.OwnerKey != agent.Owner {
			return nil, errors.New("MongoDB archive credential has invalid tenant or Agent coordinates")
		}
		if agent.Owner {
			if ownerKeyFound || id.Digest != owner.BootstrapDigest || !validArchivedMongoOwnerKey(token) {
				return nil, errors.New("MongoDB archive Owner key does not match its bootstrap authority")
			}
			ownerKeyFound = true
			out = append(out, storage.RuntimeArchiveCredential{ID: archiveOwner, AgentID: archiveOwner,
				Channel: storage.CredentialChannelBoth, Digest: id.Digest})
			continue
		}
		row, err := rows.projectAgentCredential(actor, agent.Identity, token)
		if err != nil {
			return nil, err
		}
		if tokens[actor][row.ID] || generations[actor][row.Generation] {
			return nil, errors.New("MongoDB archive has duplicate Agent credential coordinates")
		}
		if tokens[actor] == nil {
			tokens[actor], generations[actor] = make(map[string]bool), make(map[int64]bool)
		}
		tokens[actor][row.ID], generations[actor][row.Generation] = true, true
		latest[actor] = max(latest[actor], row.Generation)
		out = append(out, row)
	}
	if !ownerKeyFound {
		return nil, errors.New("MongoDB archive is missing the selected tenant's Owner key")
	}
	for id, agent := range rows.agents {
		if agent.Owner {
			continue
		}
		home := grantID{Tenant: rows.tenant, Project: agent.Identity.Home, Actor: id.Actor}
		if _, exists := rows.grants[home]; !exists || latest[id] != agent.Identity.Generation {
			return nil, errors.New("MongoDB archive is missing an Agent's home grant or latest credential generation")
		}
	}
	slices.SortFunc(out, func(a, b storage.RuntimeArchiveCredential) int {
		return cmp.Or(cmp.Compare(a.AgentID, b.AgentID), cmp.Compare(a.Generation, b.Generation))
	})
	return out, nil
}

func validArchivedMongoOwnerKey(token credentialDocument) bool {
	authority := token.Authority
	return token.Active && !token.Independent && token.TokenID == "" && token.Generation == 0 && token.Label == "" &&
		token.Expires.IsZero() && token.Revoked == nil && token.LastUsed == nil && token.ExpiresBeforeMillisecond == 0 &&
		token.RevokedBeforeMillisecond == 0 && token.LastUsedBeforeMillisecond == 0 && authority.Project == "" &&
		authority.Channel == storage.CredentialChannelBoth && authority.Policy == "" && authority.GrantEpoch == 0
}

func (rows *mongoArchiveRows) projectAgentCredential(id agentID, agent managedAgent, token credentialDocument) (storage.RuntimeArchiveCredential, error) {
	var empty storage.RuntimeArchiveCredential
	if err := normalizeAgentCredential(id, &token); err != nil || token.Generation > agent.Generation ||
		(!token.Independent && token.Authority.Project != agent.Home) || (token.Revoked != nil && token.Revoked.IsZero()) ||
		(token.LastUsed != nil && token.LastUsed.IsZero()) || (token.Revoked != nil && token.Active) {
		return empty, errors.New("MongoDB archive has invalid Agent credential metadata")
	}
	grant, found := rows.grants[grantID{Tenant: id.Tenant, Actor: id.Actor, Project: token.Authority.Project}]
	if !found || token.Authority.GrantEpoch < 0 || max(token.Authority.GrantEpoch, 1) > max(grant.CredentialEpoch, 1) {
		return empty, errors.New("MongoDB archive credential is missing its authority grant or has a future epoch")
	}
	if _, err := storage.CredentialPermissions(token.Authority.Policy); err != nil {
		return empty, errors.New("MongoDB archive credential has an invalid permission policy")
	}
	return storage.RuntimeArchiveCredential{ID: token.TokenID, AgentID: id.Actor, Project: token.Authority.Project,
		Label: token.Label, Channel: token.Authority.Channel, Digest: token.ID.Digest, Policy: token.Authority.Policy,
		Generation: token.Generation, GrantEpoch: max(token.Authority.GrantEpoch, 1), Expires: token.Expires.UTC(),
		Revoked:   !token.Active || !agent.Active || !grant.Active || !currentGrantEpoch(token.Authority.GrantEpoch, grant.CredentialEpoch),
		RevokedAt: token.Revoked, LastUsedAt: token.LastUsed, Primary: !token.Independent}, nil
}

func archiveDigest(digest string) bool {
	return storage.ValidSHA256(digest) && digest == strings.ToLower(digest)
}
