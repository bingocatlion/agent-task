// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

var mongoReturnAuthorityCollections = []string{agentCollection, grantCollection, credentialCollection}

var mongoReturnAuthorityRelations = []string{"agents", "runtime_owners", "project_grants", "agent_tokens", "agent_presence",
	"agent_token_activity", "mongo_project_grant_epochs", "mongo_credential_grant_epochs"}

// StagePostgresReturnAuthority loads the original credentials while all target writes stay fenced.
func (s *Store) StagePostgresReturnAuthority(ctx context.Context, targetID string, image storage.MongoReturnAuthority) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	documents, counts, err := mongoReturnAuthorityDocuments(ctx, image)
	if err != nil {
		return empty, err
	}
	frozen := image.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: image.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, frozen.CutoverID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		gate, err := s.readMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
		if gate.Reservation == nil || gate.Core == nil {
			return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return projects before staging their authority.")
		}
		reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
		if err != nil {
			return empty, err
		}
		if err := s.checkMongoReturnAuthorityProjects(ctx, frozen.Tenant, image.ProjectIDs); err != nil {
			return empty, err
		}
		deferred := maps.Clone(gate.Core.Deferred)
		if deferred == nil {
			deferred = make(map[string]int64)
		}
		for _, relation := range mongoReturnAuthorityRelations {
			delete(deferred, relation)
		}
		maps.Copy(deferred, image.Deferred)
		result := storage.MongoReturnDataStage{Reservation: reservation, Copied: counts, Deferred: deferred}
		if gate.Authority != nil {
			if !maps.Equal(gate.Authority.Copied, counts) || !maps.Equal(gate.Authority.Deferred, deferred) {
				return empty, fault("TARGET_MISMATCH", "The MongoDB return authority receipt differs from the verified source.")
			}
			return result, s.checkMongoReturnRows(ctx, mongoReturnAuthorityCollections, documents)
		}
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
		return result, s.writeMongoReturnRows(ctx, gate, "authority", mongoReturnAuthorityCollections, documents,
			mongoReturnDataReceipt{Copied: counts, Deferred: deferred})
	})
}

func (s *Store) checkMongoReturnAuthorityProjects(ctx context.Context, tenant string, projects []string) error {
	rows, err := findRuntimeRows[projectState](ctx, s.db.Collection(projectCollection), bson.D{},
		options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return err
	}
	actual := make([]string, 0, len(rows))
	for _, row := range rows {
		if row.ID.Tenant != tenant {
			return mongoReturnCoreMismatch(projectCollection)
		}
		actual = append(actual, row.ID.Project)
	}
	slices.Sort(actual)
	if !slices.Equal(actual, projects) {
		return mongoReturnCoreMismatch(projectCollection)
	}
	return nil
}

func mongoReturnAuthorityDocuments(ctx context.Context, image storage.MongoReturnAuthority) (map[string][]any, map[string]int64, error) {
	var invalid = fault("SOURCE_MISMATCH", "The PostgreSQL return projection has invalid authority records.")
	if image.Source.Rows["runtime_owners"] != 1 || int64(len(image.Authority.Agents)) != image.Source.Rows["agents"] ||
		int64(len(image.Authority.Grants)+len(image.OwnerGrants)) != image.Source.Rows["project_grants"] ||
		int64(len(image.Authority.Credentials)) != image.Source.Rows["agent_tokens"] ||
		int64(len(image.Presence)) != image.Source.Rows["agent_presence"] {
		return nil, nil, invalid
	}
	if !validMongoReturnOwnerGrants(image.ProjectIDs, image.OwnerGrants) {
		return nil, nil, invalid
	}
	tenant := image.Source.PostgresReturn.Tenant
	archive := mongoArchiveRows{tenant: tenant, projects: make(map[projectID]archivedMongoProject),
		agents: make(map[agentID]archivedMongoAgent), grants: make(map[grantID]managedGrant), credentials: make(map[credentialID]archivedMongoCredential)}
	for _, project := range image.ProjectIDs {
		archive.projects[projectID{Tenant: tenant, Project: project}] = archivedMongoProject{}
	}
	presence := make(map[string]storage.RuntimeArchivePresence, len(image.Presence))
	for _, p := range image.Presence {
		if _, found := presence[p.AgentID]; found || p.SeenAt.IsZero() || !validArchivePresenceLabel(p.Machine) || !validArchivePresenceLabel(p.Model) {
			return nil, nil, invalid
		}
		presence[p.AgentID] = p
	}
	for _, a := range image.Authority.Agents {
		id := agentID{Tenant: tenant, Actor: a.ID}
		if _, found := archive.agents[id]; found || (a.Owner && (a.Disabled || a.ID != archiveOwner)) {
			return nil, nil, invalid
		}
		row := archivedMongoAgent{Identity: managedAgent{ID: id, Name: a.Name, Home: a.Home, Active: !a.Disabled, Generation: a.Generation}, Owner: a.Owner}
		if p, ok := presence[a.ID]; ok {
			heartbeat, beforeMillis := authorityClockTime(p.SeenAt)
			row.Machine, row.Model, row.LastHeartbeat = &p.Machine, &p.Model, &heartbeat
			row.HeartbeatBeforeMillisecond = beforeMillis
			delete(presence, a.ID)
		}
		archive.agents[id] = row
	}
	if len(presence) != 0 {
		return nil, nil, invalid
	}
	for _, g := range image.Authority.Grants {
		id := grantID{Tenant: tenant, Project: g.Project, Actor: g.AgentID}
		if _, found := archive.grants[id]; found || g.Version < 1 || g.CredentialEpoch < 1 {
			return nil, nil, invalid
		}
		archive.grants[id] = managedGrant{ID: id, Scope: g.Scope, Reviewer: g.Reviewer, Active: g.Enabled, Version: g.Version, CredentialEpoch: g.CredentialEpoch}
	}
	if err := addMongoReturnCredentialRows(&archive, image.Authority.Credentials); err != nil {
		return nil, nil, err
	}
	if _, err := archive.projectAuthority(ctx); err != nil {
		return nil, nil, invalid
	}
	documents := map[string][]any{}
	for _, a := range archive.agents {
		documents[agentCollection] = append(documents[agentCollection], a)
	}
	for _, g := range archive.grants {
		documents[grantCollection] = append(documents[grantCollection], g)
	}
	for _, c := range archive.credentials {
		documents[credentialCollection] = append(documents[credentialCollection], c)
	}
	return documents, map[string]int64{agentCollection: int64(len(archive.agents)), grantCollection: int64(len(archive.grants)),
		credentialCollection: int64(len(archive.credentials))}, nil
}

func validMongoReturnOwnerGrants(projects []string, grants []storage.AgentProjectGrant) bool {
	if len(projects) != len(grants) {
		return false
	}
	for i, grant := range grants {
		if grant.Project != projects[i] || !grant.Enabled || grant.Scope != "admin" || grant.Reviewer || grant.Version != 1 {
			return false
		}
	}
	return true
}

func addMongoReturnCredentialRows(archive *mongoArchiveRows, credentials []storage.RuntimeArchiveCredential) error {
	invalid := fault("SOURCE_MISMATCH", "A PostgreSQL return credential has invalid coordinates or authorization.")
	for _, token := range credentials {
		id := credentialID{Tenant: archive.tenant, Digest: token.Digest}
		actor := agentID{Tenant: archive.tenant, Actor: token.AgentID}
		agent, known := archive.agents[actor]
		if _, duplicate := archive.credentials[id]; duplicate || !known || !archiveDigest(token.Digest) {
			return invalid
		}
		if agent.Owner {
			if agent.BootstrapDigest != "" || token.ID != archiveOwner || token.Revoked || token.Project != "" || token.Label != "" ||
				token.Channel != storage.CredentialChannelBoth || token.Policy != "" || token.GrantEpoch != 0 || !token.Primary ||
				token.Generation != 1 || !token.Expires.Equal(time.Date(9999, time.December, 31, 0, 0, 0, 0, time.UTC)) {
				return invalid
			}
			agent.BootstrapDigest = token.Digest
			archive.agents[actor] = agent
			archive.credentials[id] = archivedMongoCredential{OwnerKey: true, Token: credentialDocument{ID: id, Active: true,
				Authority: credentialAuthority{Actor: archiveOwner, Channel: storage.CredentialChannelBoth}}}
			continue
		}
		grant, found := archive.grants[grantID{Tenant: archive.tenant, Project: token.Project, Actor: token.AgentID}]
		if !found || token.GrantEpoch < 1 || token.GrantEpoch > grant.CredentialEpoch || token.Revoked != (token.RevokedAt != nil) ||
			(!token.Revoked && grant.Active && token.GrantEpoch != grant.CredentialEpoch) || len(token.Label) > 96 || strings.ContainsRune(token.Label, '\x00') {
			return invalid
		}
		row := credentialDocument{ID: id,
			Authority: credentialAuthority{Actor: token.AgentID, Project: token.Project, Channel: token.Channel, Policy: token.Policy, GrantEpoch: token.GrantEpoch},
			TokenID:   token.ID, Generation: token.Generation, Active: !token.Revoked, Independent: !token.Primary, Label: token.Label}
		row.Expires, row.ExpiresBeforeMillisecond = authorityClockTime(token.Expires)
		if token.RevokedAt != nil {
			at, beforeMillis := authorityClockTime(*token.RevokedAt)
			row.Revoked, row.RevokedBeforeMillisecond = &at, beforeMillis
		}
		if token.LastUsedAt != nil {
			at, beforeMillis := authorityClockTime(*token.LastUsedAt)
			row.LastUsed, row.LastUsedBeforeMillisecond = &at, beforeMillis
		}
		archive.credentials[id] = archivedMongoCredential{Token: row}
	}
	return nil
}
