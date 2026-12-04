// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

// projectArchiveAuthority verifies credential coordinates and metadata against the archived root.
func projectArchiveAuthority(ctx context.Context, records map[string][]byte, projects map[string]*archiveProject, committedAt time.Time) (storage.RuntimeArchiveAuthority, error) {
	var empty storage.RuntimeArchiveAuthority
	if len(records) == 0 && len(projects) == 0 {
		return empty, nil
	}

	agents := make(map[string]storage.RuntimeArchiveAgent)
	grants := make(map[string]storage.RuntimeArchiveGrant)
	credentials := make([]storage.RuntimeArchiveCredential, 0)
	seenTokens := make(map[string]bool)
	indexCount := 0
	for _, key := range slices.Sorted(maps.Keys(records)) {
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		family, id, _ := strings.Cut(key, "/")
		body := records[key]
		switch family {
		case "agent":
			agent, err := decodeArchiveValue[runtimeAgent](body)
			if err != nil || !storage.ValidRuntimeIdentifier(id) || strings.TrimSpace(agent.Name) == "" || len(agent.Name) > 256 {
				return empty, ErrNodeIntegrity
			}
			if id == runtimeOwner {
				if agent.Home != "" || agent.Disabled || agent.Generation != 0 {
					return empty, ErrNodeIntegrity
				}
			} else if projects[agent.Home] == nil || agent.Generation < 1 {
				return empty, ErrNodeIntegrity
			}
			agents[id] = storage.RuntimeArchiveAgent{ID: id, Name: agent.Name, Home: agent.Home, Disabled: agent.Disabled,
				Generation: agent.Generation, Owner: id == runtimeOwner}
		case "grant":
			project, agent, _ := strings.Cut(id, "/")
			grant, err := decodeArchiveValue[runtimeGrant](body)
			if err != nil || projects[project] == nil || grant.Project != project || !storage.ValidRuntimeIdentifier(agent) ||
				agent == runtimeOwner || !validScope(grant.Scope) || grant.Version < 1 || grant.CredentialEpoch < 1 || grant.CredentialEpoch > grant.Version {
				return empty, ErrNodeIntegrity
			}
			grants[key] = storage.RuntimeArchiveGrant{AgentID: agent, AgentProjectGrant: grant.AgentProjectGrant,
				CredentialEpoch: grant.CredentialEpoch}
		case "credential":
			credential, err := decodeArchiveValue[runtimeCredential](body)
			if err != nil || !validNodeRef(id) || !storage.ValidRuntimeIdentifier(credential.ID) || seenTokens[credential.ID] {
				return empty, ErrNodeIntegrity
			}
			if (credential.RevokedAt == nil) != (credential.OriginalExpiry == nil) ||
				(credential.RevokedAt != nil && (credential.RevokedAt.IsZero() || credential.OriginalExpiry.IsZero() || credential.Expires.UnixMilli() != 0)) {
				return empty, ErrNodeIntegrity
			}
			if credential.LastUsedAt != nil && (credential.Agent == runtimeOwner || credential.LastUsedAt.IsZero() || credential.LastUsedAt.After(committedAt)) {
				return empty, ErrNodeIntegrity
			}
			if !validArchiveCredentialChannel(credential.Channel) {
				return empty, ErrNodeIntegrity
			}
			if _, err := storage.CredentialPermissions(credential.Policy); err != nil {
				return empty, ErrNodeIntegrity
			}
			seenTokens[credential.ID] = true
			credentials = append(credentials, storage.RuntimeArchiveCredential{ID: credential.ID, AgentID: credential.Agent,
				Project: credential.Project, Label: credential.Label, Channel: credential.Channel, Digest: id, Policy: credential.Policy,
				Generation: credential.Generation, GrantEpoch: credential.GrantEpoch, Expires: credential.displayExpiry(),
				RevokedAt: credential.RevokedAt, LastUsedAt: credential.LastUsedAt, Primary: credential.Primary})
		case "credential-generation":
			indexCount++
		}
	}

	var out storage.RuntimeArchiveAuthority
	for _, key := range slices.Sorted(maps.Keys(grants)) {
		grant := grants[key]
		agent, exists := agents[grant.AgentID]
		if !exists || grant.Primary != (agent.Home == grant.Project) || (grant.Primary && !grant.Enabled) {
			return empty, ErrNodeIntegrity
		}
		out.Grants = append(out.Grants, grant)
	}
	owners, checkedIndexes := 0, 0
	latest := make(map[string]int64)
	for _, credential := range credentials {
		agent, exists := agents[credential.AgentID]
		if !exists {
			return empty, ErrNodeIntegrity
		}
		if agent.Owner {
			if credential.ID != runtimeOwner || credential.Project != "" || credential.Generation != 0 || credential.GrantEpoch != 0 ||
				!credential.Expires.IsZero() || credential.RevokedAt != nil || credential.Primary || credential.Channel != storage.CredentialChannelBoth || credential.Policy != "" {
				return empty, ErrNodeIntegrity
			}
			owners++
		} else {
			grant, exists := grants[grantKey(credential.Project, agent.ID)]
			if !exists || credential.GrantEpoch < 1 || credential.GrantEpoch > grant.CredentialEpoch ||
				credential.Generation < 1 || credential.Generation > agent.Generation || credential.Expires.IsZero() {
				return empty, ErrNodeIntegrity
			}
			if credential.Primary && (credential.Generation < 2 || credential.Project != agent.Home ||
				credential.Channel != storage.CredentialChannelBoth || credential.Policy != "" || credential.Label != "") {
				return empty, ErrNodeIntegrity
			}
			index := credentialGenerationKey(agent.ID, credential.Generation)
			destination, err := decodeArchiveValue[string](records[index])
			if err != nil || destination != "credential/"+credential.Digest {
				return empty, ErrNodeIntegrity
			}
			checkedIndexes++
			latest[agent.ID] = max(latest[agent.ID], credential.Generation)
			credential.Revoked = credential.RevokedAt != nil || agent.Disabled || !grant.Enabled || credential.GrantEpoch != grant.CredentialEpoch
		}
		out.Credentials = append(out.Credentials, credential)
	}
	if owners != 1 || checkedIndexes != indexCount {
		return empty, ErrNodeIntegrity
	}
	for _, id := range slices.Sorted(maps.Keys(agents)) {
		agent := agents[id]
		if !agent.Owner {
			home, exists := grants[grantKey(agent.Home, id)]
			if !exists || !home.Primary || latest[id] != agent.Generation {
				return empty, ErrNodeIntegrity
			}
		}
		out.Agents = append(out.Agents, agent)
	}
	return out, nil
}

func validArchiveCredentialChannel(channel string) bool {
	switch channel {
	case storage.CredentialChannelBoth, storage.CredentialChannelREST, storage.CredentialChannelMCP:
		return true
	default:
		return false
	}
}
