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

// projectArchiveActivity retains Agent activity and the original rework window.
// Eligibility is evaluated at the archive's commit time, preserving its absolute deadline.
func projectArchiveActivity(ctx context.Context, at time.Time, records map[string][]byte, projects map[string]*archiveProject, authority storage.RuntimeArchiveAuthority) ([]storage.RuntimeArchivePresence, []storage.RuntimeArchivePreference, error) {
	agents := make(map[string]bool, len(authority.Agents))
	for _, agent := range authority.Agents {
		agents[agent.ID] = !agent.Owner
	}
	grants := make(map[string]storage.RuntimeArchiveGrant, len(authority.Grants))
	for _, grant := range authority.Grants {
		grants[grantKey(grant.Project, grant.AgentID)] = grant
	}
	credentials := make(map[string]storage.RuntimeArchiveCredential, len(authority.Credentials))
	current := make(map[string][]storage.RuntimeArchiveCredential)
	for _, credential := range authority.Credentials {
		credentials["credential/"+credential.Digest] = credential
		if !credential.Revoked && credential.Expires.After(at.Add(leaseClockMargin)) {
			key := grantKey(credential.Project, credential.AgentID)
			current[key] = append(current[key], credential)
		}
	}

	var presence []storage.RuntimeArchivePresence
	var preferences []storage.RuntimeArchivePreference
	for _, key := range slices.Sorted(maps.Keys(records)) {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		family, coordinate, _ := strings.Cut(key, "/")
		if family == "presence" {
			record, err := decodeArchiveValue[runtimePresence](records[key])
			if err != nil || !agents[coordinate] || record.SeenAt.IsZero() ||
				len(record.Machine) > 128 || len(record.Model) > 128 || !storage.ValidTaskText(record.Machine, record.Model) {
				return nil, nil, ErrNodeIntegrity
			}
			presence = append(presence, storage.RuntimeArchivePresence{AgentID: coordinate, RuntimePresence: record.RuntimePresence, SeenAt: record.SeenAt})
			continue
		}
		project, id, _ := strings.Cut(coordinate, "/")
		parent := projects[project]
		pref, err := decodeArchiveValue[runtimePreference](records[key])
		if err != nil || parent == nil || !agents[pref.Agent] || pref.Until.IsZero() {
			return nil, nil, ErrNodeIntegrity
		}
		row, found := parent.tasks[id]
		grantID := grantKey(project, pref.Agent)
		grant, granted := grants[grantID]
		if !found || !granted {
			return nil, nil, ErrNodeIntegrity
		}
		out := storage.RuntimeArchivePreference{Project: project, TaskID: id, AgentID: pref.Agent, Until: pref.Until}
		if pref.CredentialKey != "" {
			token, found := credentials[pref.CredentialKey]
			if !found || token.AgentID != pref.Agent || token.Project != project {
				return nil, nil, ErrNodeIntegrity
			}
			out.CredentialDigest = token.Digest
		}
		if row.Status == "todo" && pref.Until.After(at) && grant.Enabled && !grant.Reviewer && (grant.Scope == "write" || grant.Scope == "admin") {
			out.EligibleAtSnapshot = slices.ContainsFunc(current[grantID], func(token storage.RuntimeArchiveCredential) bool {
				return permitsPreferredClaim(ctx, row, token.Channel, token.Policy)
			})
		}
		preferences = append(preferences, out)
	}
	return presence, preferences, nil
}
