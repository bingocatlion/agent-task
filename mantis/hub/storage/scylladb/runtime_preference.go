// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"time"

	"mantis.local/mantis/hub/storage"
)

type runtimePreference struct {
	Agent, CredentialKey string
	Until                time.Time
}

func preferenceKey(project, task string) string { return "preference/" + project + "/" + task }

func preferredAgent(ctx context.Context, snapshot Snapshot, row storage.RuntimeTask, claimant string, at time.Time) (string, error) {
	pref, found, err := record[runtimePreference](ctx, snapshot, preferenceKey(row.Project, row.ID))
	if err != nil || !found || !pref.Until.After(at) {
		return "", err
	}
	if claimant == pref.Agent {
		return claimant, nil
	}
	agent, found, err := record[runtimeAgent](ctx, snapshot, "agent/"+pref.Agent)
	if err != nil || !found || agent.Disabled {
		return "", err
	}
	grant, found, err := record[runtimeGrant](ctx, snapshot, grantKey(row.Project, pref.Agent))
	if err != nil || !found || !grant.Enabled || grant.Reviewer || (grant.Scope != "write" && grant.Scope != "admin") {
		return "", err
	}
	// The submitting credential also covers tasks handed off before the generation index existed.
	if pref.CredentialKey != "" {
		valid, err := credentialCanRework(ctx, snapshot, row, pref.CredentialKey, pref.Agent, grant.CredentialEpoch, at)
		if valid || err != nil {
			return pref.Agent, err
		}
	}
	for generation := agent.Generation; generation > 0; generation-- {
		key, found, err := record[string](ctx, snapshot, credentialGenerationKey(pref.Agent, generation))
		if err != nil {
			return "", err
		}
		if !found || key == pref.CredentialKey {
			continue
		}
		valid, err := credentialCanRework(ctx, snapshot, row, key, pref.Agent, grant.CredentialEpoch, at)
		if valid || err != nil {
			return pref.Agent, err
		}
	}
	return "", nil
}

func credentialCanRework(ctx context.Context, snapshot Snapshot, row storage.RuntimeTask, key, agent string, grantEpoch int64, at time.Time) (bool, error) {
	token, found, err := record[runtimeCredential](ctx, snapshot, key)
	if err != nil || !found || token.Agent != agent || token.Project != row.Project ||
		token.GrantEpoch != grantEpoch || !token.activeAt(at.Add(leaseClockMargin)) {
		return false, err
	}
	return permitsPreferredClaim(ctx, row, token.Channel, token.Policy), nil
}

// permitsPreferredClaim applies the native claim policy on either supported Agent channel.
func permitsPreferredClaim(ctx context.Context, row storage.RuntimeTask, binding, policy string) bool {
	ctx = storage.WithTaskCredentialOperation(ctx, row.Project, row.ID, storage.CredentialTaskClaim)
	for _, channel := range []string{storage.CredentialChannelREST, storage.CredentialChannelMCP} {
		check := storage.WithCredentialRequestChannel(ctx, channel)
		if storage.AllowsCredentialChannel(check, binding) && storage.AllowsCredentialOperation(check, policy, row.Project) {
			return true
		}
	}
	return false
}
