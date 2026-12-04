// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeAgentPresence = (*TenantStore)(nil)

// ListRuntimeAgents reads project grants, presence and active leases from one pinned root.
func (s *TenantStore) ListRuntimeAgents(ctx context.Context, key storage.ProjectKey, credential string) (_ []storage.RuntimeProjectAgent, resultErr error) {
	if !validProject(key) {
		return nil, runtimeFault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	view, project, err := s.projectRead(ctx, key, credential)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	ids, err := projectAgentIDs(ctx, view, project)
	if err != nil {
		return nil, err
	}
	at := view.observedTime()
	leases, err := activeProjectLeaseRows(ctx, view, project, at)
	if err != nil {
		return nil, err
	}
	held := make(map[string]storage.RuntimeTask)
	for _, item := range leases {
		task := item.row
		if task.RunnerRequest != "" || task.Status != "doing" || task.Holder == "" || task.LeaseUntil == nil || !task.LeaseUntil.After(at) {
			continue
		}
		prior, found := held[task.Holder]
		if !found || task.LeaseUntil.After(*prior.LeaseUntil) || (task.LeaseUntil.Equal(*prior.LeaseUntil) && task.ID < prior.ID) {
			held[task.Holder] = task
		}
	}
	rows := make([]storage.RuntimeProjectAgent, 0, len(ids))
	for _, id := range ids {
		grant, found, err := record[runtimeGrant](ctx, view, grantKey(project.ID, id))
		if err != nil {
			return nil, err
		}
		if !found || grant.Project != project.ID {
			return nil, ErrNodeIntegrity
		}
		if !grant.Enabled {
			continue
		}
		row, err := projectAgentPresence(ctx, view, id, grant, held[id], at)
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	slices.SortFunc(rows, func(a, b storage.RuntimeProjectAgent) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return rows, nil
}

func projectAgentPresence(ctx context.Context, view Snapshot, id string, grant runtimeGrant, task storage.RuntimeTask, at time.Time) (storage.RuntimeProjectAgent, error) {
	var row storage.RuntimeProjectAgent
	agent, found, err := record[runtimeAgent](ctx, view, "agent/"+id)
	if err != nil {
		return row, err
	}
	if !found {
		return row, ErrNodeIntegrity
	}
	presence, _, err := record[runtimePresence](ctx, view, "presence/"+id)
	if err != nil {
		return row, err
	}
	expires, err := projectAgentCredentialExpiry(ctx, view, id, agent.Generation, grant, at)
	if err != nil {
		return row, err
	}
	row = storage.RuntimeProjectAgent{ID: id, Name: agent.Name, Scope: grant.Scope, Reviewer: grant.Reviewer,
		Machine: presence.Machine, Model: presence.Model, TaskID: task.ID, Expires: expires, State: "offline"}
	// A metadata-only identity report stores the Unix epoch until the first heartbeat.
	if presence.SeenAt.UnixMilli() > 0 {
		row.LastHeartbeat = &presence.SeenAt
	}
	switch {
	case agent.Disabled || !expires.After(at):
		row.State = "disabled"
	case task.ID != "":
		row.State = "doing"
	case presence.SeenAt.After(at.Add(-5 * time.Minute)):
		row.State = "online"
	}
	return row, nil
}

func projectAgentCredentialExpiry(ctx context.Context, view Snapshot, id string, generation int64, grant runtimeGrant, at time.Time) (time.Time, error) {
	var last time.Time
	for ; generation > 0; generation-- {
		key, found, err := record[string](ctx, view, credentialGenerationKey(id, generation))
		if err != nil {
			return time.Time{}, err
		}
		if !found {
			continue
		}
		token, found, err := record[runtimeCredential](ctx, view, key)
		if err != nil {
			return time.Time{}, err
		}
		if !found || token.Agent != id || token.Generation != generation {
			return time.Time{}, ErrNodeIntegrity
		}
		if token.Project != grant.Project || token.GrantEpoch != grant.CredentialEpoch {
			continue
		}
		if token.activeAt(at) {
			return token.Expires, nil
		}
		if last.IsZero() && token.RevokedAt == nil {
			last = token.Expires
		}
	}
	return last, nil
}

func addProjectAgent(ctx context.Context, view Snapshot, project *runtimeProject, id string) error {
	ids, err := projectAgentIDs(ctx, view, *project)
	if err != nil {
		return err
	}
	index, found := slices.BinarySearch(ids, id)
	if !found {
		ids = slices.Insert(ids, index, id)
	}
	project.Agents = ids
	return nil
}

func projectAgentIDs(ctx context.Context, view Snapshot, project runtimeProject) ([]string, error) {
	ids := project.Agents
	if ids == nil {
		// Legacy roots carry the same grants. The next grant write publishes their directory.
		ids = []string{}
		prefix := "grant/" + project.ID + "/"
		if err := walkReachableNodes(ctx, view.head.root, view.readNodeBody, func(_ string, node treeNode, _ []byte) error {
			if id, found := strings.CutPrefix(node.Key, prefix); found {
				ids = append(ids, id)
			}
			return nil
		}); err != nil {
			return nil, err
		}
		slices.Sort(ids)
	}
	for i, id := range ids {
		if id == runtimeOwner || !storage.ValidRuntimeIdentifier(id) || (i > 0 && ids[i-1] >= id) {
			return nil, ErrNodeIntegrity
		}
	}
	return ids, nil
}
