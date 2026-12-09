// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeProjectViews = (*TenantStore)(nil)

const projectDirectoryKey = "project-directory"

// RuntimeProjects lists the projects accessible to a project-wide credential.
func (s *TenantStore) RuntimeProjects(ctx context.Context, tenant, credential string) (_ []storage.RuntimeProject, resultErr error) {
	if !storage.ValidRuntimeIdentifier(tenant) {
		return nil, runtimeFault("VALIDATION", "Supply a valid tenant.")
	}
	snapshot, err := s.OpenSnapshot(ctx, tenant)
	if err != nil {
		return nil, err
	}
	defer snapshot.finishSnapshotRead(ctx, &resultErr)
	snapshot.verifiedNodes = make(map[string]treeNode)
	actor, _, err := resolveRuntimeActor(ctx, snapshot, "", credential, true)
	if err != nil {
		return nil, err
	}
	if actor.CredentialPolicy != "" {
		return nil, runtimeFault("FORBIDDEN", "Project listing requires a project-wide credential.")
	}
	if !actor.Owner {
		project, err := projectRecord(ctx, snapshot, actor.Project)
		if err != nil {
			return nil, err
		}
		return []storage.RuntimeProject{project.RuntimeProject}, nil
	}
	ids, err := readProjectDirectory(ctx, snapshot)
	if err != nil {
		return nil, err
	}
	projects := make([]storage.RuntimeProject, 0, len(ids))
	for _, id := range ids {
		project, err := projectRecord(ctx, snapshot, id)
		if err != nil {
			return nil, err
		}
		projects = append(projects, project.RuntimeProject)
	}
	return projects, nil
}

func readProjectDirectory(ctx context.Context, snapshot Snapshot) ([]string, error) {
	ids, found, err := record[[]string](ctx, snapshot, projectDirectoryKey)
	if err != nil {
		return nil, err
	}
	if !found {
		// Roots published before the directory was introduced still carry project leaves.
		err := walkReachable(ctx, snapshot.head.root, snapshot.readNodeBody, func(ref string, body []byte) {
			node, err := decodeTreeNode(ref, body)
			if err == nil {
				if id, project := strings.CutPrefix(node.Key, "project/"); project {
					ids = append(ids, id)
				}
			}
		})
		if err != nil {
			return nil, err
		}
		slices.Sort(ids)
	}
	for i, id := range ids {
		if !storage.ValidRuntimeIdentifier(id) || (i > 0 && id <= ids[i-1]) {
			return nil, ErrNodeIntegrity
		}
	}
	return ids, nil
}

// AuthenticateRuntime resolves the channel and current grant for transport discovery.
func (s *TenantStore) AuthenticateRuntime(ctx context.Context, tenant, credential string) (_ storage.RuntimeActor, resultErr error) {
	if !storage.ValidRuntimeIdentifier(tenant) {
		return storage.RuntimeActor{}, runtimeFault("VALIDATION", "Supply a valid tenant.")
	}
	if _, native := s.db.(nativeTenantProtection); native {
		authenticate := s.authenticateAtStableHead
		if _, batch := s.db.(batchNodeReader); batch && ctx.Value(taskCreationTransportAuthKey{}) != nil && credential != "" {
			authenticate = s.enqueueTransportAuthentication
		}
		if actor, checked, err := authenticate(ctx, tenant, credential); checked || err != nil {
			return actor, err
		}
	}
	snapshot, err := s.OpenSnapshot(ctx, tenant)
	if errors.Is(err, ErrCollectionActive) {
		if err := s.recoverKnowledgeRetentionFence(ctx, tenant, credential); err != nil {
			return storage.RuntimeActor{}, err
		}
		snapshot, err = s.OpenSnapshot(ctx, tenant)
	}
	if err != nil {
		return storage.RuntimeActor{}, err
	}
	defer snapshot.finishSnapshotRead(ctx, &resultErr)
	snapshot.verifiedNodes = make(map[string]treeNode)
	actor, _, err := resolveRuntimeActor(ctx, snapshot, "", credential, true)
	return actor, err
}

// authenticateAtStableHead limits the unpinned view to transport authentication.
// Collection preserves the published root. If publication moves during the
// lookup, discard every value, including negative results, and use a pinned
// snapshot. Command authorization still runs against each command's own root.
func (s *TenantStore) authenticateAtStableHead(ctx context.Context, tenant, credential string) (storage.RuntimeActor, bool, error) {
	var empty storage.RuntimeActor
	view, ready, err := s.openTransportAuthView(ctx, tenant)
	if !ready || err != nil {
		return empty, false, err
	}
	actor, _, authErr := resolveRuntimeActor(ctx, view, "", credential, true)
	current, err := s.Read(ctx, tenant)
	if err != nil || !sameTenantHeadPosition(current.head, view.head) {
		return empty, false, err
	}
	return actor, true, authErr
}

func (s *TenantStore) openTransportAuthView(ctx context.Context, tenant string) (Snapshot, bool, error) {
	protection, err := s.tenantProtection(ctx, tenant)
	if err != nil || protection.Collection != nil {
		return Snapshot{}, false, err
	}
	view, err := s.Read(ctx, tenant)
	if err != nil {
		return Snapshot{}, false, err
	}
	view.readScope = &snapshotReadScope{}
	view.verifiedNodes = make(map[string]treeNode)
	return view, true, nil
}

// CheckRuntimeProjectRead checks whether the credential may open a project-wide stream.
func (s *TenantStore) CheckRuntimeProjectRead(ctx context.Context, key storage.ProjectKey, credential string) (resultErr error) {
	if !validProject(key) {
		return runtimeFault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	snapshot, _, err := s.projectRead(ctx, key, credential)
	if err != nil {
		return err
	}
	snapshot.finishSnapshotRead(ctx, &resultErr)
	return resultErr
}

// ListRuntimeTasks returns task summaries in change and queue order.
func (s *TenantStore) ListRuntimeTasks(ctx context.Context, key storage.ProjectKey, credential, change string) (_ []storage.RuntimeTask, resultErr error) {
	if !validProject(key) || (change != "" && !storage.ValidRuntimeIdentifier(change)) {
		return nil, runtimeFault("VALIDATION", "Supply a valid project and change.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	snapshot, project, err := s.projectRead(ctx, key, credential)
	if err != nil {
		return nil, err
	}
	defer snapshot.finishSnapshotRead(ctx, &resultErr)
	entries, err := orderedProjectTasks(ctx, snapshot, project)
	if err != nil {
		return nil, err
	}
	rows := make([]storage.RuntimeTask, 0, len(entries))
	for _, entry := range entries {
		if change == "" || entry.row.Change == change {
			rows = append(rows, taskSummary(entry.row))
		}
	}
	return rows, nil
}

// SnapshotRuntimeProject reads the board, dependency state and cursor from one authorized root.
func (s *TenantStore) SnapshotRuntimeProject(ctx context.Context, key storage.ProjectKey, credential string) (_ storage.RuntimeProjectSnapshot, resultErr error) {
	var empty storage.RuntimeProjectSnapshot
	if !validProject(key) {
		return empty, runtimeFault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	snapshot, project, err := s.projectRead(ctx, key, credential)
	if err != nil {
		return empty, err
	}
	defer snapshot.finishSnapshotRead(ctx, &resultErr)
	entries, err := orderedProjectTasks(ctx, snapshot, project)
	if err != nil {
		return empty, err
	}
	byID := make(map[string]*storage.RuntimeTask, len(entries))
	for i := range entries {
		byID[entries[i].row.ID] = &entries[i].row
	}
	view := storage.RuntimeProjectSnapshot{Tasks: make([]storage.RuntimeTask, 0, len(entries)), Cursor: project.Cursor}
	for _, entry := range entries {
		row := taskSummary(entry.row)
		for _, dependency := range entry.row.Dependencies {
			prerequisite := byID[dependency.ID]
			if prerequisite == nil {
				return empty, ErrNodeIntegrity
			}
			row.Dependencies = append(row.Dependencies, runtimeDependencySummary(project, *prerequisite))
		}
		view.Tasks = append(view.Tasks, row)
	}
	return view, nil
}

func orderedProjectTasks(ctx context.Context, snapshot Snapshot, project runtimeProject) ([]projectTask, error) {
	// Reuse the paths verified during authorization and keep matching leaves for this pinned read.
	snapshot.verifiedLeaves = make(map[string][]byte)
	positions, err := projectTaskPositions(ctx, snapshot, project, true)
	if err != nil {
		return nil, err
	}
	if err := prefetchProjectTaskRecords(ctx, snapshot, project.ID, positions); err != nil {
		return nil, err
	}
	entries, err := loadProjectTasks(ctx, snapshot, project, positions)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(entries, func(a, b projectTask) int {
		return cmp.Or(cmp.Compare(a.row.Change, b.row.Change), cmp.Compare(a.position, b.position),
			cmp.Compare(a.ordinal, b.ordinal), cmp.Compare(a.row.ID, b.row.ID))
	})
	return entries, nil
}

func prefetchProjectTaskRecords(ctx context.Context, snapshot Snapshot, project string, positions []taskPosition) error {
	var keys []string
	for _, pos := range positions {
		key := taskRecordKey(project, pos.TaskID)
		if _, loaded := snapshot.verifiedLeaves[key]; !loaded {
			keys = append(keys, key)
		}
	}
	return snapshot.prefetchKeys(ctx, keys)
}

func taskSummary(row storage.RuntimeTask) storage.RuntimeTask {
	row.Notes, row.Checkpoint, row.Dependencies = nil, nil, nil
	return row
}
