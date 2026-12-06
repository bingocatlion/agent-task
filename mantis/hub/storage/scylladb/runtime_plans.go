// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"

	"mantis.local/mantis/hub/storage"
)

type runtimePlan struct {
	storage.RuntimePlan
	RepositoryID, Digest string
	Keys                 []string
	ImportVersion        int64 `json:",omitempty"`
}

// version preserves the first published revision of plans saved before the version field was added.
func (plan runtimePlan) version() int64 {
	if plan.ImportVersion == 0 && plan.Change != "" {
		return 1
	}
	return plan.ImportVersion
}

type checklistTask struct{ ID, Fingerprint string }

func runtimePlanKey(project, change string) string { return "plan/" + project + "/" + change }

func checklistBatchKey(project string, cursor int64) string {
	return "plan-import/" + project + "/" + strconv.FormatInt(cursor, 10)
}

func checklistTaskKey(project, change, key string) string {
	return "plan-task/" + project + "/" + change + "/" + key
}

func ownerProject(ctx context.Context, snap Snapshot, key storage.ProjectKey, credential string) (runtimeProject, error) {
	actor, _, err := runtimeActor(ctx, snap, key.Project, credential)
	if err != nil {
		return runtimeProject{}, err
	}
	if !actor.Owner {
		return runtimeProject{}, runtimeFault("FORBIDDEN", "Owner access is required.")
	}
	return projectRecord(ctx, snap, key.Project)
}

func (s *TenantStore) ImportRuntimePlan(ctx context.Context, in storage.RuntimePlanImport) ([]storage.RuntimeTask, error) {
	if !validProject(in.ProjectKey) {
		return nil, runtimeFault("VALIDATION", "Supply a valid project.")
	}
	if err := storage.ValidateRuntimePlanImport(in, true); err != nil {
		return nil, err
	}
	in.Digest = strings.ToLower(in.Digest)
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) ([]storage.RuntimeTask, error) {
		project, err := ownerProject(ctx, tx.snapshot, in.ProjectKey, in.Credential)
		if err != nil {
			return nil, err
		}
		return in.RecordChecklistImport(ctx, receipts, receipts.replayOnly, func() ([]storage.RuntimeTask, error) {
			return tx.importRuntimePlan(ctx, project, in)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, in.Tenant, in.RequestID, credentialReceiptKey, plan)
	if errors.Is(err, ErrCommitUnknown) {
		if in.RequestID != "" {
			return nil, runtimeFault("COMMIT_UNKNOWN", "Replay the original checklist with the same request ID and parameters to reconcile the result.")
		}
		return nil, runtimeFault("COMMIT_UNKNOWN", "Read the change and retry the original checklist if necessary.")
	}
	return out, err
}

func (tx *runtimeMutation) importRuntimePlan(ctx context.Context, project runtimeProject, in storage.RuntimePlanImport) ([]storage.RuntimeTask, error) {
	key := runtimePlanKey(in.Project, in.Change)
	plan, found, err := record[runtimePlan](ctx, tx.snapshot, key)
	if err != nil {
		return nil, err
	}
	if plan.RepositoryID != "" && plan.RepositoryID != in.RepositoryID {
		return nil, runtimeFault("CONFLICT", "An existing plan must use its original repository binding.")
	}
	if in.RepositoryID != "" {
		if _, exists, err := readRuntimeRepository(ctx, tx.snapshot, in.Project, in.RepositoryID); err != nil {
			return nil, err
		} else if !exists {
			return nil, runtimeFault("NOT_FOUND", "Repository binding not found in the project.")
		}
	}
	rows, added, err := tx.importChecklistTasks(ctx, project, in, &plan)
	if err != nil {
		return nil, err
	}
	if in.RepositoryID != "" && len(plan.Keys) != len(in.Entries) {
		return nil, runtimeFault("CONFLICT", "The bound checklist omitted existing tasks.")
	}
	if !found {
		project.Plans = append(project.Plans, in.Change)
	}
	if in.Goal != "" {
		plan.Goal = in.Goal
	}
	version := plan.version()
	if version < 0 || version == math.MaxInt64 {
		return nil, ErrNodeIntegrity
	}
	plan.Change, plan.Updated = in.Change, tx.snapshot.observedTime()
	plan.RepositoryID, plan.Digest = in.RepositoryID, in.Digest
	plan.ImportVersion = version + 1
	if err := tx.put(key, plan); err != nil {
		return nil, err
	}
	before := project
	if err := tx.event(&project, storage.RuntimeProjectEvent{Actor: runtimeOwner, Kind: "plan_imported", At: plan.Updated}); err != nil {
		return nil, err
	}
	if err := tx.put(checklistBatchKey(project.ID, project.Cursor), added); err != nil {
		return nil, err
	}
	positions := make([]taskPosition, len(added))
	for i, id := range added {
		positions[i] = taskPosition{TaskID: id, Cursor: project.Cursor, Ordinal: i}
	}
	if err := tx.appendToTaskDirectory(ctx, before, positions); err != nil {
		return nil, err
	}
	return rows, tx.put("project/"+project.ID, project)
}

func (tx *runtimeMutation) importChecklistTasks(ctx context.Context, project runtimeProject, in storage.RuntimePlanImport, plan *runtimePlan) ([]storage.RuntimeTask, []string, error) {
	rows := make([]storage.RuntimeTask, len(in.Entries))
	byReference := make(map[string]storage.RuntimeTask, len(rows))
	var added []string
	newIDs := make(map[string]bool)
	for i, entry := range in.Entries {
		key := checklistTaskKey(in.Project, in.Change, entry.Key)
		index, found, err := record[checklistTask](ctx, tx.snapshot, key)
		if err != nil {
			return nil, nil, err
		}
		if found {
			if index.Fingerprint != entry.Fingerprint {
				return nil, nil, runtimeFault("CONFLICT", "Checklist text changed for "+entry.Key+". Resolve the source conflict before reimporting.")
			}
			rows[i], err = loadTaskRecord(ctx, tx.snapshot, in.Project, index.ID)
			if err != nil {
				return nil, nil, err
			}
			if rows[i].Source != "openspec" || rows[i].Change != in.Change || rows[i].Key != entry.Key {
				return nil, nil, ErrNodeIntegrity
			}
		} else {
			id := "task_" + rand.Text()
			if _, exists, err := tx.snapshot.Get(ctx, taskRecordKey(in.Project, id)); err != nil {
				return nil, nil, err
			} else if exists || newIDs[id] {
				return nil, nil, runtimeFault("CONFLICT", "The new task identifier is already assigned.")
			}
			row := storage.RuntimeTask{ID: id, Project: in.Project, Change: in.Change, Key: entry.Key,
				Title: entry.Title, Priority: entry.Priority, Source: "openspec", Status: "todo", SyncStatus: "pending", Version: 1}
			if entry.Done {
				row.Status, row.SyncStatus = "done", "synced"
			}
			rows[i] = row
			if err := tx.put(key, checklistTask{ID: row.ID, Fingerprint: entry.Fingerprint}); err != nil {
				return nil, nil, err
			}
			newIDs[row.ID] = true
			added = append(added, row.ID)
			plan.Keys = append(plan.Keys, entry.Key)
		}
		byReference[entry.Key] = rows[i]
	}
	plan.TaskCount += len(added)
	for i := range rows {
		row := &rows[i]
		deps, err := checklistDependencies(ctx, tx.snapshot, project, in.Change, in.Entries[i].Dependencies, byReference)
		if err != nil {
			return nil, nil, err
		}
		if newIDs[row.ID] {
			row.Dependencies = deps
			if err := tx.put(taskRecordKey(in.Project, row.ID), *row); err != nil {
				return nil, nil, err
			}
		} else if err := reconcileChecklistDependencies(ctx, tx.snapshot, project, row, deps); err != nil {
			return nil, nil, err
		}
	}
	return rows, added, nil
}

func reconcileChecklistDependencies(ctx context.Context, snap Snapshot, project runtimeProject,
	row *storage.RuntimeTask, proposed []storage.RuntimeDependency) error {
	edges, err := readRuntimeDependencyEdges(ctx, snap, *row)
	if err != nil {
		return err
	}
	imported := slices.DeleteFunc(edges, func(edge storage.RuntimeDependencyEdge) bool { return edge.Source != "openspec" })
	if !slices.EqualFunc(imported, proposed, func(a storage.RuntimeDependencyEdge, b storage.RuntimeDependency) bool {
		return a.PrerequisiteID == b.ID
	}) {
		return runtimeFault("CONFLICT", "An existing task's dependencies changed.")
	}
	return refreshTaskDependencies(ctx, snap, project, row)
}

func checklistDependencies(ctx context.Context, snap Snapshot, project runtimeProject, change string, refs []string, byReference map[string]storage.RuntimeTask) ([]storage.RuntimeDependency, error) {
	var deps []storage.RuntimeDependency
	for _, ref := range refs {
		row, exists := byReference[ref]
		if !exists {
			otherChange, key, qualified := storage.CrossChangePlanDependency(ref, change)
			if !qualified {
				return nil, runtimeFault("VALIDATION", "The prerequisite is absent from this change.")
			}
			index, found, err := record[checklistTask](ctx, snap, checklistTaskKey(project.ID, otherChange, key))
			if err != nil {
				return nil, err
			}
			if !found {
				return nil, runtimeFault("VALIDATION", "The cross-change prerequisite is absent from this project.")
			}
			row, err = loadTaskRecord(ctx, snap, project.ID, index.ID)
			if err != nil {
				return nil, err
			}
			if row.Change != otherChange || row.Key != key || row.Source != "openspec" {
				return nil, ErrNodeIntegrity
			}
			byReference[ref] = row
		}
		deps = append(deps, storage.RuntimeDependency{ID: row.ID, Change: row.Change, Key: row.Key, Title: row.Title,
			Status: row.Status, Satisfied: row.Status == "done" || (project.UnblockOn == "review" && row.Status == "review")})
	}
	slices.SortFunc(deps, func(a, b storage.RuntimeDependency) int { return cmp.Compare(a.ID, b.ID) })
	return slices.CompactFunc(deps, func(a, b storage.RuntimeDependency) bool { return a.ID == b.ID }), nil
}

func (s *TenantStore) ListRuntimePlans(ctx context.Context, key storage.ProjectKey, credential, change string) (_ []storage.RuntimePlan, resultErr error) {
	if !validProject(key) || (change != "" && !storage.ValidRuntimeIdentifier(change)) {
		return nil, runtimeFault("VALIDATION", "Supply a valid project and change.")
	}
	snap, project, err := s.projectRead(ctx, key, credential)
	if err != nil {
		return nil, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	changes := project.Plans
	if change != "" {
		if !slices.Contains(changes, change) {
			return nil, nil
		}
		changes = []string{change}
	}
	plans := make([]storage.RuntimePlan, 0, len(changes))
	for _, id := range changes {
		plan, found, err := record[runtimePlan](ctx, snap, runtimePlanKey(key.Project, id))
		if err != nil {
			return nil, err
		}
		if !found || plan.Change != id {
			return nil, ErrNodeIntegrity
		}
		plans = append(plans, plan.RuntimePlan)
	}
	slices.SortFunc(plans, func(a, b storage.RuntimePlan) int {
		if order := b.Updated.Compare(a.Updated); order != 0 {
			return order
		}
		return cmp.Compare(a.Change, b.Change)
	})
	return plans, nil
}
