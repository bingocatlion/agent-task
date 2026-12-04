// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"slices"

	"mantis.local/mantis/hub/storage"
)

const (
	taskDependencyFamily     = "task-dependency"
	dependencyAddedCommand   = "dependency_added"
	dependencyRemovedCommand = "dependency_removed"
)

func dependencyEdgesKey(project, id string) string {
	return taskDependencyFamily + "/" + project + "/" + id
}

// EditRuntimeTaskDependency edits the active graph and retains each edge's origin.
func (s *TenantStore) EditRuntimeTaskDependency(ctx context.Context, in storage.RuntimeTaskDependencyEdit) (storage.RuntimeTask, error) {
	if !storage.ValidRuntimeIdentifier(in.PrerequisiteID) {
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "A valid prerequisite ID is required.")
	}
	if in.TaskID == in.PrerequisiteID {
		return storage.RuntimeTask{}, dependencyCycle()
	}
	kind := dependencyRemovedCommand
	if in.Enabled {
		kind = dependencyAddedCommand
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return s.editRuntimeTask(ctx, in.RuntimeTaskEdit, kind, false, func(tx *runtimeMutation, held *heldTask) error {
		changed, err := tx.changeRuntimeDependency(ctx, held, in.PrerequisiteID, in.Enabled)
		if err != nil || !changed {
			return err
		}
		return tx.publishTaskEdit(held, kind)
	})
}

func (tx *runtimeMutation) changeRuntimeDependency(ctx context.Context, held *heldTask, prerequisiteID string, enable bool) (bool, error) {
	prerequisite, err := loadTaskRecord(ctx, tx.snapshot, held.project.ID, prerequisiteID)
	if err != nil {
		return false, err
	}
	edges, err := readRuntimeDependencyEdges(ctx, tx.snapshot, held.row)
	if err != nil {
		return false, err
	}
	idx, found := slices.BinarySearchFunc(edges, prerequisiteID,
		func(edge storage.RuntimeDependencyEdge, id string) int { return cmp.Compare(edge.PrerequisiteID, id) })
	if (found && edges[idx].Enabled == enable) || (!found && !enable) {
		return false, nil
	}
	deps := held.row.Dependencies
	depIdx, _ := slices.BinarySearchFunc(deps, prerequisiteID,
		func(dep storage.RuntimeDependency, id string) int { return cmp.Compare(dep.ID, id) })
	if enable {
		if err := checkRuntimeDependencyCycle(ctx, tx.snapshot, held.row, prerequisite); err != nil {
			return false, err
		}
		held.row.Dependencies = slices.Insert(deps, depIdx, runtimeDependencySummary(held.project, prerequisite))
	} else {
		held.row.Dependencies = slices.Delete(deps, depIdx, depIdx+1)
	}
	if found {
		edges[idx].Enabled = enable
	} else {
		edges = slices.Insert(edges, idx, storage.RuntimeDependencyEdge{PrerequisiteID: prerequisiteID, Source: "manual", Enabled: true})
	}
	return true, tx.put(dependencyEdgesKey(held.project.ID, held.row.ID), edges)
}

func readRuntimeDependencyEdges(ctx context.Context, snap Snapshot, row storage.RuntimeTask) ([]storage.RuntimeDependencyEdge, error) {
	edges, found, err := record[[]storage.RuntimeDependencyEdge](ctx, snap, dependencyEdgesKey(row.Project, row.ID))
	if err != nil {
		return nil, err
	}
	if !found {
		edges = initialDependencyEdges(row)
	}
	return edges, validateRuntimeDependencyEdges(row, edges)
}

func initialDependencyEdges(row storage.RuntimeTask) []storage.RuntimeDependencyEdge {
	// Existing tasks were only assigned edges at creation or checklist import.
	edges := make([]storage.RuntimeDependencyEdge, 0, len(row.Dependencies))
	for _, dep := range row.Dependencies {
		edges = append(edges, storage.RuntimeDependencyEdge{PrerequisiteID: dep.ID, Source: row.Source, Enabled: true})
	}
	return edges
}

func validateRuntimeDependencyEdges(row storage.RuntimeTask, edges []storage.RuntimeDependencyEdge) error {
	active := 0
	for i, edge := range edges {
		if !storage.ValidRuntimeIdentifier(edge.PrerequisiteID) || edge.PrerequisiteID == row.ID ||
			(edge.Source != "manual" && (edge.Source != "openspec" || row.Source != "openspec")) ||
			(i > 0 && edge.PrerequisiteID <= edges[i-1].PrerequisiteID) {
			return ErrNodeIntegrity
		}
		if edge.Enabled {
			if active >= len(row.Dependencies) || row.Dependencies[active].ID != edge.PrerequisiteID {
				return ErrNodeIntegrity
			}
			active++
		}
	}
	if active != len(row.Dependencies) {
		return ErrNodeIntegrity
	}
	return nil
}

func dependencyCycle() error {
	return runtimeFault("DEPENDENCY_CYCLE", "This prerequisite would create a dependency cycle.")
}

func checkRuntimeDependencyCycle(ctx context.Context, snap Snapshot, target, first storage.RuntimeTask) error {
	row := first
	seen := map[string]bool{first.ID: true}
	var pending []string
	for {
		for _, dep := range row.Dependencies {
			if dep.ID == target.ID {
				return dependencyCycle()
			}
			if !seen[dep.ID] {
				seen[dep.ID] = true
				pending = append(pending, dep.ID)
			}
		}
		if len(pending) == 0 {
			return nil
		}
		id := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		var err error
		row, err = loadTaskRecord(ctx, snap, target.Project, id)
		if err != nil {
			return err
		}
	}
}
