// SPDX-License-Identifier: GPL-3.0-only
package storage

import "context"

// TaskHierarchy is the current parent coordinate and direct-child counts.
type TaskHierarchy struct {
	Parent                             string
	Todo, Doing, Review, Done, Blocked int
}

// RuntimeTaskParent binds a new draft to one existing task or another
// draft in the same atomic batch.
type RuntimeTaskParent struct {
	ChildRef, ParentTaskID, ParentRef string
}

type RuntimeTaskHierarchyBatch struct {
	RuntimeTaskBatch
	Parents []RuntimeTaskParent
}

// Backends without this capability have no way to accept a hierarchy draft
// through their legacy task-creation entry point.
type RuntimeTaskHierarchyWriter interface {
	RuntimeTaskHierarchyReady(context.Context) (bool, error)
	CreateRuntimeTaskHierarchy(context.Context, RuntimeTaskHierarchyBatch) ([]RuntimeTask, error)
}
