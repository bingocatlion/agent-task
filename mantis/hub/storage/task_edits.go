// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"math"
	"slices"
	"strings"
)

type RuntimeTaskEdit struct {
	TaskAccess
	ExpectedVersion        int64
	RequestID, InputSHA256 string
}

type RuntimeTaskUpdate struct {
	RuntimeTaskEdit
	Title, Description, Status *string
	Priority                   *int
	Labels                     *[]string
	HumanOnly                  *bool
}

type RuntimeTaskDependencyEdit struct {
	RuntimeTaskEdit
	PrerequisiteID string
	Enabled        bool
}

type RuntimeTaskReorder struct {
	RuntimeTaskEdit
	AnchorID, Side        string
	ExpectedAnchorVersion int64
}

type TaskQueuePosition struct {
	ID       string
	Position int64
}

// ReorderTaskPositions calculates changed slots for a queue sorted by position
// and ID. Imported tasks can share a slot, so a move also resolves slot ties.
func ReorderTaskPositions(group []TaskQueuePosition, taskID, anchorID, side string) (changes []TaskQueuePosition, found bool) {
	from := slices.IndexFunc(group, func(row TaskQueuePosition) bool { return row.ID == taskID })
	anchor := slices.IndexFunc(group, func(row TaskQueuePosition) bool { return row.ID == anchorID })
	if from < 0 || anchor < 0 {
		return nil, false
	}
	to := anchor
	if from < anchor {
		to--
	}
	if side == "after" {
		to++
	}
	if from == to {
		return nil, true
	}
	slots := make([]int64, len(group))
	for i, row := range group {
		slots[i] = row.Position
		if i > 0 {
			slots[i] = max(slots[i], slots[i-1]+1)
		}
	}
	moved := group[from]
	group = slices.Insert(slices.Delete(group, from, from+1), to, moved)
	for i, row := range group {
		if row.Position != slots[i] {
			changes = append(changes, TaskQueuePosition{ID: row.ID, Position: slots[i]})
		}
	}
	return changes, true
}

// ValidRuntimeTaskUpdateFields validates the partial metadata shared by native task stores.
func ValidRuntimeTaskUpdateFields(in RuntimeTaskUpdate) bool {
	if in.Title != nil && (strings.TrimSpace(*in.Title) == "" || len(*in.Title) > MaxTaskTitle || !ValidTaskText(*in.Title)) ||
		in.Description != nil && (len(*in.Description) > MaxTaskDescription || !ValidTaskText(*in.Description)) ||
		in.Priority != nil && (*in.Priority < math.MinInt32 || *in.Priority > math.MaxInt32) ||
		in.Status != nil && *in.Status != "todo" && *in.Status != "blocked" {
		return false
	}
	return in.Labels == nil || (len(*in.Labels) <= MaxTaskLabels &&
		!slices.ContainsFunc(*in.Labels, func(label string) bool { return !ValidRuntimeIdentifier(label) }))
}

// ApplyRuntimeTaskUpdate overlays only requested fields and reports a real change.
func ApplyRuntimeTaskUpdate(row *RuntimeTask, in RuntimeTaskUpdate) bool {
	prior := *row
	if in.Title != nil {
		row.Title = *in.Title
	}
	if in.Description != nil {
		row.Description = *in.Description
	}
	if in.Priority != nil {
		row.Priority = *in.Priority
	}
	if in.Status != nil {
		row.Status = *in.Status
	}
	if in.HumanOnly != nil {
		row.HumanOnly = *in.HumanOnly
	}
	if in.Labels != nil {
		labels := slices.Clone(*in.Labels)
		slices.Sort(labels)
		row.Labels = slices.Compact(labels)
	}
	return prior.Title != row.Title || prior.Description != row.Description || prior.Priority != row.Priority ||
		prior.Status != row.Status || prior.HumanOnly != row.HumanOnly || !slices.Equal(prior.Labels, row.Labels)
}
