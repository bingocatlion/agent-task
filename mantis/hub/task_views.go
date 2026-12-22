// SPDX-License-Identifier: GPL-3.0-only
package hub

import "mantis.local/mantis/hub/storage"

func runtimeTask(row storage.RuntimeTask) Task {
	out := Task{ReviewedDone: row.ReviewedDone, MVPStage: row.MVPStage, ID: row.ID, Project: row.Project, Change: row.Change, SpecKey: row.Key, Title: row.Title, Status: row.Status,
		Version: row.Version, Source: row.Source, Description: row.Description, Priority: row.Priority, Attempt: int(row.Attempt),
		SubmissionRevision: int(row.Revision), SpecSyncStatus: row.SyncStatus, ClaimedBy: row.Holder, LeaseUntil: row.LeaseUntil,
		LeaseGeneration: row.Generation, Labels: row.Labels, HumanOnly: row.HumanOnly, Dependencies: runtimeTaskDependencies(row.Dependencies)}
	if row.Hierarchy != nil {
		applyTaskHierarchy(&out, *row.Hierarchy)
	}
	return out
}

func runtimeTaskDependencies(rows []storage.RuntimeDependency) []TaskDependency {
	var out []TaskDependency
	for _, dep := range rows {
		out = append(out, TaskDependency{ID: dep.ID, Change: dep.Change, SpecKey: dep.Key,
			Title: dep.Title, Status: dep.Status, Satisfied: dep.Satisfied})
	}
	return out
}

func runtimeTasks(rows []storage.RuntimeTask) []Task {
	out := make([]Task, 0, len(rows))
	for _, row := range rows {
		out = append(out, runtimeTask(row))
	}
	return out
}

func runtimeTaskDetail(row storage.RuntimeTask) TaskDetail {
	out := TaskDetail{Task: runtimeTask(row), Notes: make([]Note, 0, len(row.Notes))}
	if row.Checkpoint != nil {
		out.Snapshot = &row.Checkpoint.Snapshot
		out.SnapshotAuthor = row.Checkpoint.Author
	}
	for _, note := range row.Notes {
		out.Notes = append(out.Notes, Note{ID: note.ID, Author: note.Author, Kind: note.Kind, Body: note.Body, Created: note.Created})
	}
	return out
}
