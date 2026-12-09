// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func archiveHistoryFamily(family, coordinate string) bool {
	switch family {
	case "checkpoint", "submission", "plan-task":
		return true
	case "receipt":
		kind, _, _ := strings.Cut(coordinate, "/")
		switch kind {
		case "create-task", storage.TaskCheckpointCommand, storage.TaskHeartbeatCommand, storage.TaskNoteCommand,
			releaseTaskCommand, editTaskCommand, reorderTaskCommand, dependencyAddedCommand, dependencyRemovedCommand, "task-handoff", "review-task":
			return true
		}
	}
	return false
}

func projectArchiveHistory(ctx context.Context, records map[string][]byte, projects map[string]*archiveProject,
	authority storage.RuntimeArchiveAuthority) (storage.RuntimeArchiveHistory, error) {
	var empty, out storage.RuntimeArchiveHistory
	agents := make(map[string]bool)
	credentials := make(map[string]storage.RuntimeArchiveCredential)
	for _, agent := range authority.Agents {
		agents[agent.ID] = true
	}
	for _, credential := range authority.Credentials {
		credentials[credential.Digest] = credential
	}
	checkpointCounts := make(map[string]int)
	parts, matchedParts := 0, 0
	for _, key := range slices.Sorted(maps.Keys(records)) {
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		family, coordinate, _ := strings.Cut(key, "/")
		fields := strings.Split(coordinate, "/")
		body := records[key]
		if family == "receipt" {
			kind := fields[0]
			if kind == "create-task" && len(fields) == 5 {
				parts++
				continue
			}
			if len(fields) != 4 || projects[fields[1]] == nil || !agents[fields[2]] || !storage.ValidRuntimeIdentifier(fields[3]) {
				return empty, ErrNodeIntegrity
			}
			command := storage.CommandKey{Kind: kind, Project: fields[1], Principal: fields[2], RequestID: fields[3]}
			receipt, count, err := projectArchiveCommandReceipt(key, command, records, projects[fields[1]])
			if err != nil {
				return empty, err
			}
			matchedParts += count
			out.CommandReceipts = append(out.CommandReceipts, receipt)
			continue
		}
		projectID := fields[0]
		project := projects[projectID]
		if project == nil {
			return empty, ErrNodeIntegrity
		}
		switch family {
		case "checkpoint":
			if len(fields) != 3 {
				return empty, ErrNodeIntegrity
			}
			task, found := project.tasks[fields[1]]
			checkpoint, err := decodeArchiveValue[storage.TaskCheckpoint](body)
			if err != nil || !found || task.Checkpoint == nil || checkpoint.Version <= 0 || checkpoint.Version > task.Checkpoint.Version ||
				key != checkpointKey(projectID, task.ID, checkpoint.Version) || !agents[checkpoint.Author] || checkpoint.SavedAt.IsZero() {
				return empty, ErrNodeIntegrity
			}
			if _, err := storage.EncodeTaskCheckpoint(checkpoint.Snapshot); err != nil {
				return empty, ErrNodeIntegrity
			}
			if checkpoint.Version == task.Checkpoint.Version && !reflect.DeepEqual(checkpoint, *task.Checkpoint) {
				return empty, ErrNodeIntegrity
			}
			checkpointCounts[taskRecordKey(projectID, task.ID)]++
			out.Checkpoints = append(out.Checkpoints, storage.RuntimeArchiveCheckpoint{Project: projectID, TaskID: task.ID, Checkpoint: checkpoint})
		case "submission":
			if len(fields) != 2 {
				return empty, ErrNodeIntegrity
			}
			task, found := project.tasks[fields[1]]
			submission, err := decodeArchiveValue[runtimeSubmission](body)
			digest, valid := strings.CutPrefix(submission.CredentialKey, "credential/")
			credential, credentialFound := credentials[digest]
			if err != nil || !found || !valid || !credentialFound || credential.AgentID != submission.Actor ||
				credential.Project != projectID || submission.Revision != task.Revision || submission.Revision < 1 {
				return empty, ErrNodeIntegrity
			}
			out.Submissions = append(out.Submissions, storage.RuntimeArchiveSubmission{Project: projectID, TaskID: task.ID,
				Author: submission.Actor, Revision: submission.Revision, CredentialDigest: digest})
		case "plan-task":
			if len(fields) != 3 {
				return empty, ErrNodeIntegrity
			}
			entry, err := decodeArchiveValue[checklistTask](body)
			task, found := project.tasks[entry.ID]
			plan, planFound := project.plans[fields[1]]
			if err != nil || !found || !planFound || !slices.Contains(plan.Keys, fields[2]) || task.Source != "openspec" ||
				task.Change != fields[1] || task.Key != fields[2] || !validNodeRef(entry.Fingerprint) {
				return empty, ErrNodeIntegrity
			}
			out.Checklist = append(out.Checklist, storage.RuntimeArchiveChecklistEntry{Project: projectID, Change: task.Change,
				SpecKey: task.Key, TaskID: task.ID, Fingerprint: entry.Fingerprint})
		}
	}
	if parts != matchedParts {
		return empty, ErrNodeIntegrity
	}
	for id, project := range projects {
		for _, task := range project.tasks {
			if task.Checkpoint != nil && (task.Checkpoint.Version < 1 || int64(checkpointCounts[taskRecordKey(id, task.ID)]) != task.Checkpoint.Version) {
				return empty, ErrNodeIntegrity
			}
			if task.Revision > 0 && records[submissionKey(id, task.ID)] == nil {
				return empty, ErrNodeIntegrity
			}
			if task.Source == "openspec" && records[checklistTaskKey(id, task.Change, task.Key)] == nil {
				return empty, ErrNodeIntegrity
			}
		}
		for _, plan := range project.plans {
			seen := make(map[string]bool)
			for _, spec := range plan.Keys {
				if seen[spec] || records[checklistTaskKey(id, plan.Change, spec)] == nil {
					return empty, ErrNodeIntegrity
				}
				seen[spec] = true
			}
		}
	}
	slices.SortFunc(out.Checkpoints, func(a, b storage.RuntimeArchiveCheckpoint) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.TaskID, b.TaskID), cmp.Compare(a.Checkpoint.Version, b.Checkpoint.Version))
	})
	return out, nil
}

func projectArchiveCommandReceipt(key string, command storage.CommandKey, records map[string][]byte,
	project *archiveProject) (storage.RuntimeArchiveCommandReceipt, int, error) {
	empty := storage.RuntimeArchiveCommandReceipt{}
	out := storage.RuntimeArchiveCommandReceipt{CommandKey: command}
	var response any
	parts := 0
	switch command.Kind {
	case "create-task":
		receipt, err := decodeArchiveValue[taskReceipt](records[key])
		if err != nil || receipt.Count < 1 || receipt.Count > storage.MaxTaskBatch || !validNodeRef(receipt.ContentDigest) {
			return empty, 0, ErrNodeIntegrity
		}
		if receipt.Single != nil && receipt.Count != 1 {
			return empty, 0, ErrNodeIntegrity
		}
		tasks := make([]storage.RuntimeTask, 0, receipt.Count)
		seen := make(map[string]bool)
		for i := range receipt.Count {
			var task storage.RuntimeTask
			if receipt.Single == nil {
				task, err = decodeArchiveValue[storage.RuntimeTask](records[key+"/"+strconv.Itoa(i)])
				parts++
			} else {
				task = *receipt.Single
			}
			if err != nil || !validHistoricalTask(project, task) || seen[task.ID] || task.Source != "manual" ||
				task.Status != "todo" || task.Version != 1 {
				return empty, 0, ErrNodeIntegrity
			}
			seen[task.ID] = true
			tasks = append(tasks, task)
		}
		out.Fingerprint, out.InputDigest = receipt.Fingerprint, receipt.ContentDigest
		response = tasks
	case storage.TaskCheckpointCommand:
		receipt, err := decodeArchiveValue[checkpointReceipt](records[key])
		task := receipt.Result
		if err != nil || !validHistoricalTask(project, task) || task.Checkpoint == nil || task.Checkpoint.Author != command.Principal ||
			task.Status != "doing" || task.Holder != command.Principal || !matchesHistoricalCheckpoint(records, command.Project, task.ID, task.Checkpoint) {
			return empty, 0, ErrNodeIntegrity
		}
		out.Fingerprint, response = receipt.Fingerprint, task
	case storage.TaskHeartbeatCommand:
		receipt, err := decodeArchiveValue[heartbeatReceipt](records[key])
		task := receipt.Result
		if err != nil || !validHistoricalTask(project, task) || task.LeaseUntil == nil || task.Status != "doing" ||
			task.Holder != command.Principal || !matchesHistoricalCheckpoint(records, command.Project, task.ID, task.Checkpoint) {
			return empty, 0, ErrNodeIntegrity
		}
		out.Fingerprint, response = receipt.Fingerprint, task
	case storage.TaskNoteCommand, releaseTaskCommand:
		receipt, err := decodeArchiveValue[taskWriteReceipt](records[key])
		task := receipt.Result
		if err != nil || !validHistoricalTask(project, task) || !matchesHistoricalLifecycleNote(project, command, task) ||
			!matchesHistoricalCheckpoint(records, command.Project, task.ID, task.Checkpoint) {
			return empty, 0, ErrNodeIntegrity
		}
		out.Fingerprint, response = receipt.Fingerprint, task
	case editTaskCommand, reorderTaskCommand, dependencyAddedCommand, dependencyRemovedCommand:
		receipt, err := decodeArchiveValue[taskWriteReceipt](records[key])
		task := receipt.Result
		if err != nil || !validHistoricalTask(project, task) || (task.Status != "todo" && task.Status != "blocked") ||
			task.Holder != "" || task.LeaseUntil != nil ||
			!matchesHistoricalCheckpoint(records, command.Project, task.ID, task.Checkpoint) {
			return empty, 0, ErrNodeIntegrity
		}
		out.Fingerprint, response = receipt.Fingerprint, task
	case "task-handoff":
		receipt, err := decodeArchiveValue[runtimeHandoffReceipt](records[key])
		result := receipt.Result
		current, found := project.tasks[result.TaskID]
		if err != nil || !found || result.Version <= 0 || result.Version > current.Version ||
			(result.Status != "review" && result.Status != "todo" && result.Status != "blocked") ||
			result.SubmissionRevision < 0 || result.SubmissionRevision > current.Revision || (result.Status == "review" && result.SubmissionRevision == 0) ||
			result.Next != nil || result.NextLeaseLost || !matchesHistoricalCheckpoint(records, command.Project, result.TaskID, result.Checkpoint) {
			return empty, 0, ErrNodeIntegrity
		}
		out.Fingerprint, response = receipt.Fingerprint, result
	case "review-task":
		receipt, err := decodeArchiveValue[runtimeReviewReceipt](records[key])
		result := receipt.Result
		if err != nil || result.Task == nil || !validHistoricalTask(project, *result.Task) ||
			result.TaskID != result.Task.ID || result.Version != result.Task.Version || result.Revision != result.Task.Revision ||
			result.Revision < 1 || result.Status != result.Task.Status || (result.Status != "done" && result.Status != "todo") ||
			!matchesHistoricalCheckpoint(records, command.Project, result.TaskID, result.Task.Checkpoint) {
			return empty, 0, ErrNodeIntegrity
		}
		out.Fingerprint, response = receipt.Fingerprint, result
	}
	if !validNodeRef(out.Fingerprint) {
		return empty, 0, ErrNodeIntegrity
	}
	var err error
	out.Response, err = json.Marshal(response)
	return out, parts, err
}

func matchesHistoricalLifecycleNote(project *archiveProject, command storage.CommandKey, task storage.RuntimeTask) bool {
	if len(task.Notes) == 0 {
		return false
	}
	note := task.Notes[len(task.Notes)-1]
	if note.Author != command.Principal || note.ID < 1 || note.ID > int64(len(project.events)) || !validLifecycleNote(note.Body) {
		return false
	}
	event := project.events[note.ID-1]
	if event.TaskID != task.ID || event.Actor != note.Author || event.Status != task.Status || !event.At.Equal(note.Created) {
		return false
	}
	if command.Kind == storage.TaskNoteCommand {
		return event.Kind == "task_note_added"
	}
	expectedKind := "task_released"
	if command.Principal == runtimeOwner {
		expectedKind = "task_force_released"
	}
	return event.Kind == expectedKind && note.Kind == expectedKind &&
		task.Status == "todo" && task.Holder == "" && task.LeaseUntil == nil
}

func validHistoricalTask(project *archiveProject, task storage.RuntimeTask) bool {
	current, found := project.tasks[task.ID]
	return found && task.Project == project.source.ID && task.Version > 0 && task.Version <= current.Version &&
		task.Revision >= 0 && task.Revision <= current.Revision && task.Generation >= 0 && task.Generation <= current.Generation
}

func matchesHistoricalCheckpoint(records map[string][]byte, project, task string, checkpoint *storage.TaskCheckpoint) bool {
	if checkpoint == nil {
		return true
	}
	stored, err := decodeArchiveValue[storage.TaskCheckpoint](records[checkpointKey(project, task, checkpoint.Version)])
	return err == nil && reflect.DeepEqual(stored, *checkpoint)
}
