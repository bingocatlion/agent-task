// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"slices"

	"mantis.local/mantis/hub/storage"
)

type mongoReturnRunnerRows struct {
	archive  mongoArchiveRows
	projects []archivedMongoProject
	tasks    []taskDocument
}

func projectMongoReturnRunner(ctx context.Context, documents map[string][]any, tenant string, source storage.RuntimeArchiveRunner) (mongoReturnRunnerRows, error) {
	projection := mongoReturnRunnerRows{archive: mongoArchiveRows{
		tenant: tenant, projects: make(map[projectID]archivedMongoProject), tasks: make(map[taskID]taskDocument),
		events: make(map[eventID]eventDocument), runnerBindings: make(map[runnerBindingID]runnerBinding),
		runnerDispatches: make(map[runnerDispatchID]runnerDispatch), unmapped: make(map[string]int),
	}}
	archive := &projection.archive
	for _, value := range documents[projectCollection] {
		row := value.(archivedMongoProject)
		archive.projects[row.State.ID] = row
	}
	for _, value := range documents[taskCollection] {
		row := value.(taskDocument)
		archive.tasks[row.ID] = row
	}
	for _, value := range documents[eventCollection] {
		row := value.(eventDocument)
		archive.events[row.ID] = row
	}
	if err := projectMongoReturnRunnerPolicies(documents, &projection, source); err != nil {
		return projection, err
	}
	runs, err := groupMongoReturnRunnerDispatches(archive, source.Dispatches)
	if err != nil {
		return projection, err
	}
	history, err := archive.projectRunnerRetries(ctx, runs)
	if err != nil {
		return projection, err
	}
	tasks := slices.Clone(documents[taskCollection])
	for i, value := range tasks {
		task := value.(taskDocument)
		if changes := runs[task.ID]; len(changes) != 0 {
			task, err = projectMongoReturnRunnerTask(documents, archive, task, changes, history[task.ID])
			if err != nil {
				return projection, err
			}
			if task.RunnerRetry {
				projection.tasks = append(projection.tasks, task)
				tasks[i] = task
			}
		}
	}
	documents[taskCollection] = tasks
	return projection, nil
}

func projectMongoReturnRunnerPolicies(documents map[string][]any, projection *mongoReturnRunnerRows, source storage.RuntimeArchiveRunner) error {
	archive := &projection.archive
	for _, binding := range source.Bindings {
		id := runnerBindingID{Scope: projectID{Tenant: archive.tenant, Project: binding.Project}, Binding: binding.ID}
		_, projectExists := archive.projects[id.Scope]
		if !projectExists || !validArchivedRunnerBinding(binding, id) || archive.runnerBindings[id].Value.ID != "" {
			return fault("SOURCE_MISMATCH", "A PostgreSQL return Runner binding has invalid or duplicate coordinates.")
		}
		row := runnerBinding{ID: id, Value: binding}
		archive.runnerBindings[id] = row
		documents[runnerBindingCollection] = append(documents[runnerBindingCollection], row)
	}
	for _, policy := range source.Policies {
		id := projectID{Tenant: archive.tenant, Project: policy.Project}
		row, found := archive.projects[id]
		binding := archive.runnerBindings[runnerBindingID{Scope: id, Binding: policy.BindingID}].Value
		if !found || row.State.RunnerPolicy != nil || binding.ID == "" || policy.Version < 1 ||
			policy.BindingVersion < 1 || policy.BindingVersion > binding.Version {
			return fault("SOURCE_MISMATCH", "A PostgreSQL return Runner policy has invalid or duplicate coordinates.")
		}
		row.State.RunnerPolicy = &runnerAutoPolicy{Value: policy.AutoDispatchPolicy, Version: policy.Version, Platform: binding.BaseURL}
		archive.projects[id] = row
		projection.projects = append(projection.projects, row)
	}
	projects := slices.Clone(documents[projectCollection])
	for i, value := range projects {
		projects[i] = archive.projects[value.(archivedMongoProject).State.ID]
	}
	documents[projectCollection] = projects
	return nil
}

func groupMongoReturnRunnerDispatches(archive *mongoArchiveRows, source []storage.RuntimeArchiveRunnerDispatch) (map[taskID][]runnerDispatch, error) {
	grouped := make(map[taskID][]runnerDispatch)
	seen := make(map[runnerDispatchID]bool, len(source))
	for _, item := range source {
		id := runnerRefID(item.RunnerDispatchRef)
		task := taskID{Scope: id.Scope, Task: item.TaskID}
		if _, found := archive.tasks[task]; !found || item.Tenant != archive.tenant || seen[id] ||
			!item.Terminal() || item.ReleasePending || item.LeaseGeneration < 1 {
			return nil, fault("SOURCE_MISMATCH", "The PostgreSQL Runner return requires unique, settled dispatches with their original task leases.")
		}
		seen[id] = true
		grouped[task] = append(grouped[task], runnerDispatch{ID: id, Value: item.Dispatch, Agent: item.AgentID,
			CredentialDigest: item.CredentialDigest, Fingerprint: item.Fingerprint, Generation: item.LeaseGeneration,
			AutoPolicyVersion: item.PolicyVersion, ResultDigest: item.ResultEvidenceSHA256, TerminalResponse: item.TerminalResponse})
	}
	return grouped, nil
}

func projectMongoReturnRunnerTask(documents map[string][]any, archive *mongoArchiveRows, task taskDocument, runs []runnerDispatch,
	history runnerRetryHistory) (taskDocument, error) {
	slices.SortFunc(runs, func(a, b runnerDispatch) int { return cmp.Compare(a.Value.Attempt, b.Value.Attempt) })
	var notes []storage.RuntimeNote
	for _, note := range task.Value.Notes {
		if note.Kind == "runner_result" || note.Kind == "runner_result_stale" {
			notes = append(notes, note)
		}
	}
	if len(notes) != len(runs) {
		return task, fault("SOURCE_MISMATCH", "The PostgreSQL return Runner evidence is missing a dispatch or result.")
	}
	for i, row := range runs {
		if notes[i].Author != row.Agent || (i > 0 && row.Value.Attempt == runs[i-1].Value.Attempt) {
			return task, fault("SOURCE_MISMATCH", "The PostgreSQL return Runner result does not match its attempt and author.")
		}
		row.Evidence = notes[i].Body
		if row.ResultDigest != "" && row.ResultDigest != digestCredential(row.Evidence) {
			return task, fault("SOURCE_MISMATCH", "The PostgreSQL return Runner evidence does not match its original digest.")
		}
		archive.runnerDispatches[row.ID] = row
		documents[runnerDispatchCollection] = append(documents[runnerDispatchCollection], row)
	}
	task.RunnerRetry = task.runnerFailedAttempt(runs[len(runs)-1]) && !history.cleared()
	archive.tasks[task.ID] = task
	return task, nil
}
