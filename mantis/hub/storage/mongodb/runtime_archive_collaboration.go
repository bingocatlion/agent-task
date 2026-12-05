// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"mantis.local/mantis/hub/storage"
)

func (rows *mongoArchiveRows) projectCollaboration(ctx context.Context) ([]storage.RuntimeArchivePreference, []storage.RuntimeArchiveWritebackIntent, error) {
	var preferences []storage.RuntimeArchivePreference
	for id, task := range rows.tasks {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		preference := task.Preference
		if preference == nil {
			continue
		}
		prior := task.Submission
		if prior == nil || prior.Agent != preference.Agent || preference.Until.IsZero() ||
			(task.Value.Status != "todo" && task.Value.Status != "blocked") {
			return nil, nil, errors.New("MongoDB archive rework preference does not match its rejected submission")
		}
		until, err := exactAuthorityTime(preference.Until, preference.UntilBeforeMillisecond)
		if err != nil {
			return nil, nil, err
		}
		// The original token is historical evidence. The target checks live grants
		// and claim permission across the worker's currently eligible tokens.
		preferences = append(preferences, storage.RuntimeArchivePreference{Project: id.Scope.Project, TaskID: id.Task,
			AgentID: preference.Agent, CredentialDigest: prior.CredentialDigest, Until: until})
	}
	var pending []storage.RuntimeArchiveWritebackIntent
	for id, intent := range rows.writebacks {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		task, found := rows.tasks[taskID{Scope: id.Scope, Task: id.Task}]
		plan := planID{Scope: id.Scope, Change: id.Change}
		if !found || !matchesWritebackIntent(plan, task, intent) {
			return nil, nil, errors.New("MongoDB archive writeback does not match the approved checklist revision")
		}
		pending = append(pending, storage.RuntimeArchiveWritebackIntent{Project: id.Scope.Project, Change: id.Change, TaskID: id.Task,
			SpecKey: intent.SpecKey, Revision: intent.Revision, Fingerprint: task.Fingerprint})
	}
	slices.SortFunc(preferences, func(a, b storage.RuntimeArchivePreference) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.TaskID, b.TaskID))
	})
	slices.SortFunc(pending, func(a, b storage.RuntimeArchiveWritebackIntent) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.Change, b.Change), cmp.Compare(a.TaskID, b.TaskID))
	})
	return preferences, pending, nil
}
