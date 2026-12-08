// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

type archivedRunnerDispatch struct {
	ref storage.RunnerDispatchRef
	row runtimeRunnerDispatch
}

type archiveRunnerIndex struct {
	directories map[string][]string
	pointers    map[string]string
}

func projectArchiveRunner(ctx context.Context, image *storage.RuntimeArchive, records map[string][]byte,
	projects map[string]*archiveProject) (storage.RuntimeArchiveRunner, error) {
	var out storage.RuntimeArchiveRunner
	credentials := make(map[string]storage.RuntimeArchiveCredential)
	for _, credential := range image.Authority.Credentials {
		credentials["credential/"+credential.Digest] = credential
	}
	grants := make(map[string]bool)
	for _, grant := range image.Authority.Grants {
		grants[grantKey(grant.Project, grant.AgentID)] = true
	}
	bindings := make(map[string]storage.DispatchBinding)
	index := archiveRunnerIndex{directories: make(map[string][]string), pointers: make(map[string]string)}
	recordKeys := slices.Sorted(maps.Keys(records))
	for _, key := range recordKeys {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		family, coordinate, _ := strings.Cut(key, "/")
		if family != "runner-binding" {
			continue
		}
		project, id, _ := strings.Cut(coordinate, "/")
		binding, err := decodeArchiveValue[storage.DispatchBinding](records[key])
		if err != nil || projects[project] == nil || !validStoredRunnerBinding(binding, project, id) {
			return out, ErrNodeIntegrity
		}
		bindings[key] = binding
		out.Bindings = append(out.Bindings, binding)
		dir := runnerBindingDirectory(project)
		index.directories[dir] = append(index.directories[dir], id)
		index.directories[runnerPolicyDirectory(binding.BaseURL)] = nil
	}
	dispatches := make(map[string]map[string][]archivedRunnerDispatch)
	dispatchKeys := make(map[string]bool)
	for _, key := range recordKeys {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		family, coordinate, _ := strings.Cut(key, "/")
		if family != "runner-dispatch" {
			continue
		}
		project, request, _ := strings.Cut(coordinate, "/")
		ref := storage.RunnerDispatchRef{ProjectKey: storage.ProjectKey{Tenant: image.Tenant, Project: project}, RequestID: request}
		row, err := decodeArchiveValue[runtimeRunnerDispatch](records[key])
		if err != nil || projects[project] == nil || !validRunnerRef(ref) || !validStoredRunnerDispatch(row, ref) ||
			!validArchivedRunnerDispatch(ref, row, bindings, credentials) || dispatchKeys[row.Value.Key] {
			return out, ErrNodeIntegrity
		}
		dispatchKeys[row.Value.Key] = true
		if dispatches[project] == nil {
			dispatches[project] = make(map[string][]archivedRunnerDispatch)
		}
		dispatches[project][row.Value.TaskID] = append(dispatches[project][row.Value.TaskID], archivedRunnerDispatch{ref: ref, row: row})
	}
	for _, id := range slices.Sorted(maps.Keys(projects)) {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		var policy runtimeRunnerPolicy
		if body, found := records[runnerPolicyKey(id)]; found {
			var err error
			policy, err = decodeArchiveValue[runtimeRunnerPolicy](body)
			target := bindings[runnerBindingKey(id, policy.Value.BindingID)]
			if err != nil || !validStoredRunnerPolicy(policy, id) || target.BaseURL != policy.Platform ||
				target.Version < policy.Value.BindingVersion || !grants[grantKey(id, policy.Value.AgentID)] {
				return out, ErrNodeIntegrity
			}
			out.Policies = append(out.Policies, storage.RuntimeArchiveRunnerPolicy{AutoDispatchPolicy: policy.Value, Version: policy.Version})
			if policy.Value.Enabled {
				dir := runnerPolicyDirectory(policy.Platform)
				index.directories[dir] = append(index.directories[dir], id)
			}
		}
		if err := projectArchivedRunnerTasks(image, &out, records, &index, id, projects[id].tasks, dispatches[id], policy.Version); err != nil {
			return out, err
		}
	}
	return out, index.verify(ctx, records, projects)
}

func validArchivedRunnerDispatch(ref storage.RunnerDispatchRef, row runtimeRunnerDispatch, bindings map[string]storage.DispatchBinding,
	credentials map[string]storage.RuntimeArchiveCredential) bool {
	d, target := row.Value, *row.Value.Target
	current := bindings[runnerBindingKey(ref.Project, target.ID)]
	credential := credentials[row.CredentialKey]
	if !validStoredRunnerBinding(target, ref.Project, target.ID) || !target.Enabled ||
		current.BaseURL != target.BaseURL || current.Version < target.Version || (current.Version == target.Version && current != target) ||
		row.Agent == runtimeOwner || credential.AgentID != row.Agent || credential.Project != ref.Project ||
		!storage.ValidRuntimeIdentifier(d.Key) || d.Input != storage.RunnerDispatchInput(ref, d.TaskID, d.Attempt, d.Title) ||
		d.Start || d.Reconciling || !storage.ValidTaskText(row.Evidence) || len(row.Evidence) > 16*1024 {
		return false
	}
	if d.Terminal() {
		return row.WorkClaim == "" && (storage.ValidRuntimeIdentifier(d.RunID) ||
			(d.RunID == "" && d.Status == "cancelled" && d.CancelRequested))
	}
	return !d.ReleasePending && row.Evidence == "" && ((d.Status == "running" && storage.ValidRuntimeIdentifier(d.RunID)) ||
		((d.Status == "submitting" || d.Status == "unresolved") && d.RunID == ""))
}

func projectArchivedRunnerTasks(image *storage.RuntimeArchive, out *storage.RuntimeArchiveRunner, records map[string][]byte,
	index *archiveRunnerIndex, project string, tasks map[string]storage.RuntimeTask, dispatches map[string][]archivedRunnerDispatch,
	policyVersion int64) error {
	var pendingAutomatic string
	automatic := make(map[string]bool)
	for _, id := range slices.Sorted(maps.Keys(tasks)) {
		task := tasks[id]
		runs := dispatches[id]
		if len(runs) == 0 {
			if task.RunnerRequest != "" || task.RunnerRetry {
				return ErrNodeIntegrity
			}
			continue
		}
		delete(dispatches, id)
		slices.SortFunc(runs, func(a, b archivedRunnerDispatch) int { return cmp.Compare(a.row.Value.Attempt, b.row.Value.Attempt) })
		latest := runs[len(runs)-1]
		index.pointers[runnerLatestKey(project, id)] = latest.ref.RequestID
		dir := runnerTaskDirectory(project)
		index.directories[dir] = append(index.directories[dir], id)
		if task.RunnerRequest != "" && !latest.row.ownsTask(latest.ref, task) {
			return ErrNodeIntegrity
		}
		if task.RunnerRetry && (task.Status != "blocked" || task.RunnerRequest != "" || task.Attempt != int64(latest.row.Value.Attempt) ||
			task.Generation != latest.row.Generation || (latest.row.Value.Status != "failed" && latest.row.Value.Status != "cancelled")) {
			return ErrNodeIntegrity
		}
		var notes []storage.RuntimeNote
		for _, note := range task.Notes {
			if note.Kind == "runner_result" || note.Kind == "runner_result_stale" {
				notes = append(notes, note)
			}
		}
		previousAttempt, observed := 0, 0
		for _, run := range runs {
			row, ref := run.row, run.ref
			d := row.Value
			if d.Attempt <= previousAttempt || int64(d.Attempt) > task.Attempt || row.Generation > task.Generation || row.PolicyVersion > policyVersion {
				return ErrNodeIntegrity
			}
			previousAttempt = d.Attempt
			if _, err := originalRunnerTerminalResponse(row); err != nil {
				return errors.Join(ErrNodeIntegrity, err)
			}
			if d.Terminal() {
				if observed >= len(notes) || notes[observed].Body != row.Evidence || notes[observed].Author != row.Agent {
					return ErrNodeIntegrity
				}
				observed++
			} else {
				dir := runnerPendingKey(project)
				index.directories[dir] = append(index.directories[dir], ref.RequestID)
			}
			open := !d.Terminal() || d.ReleasePending
			if d.Automatic {
				automatic[ref.RequestID] = true
				if open {
					if pendingAutomatic != "" {
						return ErrNodeIntegrity
					}
					pendingAutomatic = ref.RequestID
				}
			}
			if open {
				if !row.ownsTask(ref, task) {
					return ErrNodeIntegrity
				}
				image.Unmapped[storage.RuntimeArchiveUnsettledRunner]++
				continue
			}
			if row.ownsTask(ref, task) {
				return ErrNodeIntegrity
			}
			digest := sha256.Sum256([]byte(row.Evidence))
			out.Dispatches = append(out.Dispatches, storage.RuntimeArchiveRunnerDispatch{RunnerDispatchRef: ref, Dispatch: d,
				AgentID: row.Agent, CredentialDigest: strings.TrimPrefix(row.CredentialKey, "credential/"), Fingerprint: row.Fingerprint,
				LeaseGeneration: row.Generation, PolicyVersion: row.PolicyVersion, ResultEvidenceSHA256: hex.EncodeToString(digest[:]),
				TerminalResponse: row.TerminalResponse})
		}
		if observed != len(notes) {
			return ErrNodeIntegrity
		}
	}
	if len(dispatches) != 0 {
		return ErrNodeIntegrity
	}
	if len(automatic) > 0 {
		key := runnerAutoLastKey(project)
		last, err := decodeArchiveValue[string](records[key])
		if err != nil || !automatic[last] || (pendingAutomatic != "" && pendingAutomatic != last) {
			return ErrNodeIntegrity
		}
		index.pointers[key] = last
	}
	return nil
}

func (index archiveRunnerIndex) verify(ctx context.Context, records map[string][]byte, projects map[string]*archiveProject) error {
	for key, body := range records {
		if err := ctx.Err(); err != nil {
			return err
		}
		family, id, _ := strings.Cut(key, "/")
		switch family {
		case "runner-bindings", "runner-pending", "runner-tasks", "runner-policies":
			actual, err := decodeArchiveValue[[]string](body)
			expected, present := index.directories[key]
			projectDirectory := family != "runner-policies" && projects[id] != nil
			slices.Sort(expected)
			if err != nil || (!present && !projectDirectory) || !slices.Equal(actual, expected) {
				return ErrNodeIntegrity
			}
			delete(index.directories, key)
		case "runner-task", "runner-auto-last":
			actual, err := decodeArchiveValue[string](body)
			if err != nil || actual == "" || actual != index.pointers[key] {
				return ErrNodeIntegrity
			}
			delete(index.pointers, key)
		}
	}
	for _, missing := range index.directories {
		if len(missing) != 0 {
			return ErrNodeIntegrity
		}
	}
	if len(index.pointers) != 0 {
		return ErrNodeIntegrity
	}
	return nil
}
