// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

func (rows *mongoArchiveRows) projectRuntime(ctx context.Context) ([]RuntimeArchiveProject, []storage.RuntimeArchiveLease, error) {
	projects := make(map[projectID]*RuntimeArchiveProject, len(rows.projects))
	for id, archive := range rows.projects {
		row := archive.State
		if id.Tenant != rows.tenant || !identifier.MatchString(id.Project) || row.EventCursor < 0 || archive.DependencyVersion < 0 ||
			(row.UnblockOn != "done" && row.UnblockOn != "review") {
			return nil, nil, errors.New("MongoDB archive has invalid project coordinates or cursor")
		}
		project := &RuntimeArchiveProject{Project: storage.RuntimeProject{ID: id.Project, UnblockOn: row.UnblockOn},
			Cursor: row.EventCursor, LeaseClock: row.LeaseClock.UTC(), DependencyVersion: archive.DependencyVersion}
		if row.RuleVars != nil {
			if _, err := projectRuleVariables(row); err != nil {
				return nil, nil, errors.New("MongoDB archive contains invalid project rule variables")
			}
			rules := row.RuleVars
			project.RuleVariables = &storage.RuntimeArchiveRuleVariables{Name: rules.Name, Raw: rules.Raw, Revision: rules.Revision}
		}
		if row.RunnerPolicy != nil {
			rows.unmapped["projects.runner_policy"]++
		}
		projects[id] = project
	}
	if err := rows.projectRepositoriesAndPlans(ctx, projects); err != nil {
		return nil, nil, err
	}
	leases, err := rows.projectTasks(ctx, projects)
	if err != nil {
		return nil, nil, err
	}
	if err := rows.projectEvents(ctx, projects); err != nil {
		return nil, nil, err
	}
	ids := slices.SortedFunc(maps.Keys(projects), func(a, b projectID) int { return cmp.Compare(a.Project, b.Project) })
	out := make([]RuntimeArchiveProject, 0, len(ids))
	for _, id := range ids {
		project := projects[id]
		slices.SortFunc(project.Repositories, func(a, b storage.RuntimeRepository) int { return cmp.Compare(a.ID, b.ID) })
		slices.SortFunc(project.Plans, func(a, b RuntimeArchivePlan) int { return cmp.Compare(a.Change, b.Change) })
		slices.SortFunc(project.Tasks, func(a, b RuntimeArchiveTask) int {
			return cmp.Or(cmp.Compare(a.Position, b.Position), cmp.Compare(a.Ordinal, b.Ordinal), cmp.Compare(a.ID, b.ID))
		})
		out = append(out, *project)
	}
	return out, leases, nil
}

func (rows *mongoArchiveRows) projectRepositoriesAndPlans(ctx context.Context, projects map[projectID]*RuntimeArchiveProject) error {
	type repositoryCoordinate struct {
		project      projectID
		remote, root string
	}
	coordinates := make(map[repositoryCoordinate]bool, len(rows.repositories))
	for id, repo := range rows.repositories {
		if err := ctx.Err(); err != nil {
			return err
		}
		project := projects[id.Scope]
		coordinate := repositoryCoordinate{id.Scope, repo.Remote, repo.OpenSpecRoot}
		if project == nil || !identifier.MatchString(id.Repo) || !canonicalRemote(repo.Remote) ||
			!repoidentity.OpenSpecRoot(repo.OpenSpecRoot) || coordinates[coordinate] {
			return errors.New("MongoDB archive has invalid or duplicate repository binding coordinates")
		}
		coordinates[coordinate] = true
		project.Repositories = append(project.Repositories, repo.runtimeRepository())
	}
	for id, row := range rows.plans {
		if err := ctx.Err(); err != nil {
			return err
		}
		project := projects[id.Scope]
		if project == nil || !identifier.MatchString(id.Change) || row.ImportVersion < 0 ||
			row.Updated.IsZero() || len(row.Goal) > 4096 || !storage.ValidTaskText(row.Goal) {
			return errors.New("MongoDB archive has invalid plan coordinates")
		}
		binding := row.Binding
		if binding.RepositoryID != "" || binding.SourceSHA256 != "" {
			repository := repositoryID{Scope: id.Scope, Repo: binding.RepositoryID}
			if _, found := rows.repositories[repository]; !found || !archiveDigest(binding.SourceSHA256) {
				return errors.New("MongoDB archive plan references a missing repository or invalid checklist digest")
			}
		}
		plan := storage.RuntimeArchivePlan{RuntimePlan: storage.RuntimePlan{Change: id.Change, Goal: row.Goal, Updated: row.Updated.UTC()},
			RepositoryID: binding.RepositoryID, InputSHA256: binding.SourceSHA256}
		project.Plans = append(project.Plans, RuntimeArchivePlan{RuntimeArchivePlan: plan, ImportVersion: row.ImportVersion})
	}
	return nil
}

type archiveQueueSlot struct {
	project  projectID
	position int64
	ordinal  int
}

type archiveChecklistKey struct {
	plan planID
	key  string
}

func (rows *mongoArchiveRows) projectTasks(ctx context.Context, projects map[projectID]*RuntimeArchiveProject) ([]storage.RuntimeArchiveLease, error) {
	edges, err := rows.projectDependencies(ctx)
	if err != nil {
		return nil, err
	}
	var leases []storage.RuntimeArchiveLease
	slots := make(map[archiveQueueSlot]bool, len(rows.tasks))
	checklist := make(map[archiveChecklistKey]bool)
	taskCounts := make(map[planID]int)
	checklistKeys := make(map[planID][]string)
	for id, doc := range rows.tasks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		task := doc.Value
		project := projects[id.Scope]
		slot := archiveQueueSlot{project: id.Scope, position: doc.Position, ordinal: doc.Ordinal}
		if project == nil || slots[slot] || !validArchivedTask(doc) || doc.Position > project.Cursor {
			return nil, errors.New("MongoDB archive has invalid task coordinates, metadata or queue slots")
		}
		slots[slot] = true
		plan := planID{Scope: id.Scope, Change: task.Change}
		if task.Change != "" {
			if _, found := rows.plans[plan]; !found {
				return nil, errors.New("MongoDB archive task references a missing plan")
			}
			taskCounts[plan]++
		}
		if task.Source == "openspec" {
			coordinate := archiveChecklistKey{plan: plan, key: task.Key}
			if checklist[coordinate] {
				return nil, errors.New("MongoDB archive has duplicate OpenSpec checklist identities")
			}
			checklist[coordinate] = true
			checklistKeys[plan] = append(checklistKeys[plan], task.Key)
		}
		if task.Status == "doing" {
			lease, err := rows.projectLease(id, doc)
			if err != nil {
				return nil, err
			}
			leases = append(leases, lease)
		} else if task.Holder != "" || task.LeaseUntil != nil || doc.ClaimDigest != "" {
			return nil, errors.New("MongoDB archive task retains an unexpected lease")
		}
		rows.countUnmappedTaskState(doc)
		task.Dependencies = nil
		for _, edge := range edges[id] {
			if edge.Enabled {
				ref := taskID{Scope: id.Scope, Task: edge.PrerequisiteID}
				task.Dependencies = append(task.Dependencies, runtimeDependency(rows.tasks[ref].Value, project.Project.UnblockOn))
			}
		}
		project.Tasks = append(project.Tasks, RuntimeArchiveTask{RuntimeTask: task, Position: doc.Position,
			Ordinal: doc.Ordinal, Fingerprint: doc.Fingerprint, DependencyEdges: edges[id]})
	}
	for id, project := range projects {
		for i := range project.Plans {
			plan := &project.Plans[i]
			key := planID{Scope: id, Change: plan.Change}
			plan.TaskCount = taskCounts[key]
			plan.ChecklistKeys = checklistKeys[key]
			slices.Sort(plan.ChecklistKeys)
		}
	}
	slices.SortFunc(leases, func(a, b storage.RuntimeArchiveLease) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.TaskID, b.TaskID))
	})
	return leases, nil
}

func validArchivedTask(doc taskDocument) bool {
	row := doc.Value
	if !identifier.MatchString(doc.ID.Task) || row.ID != doc.ID.Task || row.Project != doc.ID.Scope.Project ||
		row.Version < 1 || row.Attempt < 0 || row.Generation < 0 || row.Revision < 0 || doc.Position < 1 || doc.Ordinal < 0 ||
		!storage.ValidTaskText(row.Title, row.Description) || strings.TrimSpace(row.Title) == "" ||
		len(row.Title) > storage.MaxTaskTitle || len(row.Description) > storage.MaxTaskDescription {
		return false
	}
	switch row.Status {
	case "todo", "blocked", "doing", "review", "done":
	default:
		return false
	}
	switch row.Source {
	case "manual":
		return row.Key == row.ID && doc.Fingerprint == ""
	case "openspec":
		return identifier.MatchString(row.Change) && identifier.MatchString(row.Key) && storage.ValidSHA256(doc.Fingerprint)
	default:
		return false
	}
}

func (rows *mongoArchiveRows) projectLease(id taskID, doc taskDocument) (storage.RuntimeArchiveLease, error) {
	row := doc.Value
	if _, known := rows.agents[agentID{Tenant: rows.tenant, Actor: row.Holder}]; !known || row.Attempt < 1 ||
		row.Generation < 1 || row.LeaseUntil == nil || row.LeaseUntil.IsZero() || !archiveDigest(doc.ClaimDigest) {
		return storage.RuntimeArchiveLease{}, errors.New("MongoDB archive task has invalid or unbound lease authority")
	}
	if row.Holder != archiveOwner {
		if _, found := rows.grants[grantID{Tenant: rows.tenant, Project: id.Scope.Project, Actor: row.Holder}]; !found {
			return storage.RuntimeArchiveLease{}, errors.New("MongoDB archive task lease is missing its project grant")
		}
	}
	return storage.RuntimeArchiveLease{Project: id.Scope.Project, TaskID: id.Task, Holder: row.Holder,
		Generation: row.Generation, Attempt: row.Attempt, Expires: row.LeaseUntil.UTC(), Digest: doc.ClaimDigest}, nil
}

func (rows *mongoArchiveRows) projectSubmissions(ctx context.Context) ([]storage.RuntimeArchiveSubmission, error) {
	var out []storage.RuntimeArchiveSubmission
	for id, doc := range rows.tasks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		prior := doc.Submission
		if prior == nil {
			if doc.Value.Revision != 0 {
				return nil, errors.New("MongoDB archive is missing a recorded task submission")
			}
			continue
		}
		credential, found := rows.credentials[credentialID{Tenant: rows.tenant, Digest: prior.CredentialDigest}]
		if !found || credential.Token.Authority.Actor != prior.Agent || prior.Revision < 1 || prior.Revision != doc.Value.Revision ||
			(!credential.OwnerKey && credential.Token.Authority.Project != id.Scope.Project) {
			return nil, errors.New("MongoDB archive submission does not match its original credential and project")
		}
		out = append(out, storage.RuntimeArchiveSubmission{Project: id.Scope.Project, TaskID: id.Task, Author: prior.Agent,
			CredentialDigest: prior.CredentialDigest, Revision: prior.Revision})
	}
	slices.SortFunc(out, func(a, b storage.RuntimeArchiveSubmission) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.TaskID, b.TaskID))
	})
	return out, nil
}

func (rows *mongoArchiveRows) countUnmappedTaskState(task taskDocument) {
	if task.Recovery != nil {
		rows.unmapped["tasks.recovery"]++
	}
	if task.Runner != nil || task.RunnerRetry {
		rows.unmapped["tasks.runner"]++
	}
}

func (rows *mongoArchiveRows) projectDependencies(ctx context.Context) (map[taskID][]storage.RuntimeDependencyEdge, error) {
	result := make(map[taskID][]storage.RuntimeDependencyEdge)
	incoming := make(map[taskID]int)
	dependents := make(map[taskID][]taskID)
	for id, row := range rows.edges {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		target := id.TaskRef
		prerequisite := taskID{Scope: target.Scope, Task: id.Prerequisite}
		_, targetExists := rows.tasks[target]
		_, prerequisiteExists := rows.tasks[prerequisite]
		if !targetExists || !prerequisiteExists || target == prerequisite {
			return nil, errors.New("MongoDB archive dependency crosses a project boundary or references a missing task")
		}
		source := row.Source
		if source == "" {
			source = "manual"
			if rows.tasks[target].Value.Source == "openspec" {
				source = "openspec"
			}
		}
		if source != "manual" && source != "openspec" {
			return nil, errors.New("MongoDB archive dependency has invalid source provenance")
		}
		result[target] = append(result[target], storage.RuntimeDependencyEdge{PrerequisiteID: prerequisite.Task, Source: source, Enabled: !row.Disabled})
		if !row.Disabled {
			incoming[target]++
			dependents[prerequisite] = append(dependents[prerequisite], target)
		}
	}
	if err := validateArchiveDependencyOrder(ctx, rows.tasks, incoming, dependents); err != nil {
		return nil, err
	}
	for id := range result {
		slices.SortFunc(result[id], func(a, b storage.RuntimeDependencyEdge) int { return cmp.Compare(a.PrerequisiteID, b.PrerequisiteID) })
	}
	return result, nil
}

func validateArchiveDependencyOrder(ctx context.Context, tasks map[taskID]taskDocument, incoming map[taskID]int, dependents map[taskID][]taskID) error {
	queue := make([]taskID, 0, len(tasks))
	for task := range tasks {
		if incoming[task] == 0 {
			queue = append(queue, task)
		}
	}
	for i := 0; i < len(queue); i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, task := range dependents[queue[i]] {
			incoming[task]--
			if incoming[task] == 0 {
				queue = append(queue, task)
			}
		}
	}
	if len(queue) != len(tasks) {
		return errors.New("MongoDB archive contains an active dependency cycle")
	}
	return nil
}

func (rows *mongoArchiveRows) projectEvents(ctx context.Context, projects map[projectID]*RuntimeArchiveProject) error {
	for id, doc := range rows.events {
		if err := ctx.Err(); err != nil {
			return err
		}
		project := projects[id.Scope]
		event := doc.Value
		if project == nil || event.Cursor != id.Cursor || event.Cursor < 1 || event.Cursor > project.Cursor ||
			!identifier.MatchString(event.Actor) || !identifier.MatchString(event.Kind) || event.At.IsZero() {
			return errors.New("MongoDB archive has invalid project event coordinates or metadata")
		}
		if event.TaskID != "" {
			if _, found := rows.tasks[taskID{Scope: id.Scope, Task: event.TaskID}]; !found {
				return errors.New("MongoDB archive event references a missing project task")
			}
		}
		event.At = event.At.UTC()
		project.Events = append(project.Events, event)
	}
	for _, project := range projects {
		if int64(len(project.Events)) != project.Cursor {
			return errors.New("MongoDB archive has a gap in the project event history")
		}
		slices.SortFunc(project.Events, func(a, b storage.RuntimeProjectEvent) int { return cmp.Compare(a.Cursor, b.Cursor) })
	}
	return nil
}
