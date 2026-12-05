// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// scyllaStageRows adapts in-memory archive records to the shared COPY contract.
type scyllaStageRows struct{ pgx.CopyFromSource }

// Close satisfies CutoverRows. Archive rows own no open handles.
func (scyllaStageRows) Close() error { return nil }

// scyllaStageTable opens an ordered, repeatable COPY batch for the staged transaction.
func scyllaStageTable(name, columns string, rows [][]any) storage.CutoverTable {
	return storage.CutoverTable{Name: name, Relation: name, Columns: strings.Fields("tenant_id " + columns),
		Open: func(ctx context.Context) (storage.CutoverRows, error) {
			return scyllaStageRows{pgx.CopyFromRows(rows)}, ctx.Err()
		}}
}

type scyllaStagePosition struct{ project, task string }

// scyllaRuntimeStageImage projects authority, execution state and current data into PostgreSQL batches.
func scyllaRuntimeStageImage(image storage.RuntimeArchive) ([]storage.CutoverTable, error) {
	repositoryRefs, err := scyllaStageRepositoryRefs(image)
	if err != nil {
		return nil, err
	}
	rules, err := scyllaStageRules(image)
	if err != nil {
		return nil, err
	}
	tables, err := runtimeStageCoreTables(image, append(repositoryRefs, rules...))
	if err != nil {
		return nil, err
	}
	checkpoints, err := runtimeStageCheckpoints(image)
	if err != nil {
		return nil, err
	}
	receipts, err := scyllaStageReceipts(image)
	if err != nil {
		return nil, err
	}
	tables = append(tables, checkpoints...)
	tables = append(tables, receipts...)
	for _, batch := range runtimeStageRegistrations(image, "scylla_registration_receipts").batches {
		tables = append(tables, batch.table)
	}
	recoveries, err := scyllaStageRecoveries(image)
	if err != nil {
		return nil, err
	}
	provenance, err := runtimeStageCredentialProvenance(image)
	if err != nil {
		return nil, err
	}
	runner, err := runtimeStageRunner(image)
	if err != nil {
		return nil, err
	}
	tables = append(tables, recoveries, provenance)
	return append(tables, runner...), nil
}

// runtimeStageCoreTables imports the shared current-state projection. The
// optional tables depend on repository bindings and precede plans and tasks.
func runtimeStageCoreTables(image storage.RuntimeArchive, repositoryTables []storage.CutoverTable) ([]storage.CutoverTable, error) {
	leases := make(map[scyllaStagePosition]storage.RuntimeArchiveLease)
	for _, lease := range image.Execution.Leases {
		leases[scyllaStagePosition{lease.Project, lease.TaskID}] = lease
	}
	submissions := make(map[scyllaStagePosition]storage.RuntimeArchiveSubmission)
	for _, submission := range image.History.Submissions {
		submissions[scyllaStagePosition{submission.Project, submission.TaskID}] = submission
	}
	preferences := make(map[scyllaStagePosition]storage.RuntimeArchivePreference)
	for _, pref := range image.Preferences {
		preferences[scyllaStagePosition{pref.Project, pref.TaskID}] = pref
	}
	fingerprints := make(map[scyllaStagePosition]string)
	for _, entry := range image.History.Checklist {
		fingerprints[scyllaStagePosition{entry.Project, entry.TaskID}] = entry.Fingerprint
	}

	var projects, repositories, plans, sources, tasks, deps, events, notes [][]any
	for _, project := range image.Projects {
		id, tenant := project.Project.ID, image.Tenant
		name, raw, revision := []byte{}, "{}", 0
		if vars := project.RuleVariables; vars != nil {
			name, raw, revision = []byte(vars.Name), vars.Raw, vars.Revision
		}
		projects = append(projects, []any{tenant, id, project.Project.UnblockOn, project.Cursor, name, raw, revision, max(project.DependencyVersion, 1)})
		for _, repo := range project.Repositories {
			repositories = append(repositories, []any{tenant, id, repo.ID, repo.Remote, repo.OpenSpecRoot})
		}
		for _, plan := range project.Plans {
			plans = append(plans, []any{tenant, id, plan.Change, plan.Goal, plan.Updated, max(plan.ImportVersion, 1)})
			if plan.RepositoryID != "" {
				sources = append(sources, []any{tenant, id, plan.Change, plan.RepositoryID, plan.InputSHA256})
			}
		}
		for position, task := range project.Tasks {
			key := scyllaStagePosition{id, task.ID}
			row, err := scyllaStageTask(tenant, id, int64(position), task, leases[key], submissions[key], preferences[key], fingerprints[key])
			if err != nil {
				return nil, err
			}
			tasks = append(tasks, row)
			if task.DependencyEdges != nil {
				for _, edge := range task.DependencyEdges {
					deps = append(deps, []any{tenant, id, task.ID, edge.PrerequisiteID, edge.Enabled, edge.Source})
				}
			} else {
				for _, dep := range task.Dependencies {
					source := "manual"
					if task.Source == "openspec" {
						source = "openspec"
					}
					deps = append(deps, []any{tenant, id, task.ID, dep.ID, true, source})
				}
			}
			for _, note := range task.Notes {
				notes = append(notes, []any{tenant, id, note.ID, task.ID, note.Author, note.Kind, note.Body, note.Created})
			}
		}
		for _, event := range project.Events {
			events = append(events, []any{tenant, id, event.Cursor, scyllaOptionalText(event.TaskID), event.Actor, event.Kind, event.Status, event.At})
		}
	}
	authority, err := scyllaStageAuthority(image)
	if err != nil {
		return nil, err
	}
	tables := []storage.CutoverTable{scyllaStageTable("projects", "id deps_unblock_on event_cursor rule_display_name rule_variables rule_variables_revision dependency_version", projects)}
	tables = append(tables, authority...)
	tables = append(tables, scyllaStageTable("repository_bindings", "project_id id remote openspec_root", repositories))
	tables = append(tables, repositoryTables...)
	tables = append(tables,
		scyllaStageTable("plans", "project_id change_key goal updated_at import_version", plans),
		scyllaStageTable("plan_sources", "project_id change_key repository_id source_sha256", sources),
		scyllaStageTable("tasks", "project_id id change_key spec_key title fingerprint source position priority human_only status version attempt lease_generation holder_id claim_digest lease_until submitted_by preferred_agent_id preferred_until labels submission_revision spec_synced spec_sync_conflict description", tasks),
		scyllaStageTable("task_dependencies", "project_id task_id prerequisite_id enabled source", deps),
		scyllaStageTable("project_events", "project_id cursor task_id actor kind status created_at", events),
		scyllaStageTable("imported_task_notes", "project_id note_id task_id author kind body created_at", notes),
		runtimeStagePendingWritebacks(image))
	return tables, nil
}

func runtimeStagePendingWritebacks(image storage.RuntimeArchive) storage.CutoverTable {
	writebacks := make([][]any, 0, len(image.Execution.PendingWritebacks))
	for _, entry := range image.Execution.PendingWritebacks {
		writebacks = append(writebacks, []any{image.Tenant, entry.Project, entry.TaskID, entry.Revision})
	}
	return scyllaStageTable("writeback_outbox", "project_id task_id submission_revision", writebacks)
}

// scyllaStageTask preserves the absolute deadline and original lease digest alongside the task.
func scyllaStageTask(tenant, project string, position int64, task storage.RuntimeArchiveTask,
	lease storage.RuntimeArchiveLease, submission storage.RuntimeArchiveSubmission, preference storage.RuntimeArchivePreference, fingerprint string) ([]any, error) {
	var until, preferUntil any
	if task.Status == "doing" {
		if lease.Holder != task.Holder || lease.Generation != task.Generation || lease.Attempt != task.Attempt ||
			lease.Digest == "" || task.LeaseUntil == nil || !lease.Expires.Equal(*task.LeaseUntil) {
			return nil, errors.New("ScyllaDB in-flight task lacks its verified lease")
		}
		until = lease.Expires
	}
	if preference.AgentID != "" {
		preferUntil = preference.Until
	}
	labels := task.Labels
	if labels == nil {
		labels = []string{}
	}
	if task.Source == "openspec" && fingerprint == "" {
		return nil, errors.New("ScyllaDB imported task lacks its checklist fingerprint")
	}
	return []any{tenant, project, task.ID, task.Change, task.Key, task.Title, fingerprint, task.Source,
		position, task.Priority, task.HumanOnly, task.Status, task.Version, task.Attempt, task.Generation,
		scyllaOptionalText(lease.Holder), scyllaOptionalText(lease.Digest), until, scyllaOptionalText(submission.Author),
		scyllaOptionalText(preference.AgentID), preferUntil, labels, task.Revision,
		task.SyncStatus == "synced", task.SyncStatus == "conflict", task.Description}, nil
}

// scyllaStageAuthority imports original digests, resolved grant state and the dedicated Owner binding.
func scyllaStageAuthority(image storage.RuntimeArchive) ([]storage.CutoverTable, error) {
	var agents, grants, tokens, activity, presence, owners [][]any
	homes := make(map[string]string, len(image.Authority.Agents))
	var ownerID string
	for _, agent := range image.Authority.Agents {
		homes[agent.ID] = agent.Home
		if agent.Owner {
			ownerID = agent.ID
		}
		agents = append(agents, []any{image.Tenant, agent.ID, agent.Name, scyllaStageTimestamp(agent.Disabled, image.CommittedAt), scyllaOptionalText(agent.Home)})
	}
	for _, grant := range image.Authority.Grants {
		grants = append(grants, []any{image.Tenant, grant.Project, grant.AgentID, grant.Scope, grant.Reviewer, grant.Enabled, false, grant.Version})
	}
	for _, credential := range image.Authority.Credentials {
		expires := credential.Expires
		generation := credential.Generation
		// Generation one is the enrolled primary. Later primary generations carry an explicit marker.
		independent := !credential.Primary && (generation > 1 || credential.Project != homes[credential.AgentID])
		if credential.AgentID == ownerID {
			// PostgreSQL's existing Owner representation is a nonexpiring token with generation 1.
			expires = time.Date(9999, time.December, 31, 0, 0, 0, 0, time.UTC)
			generation = 1
			owners = append(owners, []any{image.Tenant, ownerID, credential.ID})
		}
		revokedAt := scyllaStageTimestamp(credential.Revoked, image.CommittedAt)
		if credential.RevokedAt != nil {
			revokedAt = credential.RevokedAt.UTC()
		}
		tokens = append(tokens, []any{image.Tenant, credential.ID, credential.AgentID, credential.Digest, generation, expires,
			revokedAt, independent, credential.Label, credential.Channel, scyllaOptionalText(credential.Project), credential.Policy})
		if credential.LastUsedAt != nil {
			if credential.AgentID == ownerID || credential.LastUsedAt.IsZero() || credential.LastUsedAt.After(image.CommittedAt) {
				return nil, errors.New("ScyllaDB staging found invalid credential activity")
			}
			activity = append(activity, []any{image.Tenant, credential.ID, credential.LastUsedAt.UTC()})
		}
	}
	if len(owners) != 1 {
		return nil, errors.New("ScyllaDB staging requires one original Owner identity and credential")
	}
	for _, project := range image.Projects {
		grants = append(grants, []any{image.Tenant, project.Project.ID, ownerID, "admin", false, true, true, int64(1)})
	}
	for _, record := range image.Presence {
		presence = append(presence, []any{image.Tenant, record.AgentID, record.SeenAt, record.Machine, record.Model})
	}
	tables := []storage.CutoverTable{
		scyllaStageTable("agents", "id name disabled_at home_project", agents),
		scyllaStageTable("project_grants", "project_id agent_id scope reviewer enabled is_owner version", grants),
		scyllaStageTable("agent_tokens", "token_id agent_id token_hash generation expires_at revoked_at independent label channel project_id permission_policy", tokens),
		scyllaStageTable("runtime_owners", "agent_id token_id", owners),
		scyllaStageTable("agent_presence", "agent_id last_heartbeat_at machine model", presence),
	}
	if len(activity) != 0 {
		tables = append(tables, scyllaStageTable("agent_token_activity", "token_id last_used_at", activity))
	}
	return tables, nil
}

// runtimeStageCheckpoints builds the complete history and latest snapshot batches.
func runtimeStageCheckpoints(image storage.RuntimeArchive) ([]storage.CutoverTable, error) {
	var versions, current [][]any
	for _, archived := range image.History.Checkpoints {
		checkpoint := archived.Checkpoint
		body, err := json.Marshal(checkpoint.Snapshot)
		if err != nil {
			return nil, err
		}
		versions = append(versions, []any{image.Tenant, archived.Project, archived.TaskID, checkpoint.Version, checkpoint.Author, body, checkpoint.SavedAt})
	}
	for _, project := range image.Projects {
		for _, task := range project.Tasks {
			if checkpoint := task.Checkpoint; checkpoint != nil {
				body, err := json.Marshal(checkpoint.Snapshot)
				if err != nil {
					return nil, err
				}
				current = append(current, []any{image.Tenant, project.Project.ID, task.ID, checkpoint.Author, body, checkpoint.SavedAt})
			}
		}
	}
	return []storage.CutoverTable{
		scyllaStageTable("task_checkpoint_versions", "project_id task_id version author_id payload saved_at", versions),
		scyllaStageTable("task_checkpoints", "project_id task_id author_id payload saved_at", current),
	}, nil
}

// scyllaOptionalText converts an absent source identifier to a NULL foreign key.
func scyllaOptionalText(value string) any {
	if value == "" {
		return nil
	}
	return value
}

// scyllaStageTimestamp preserves the effective state when the source stores only a flag.
func scyllaStageTimestamp(present bool, observed time.Time) any {
	if present {
		return observed
	}
	return nil
}
