// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

type runtimeRuleSelection struct {
	storage.RuleSetSelection
	layer int
}

func requireRuntimeRuleRepository(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, repo string) error {
	if repo == "" {
		return nil
	}
	if !identifier.MatchString(repo) {
		return claimFault("VALIDATION", "Use a valid repository binding ID.")
	}
	var found bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.repository_bindings WHERE tenant_id=$1 AND project_id=$2 AND id=$3)`,
		key.Tenant, key.Project, repo).Scan(&found)
	if err == nil && !found {
		return claimFault("NOT_FOUND", "Repository not found in this project.")
	}
	return err
}

func authorizeRuntimeRuleScope(ctx context.Context, tx pgx.Tx, tenant, token string, scope storage.RuleSetScope) (storage.RuntimeActor, error) {
	if scope.Project == "" {
		if scope.RepositoryID != "" {
			return storage.RuntimeActor{}, claimFault("VALIDATION", "Supply the project for the selected repository.")
		}
		return requireRuntimeOwner(ctx, tx, tenant, token)
	}
	key := storage.ProjectKey{Tenant: tenant, Project: scope.Project}
	actor, _, err := runtimeProjectReader(ctx, tx, key, token)
	if err != nil {
		return actor, err
	}
	return actor, requireRuntimeRuleRepository(ctx, tx, key, scope.RepositoryID)
}

func runtimeRuleSelectionQuery(tenant string, scope storage.RuleSetScope, slug string) (string, []any) {
	const latest = `(SELECT MAX(r.release) FROM mantis.rule_set_releases r WHERE r.tenant_id=s.tenant_id AND r.slug=s.slug)`
	query := `SELECT s.slug,s.name,'',s.is_global,0,COALESCE(` + latest + `,0),0
		FROM mantis.rule_sets s WHERE s.tenant_id=$1 AND ($2='' OR s.slug=$2) ORDER BY s.slug COLLATE "C"`
	args := []any{tenant, slug}
	if scope.Project != "" {
		query = `WITH selected AS (
			SELECT s.slug,s.name,'' AS repository_id,s.is_global,COALESCE(b.priority,0) AS priority,
				COALESCE(b.pinned_release,` + latest + `) AS release,0 AS layer
			FROM mantis.rule_sets s LEFT JOIN mantis.project_rule_sets b
				ON b.tenant_id=s.tenant_id AND b.slug=s.slug AND b.project_id=$2 AND b.repository_id=''
			WHERE s.tenant_id=$1 AND s.is_global AND ($4='' OR s.slug=$4)
			UNION ALL
			SELECT s.slug,s.name,b.repository_id,s.is_global,b.priority,COALESCE(b.pinned_release,` + latest + `),
				CASE WHEN b.repository_id='' THEN 1 ELSE 2 END
			FROM mantis.project_rule_sets b JOIN mantis.rule_sets s ON s.tenant_id=b.tenant_id AND s.slug=b.slug
			WHERE b.tenant_id=$1 AND b.project_id=$2 AND ($4='' OR s.slug=$4)
				AND ((b.repository_id='' AND NOT s.is_global) OR (b.repository_id<>'' AND b.repository_id=$3))
			)
			SELECT slug,name,repository_id,is_global,priority,release,layer FROM selected
			WHERE release IS NOT NULL ORDER BY layer,priority,slug COLLATE "C"`
		args = []any{tenant, scope.Project, scope.RepositoryID, slug}
	}
	return query, args
}

func readRuntimeRuleSelections(ctx context.Context, tx pgx.Tx, tenant string, scope storage.RuleSetScope, slug string) ([]runtimeRuleSelection, error) {
	query, args := runtimeRuleSelectionQuery(tenant, scope, slug)
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return collectRuntimeRuleSelections(rows)
}

func collectRuntimeRuleSelections(rows pgx.Rows) ([]runtimeRuleSelection, error) {
	defer rows.Close()
	var out []runtimeRuleSelection
	for rows.Next() {
		var r runtimeRuleSelection
		if err := rows.Scan(&r.RuleSet, &r.Name, &r.RepositoryID, &r.Global, &r.Priority, &r.Release, &r.layer); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Schema) ListRuntimeRuleSets(ctx context.Context, tenant, token string, scope storage.RuleSetScope) ([]storage.RuleSetSelection, error) {
	var out []storage.RuleSetSelection
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		if _, err := authorizeRuntimeRuleScope(ctx, tx, tenant, token, scope); err != nil {
			return err
		}
		selected, err := readRuntimeRuleSelections(ctx, tx, tenant, scope, "")
		if err != nil {
			return err
		}
		out = ruleSelections(selected)
		return nil
	})
	return out, err
}

const runtimeReleaseRuleFilesSQL = `SELECT v.payload FROM mantis.rule_file_versions v
	JOIN mantis.rule_set_release_files f USING(tenant_id,slug,logical_path,target,selector,version)
	WHERE v.tenant_id=$1 AND v.slug=$2 AND ($3 OR v.selector='[]') AND f.release=$4`

const runtimeRuleFileOrderSQL = ` ORDER BY v.logical_path COLLATE "C",v.target COLLATE "C",v.selector COLLATE "C"`

func readRuntimeRuleFiles(ctx context.Context, tx pgx.Tx, tenant, slug string, release int, draft, includeLabels bool) ([]storage.RuleFileVersion, error) {
	query := runtimeReleaseRuleFilesSQL
	args := []any{tenant, slug, includeLabels, release}
	if draft {
		query = `SELECT v.payload FROM mantis.rule_file_versions v
			WHERE v.tenant_id=$1 AND v.slug=$2 AND ($3 OR v.selector='[]') AND v.version=(
				SELECT MAX(d.version) FROM mantis.rule_file_versions d WHERE
					(d.tenant_id,d.slug,d.logical_path,d.target,d.selector)=(v.tenant_id,v.slug,v.logical_path,v.target,v.selector))`
		args = args[:3]
	}
	rows, err := tx.Query(ctx, query+runtimeRuleFileOrderSQL, args...)
	if err != nil {
		return nil, err
	}
	return collectRuntimeRuleFiles(rows)
}

func collectRuntimeRuleFiles(rows pgx.Rows) ([]storage.RuleFileVersion, error) {
	defer rows.Close()
	out := []storage.RuleFileVersion{}
	for rows.Next() {
		var raw string
		var file storage.RuleFileVersion
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &file); err != nil {
			return nil, err
		}
		out = append(out, file)
	}
	return out, rows.Err()
}

const runtimeRuleDefaultsSQL = `SELECT COALESCE((SELECT default_vars FROM mantis.rule_set_releases r
	WHERE r.tenant_id=s.tenant_id AND r.slug=s.slug AND r.release=$3),s.default_vars)
	FROM mantis.rule_sets s WHERE s.tenant_id=$1 AND s.slug=$2`

func readRuntimeRuleDefaults(ctx context.Context, tx pgx.Tx, tenant, slug string, release int) (string, error) {
	var raw string
	err := tx.QueryRow(ctx, runtimeRuleDefaultsSQL, tenant, slug, release).Scan(&raw)
	return raw, err
}

func authorizeRuntimeRuleSetQuery(ctx context.Context, tx pgx.Tx, tenant, token string, in storage.RuleSetQuery) (storage.RuntimeActor, storage.RuleSetScope, error) {
	if !in.Draft {
		actor, err := authorizeRuntimeRuleScope(ctx, tx, tenant, token, in.RuleSetScope)
		return actor, in.RuleSetScope, err
	}
	key := storage.ProjectKey{Tenant: tenant, Project: in.Project}
	actor, err := authorizeRuntimeRuleGrant(ctx, tx, key, token, storage.RuleSetResource, in.RuleSet, storage.EditRuleDraft)
	if err != nil {
		return actor, in.RuleSetScope, err
	}
	if actor.Owner {
		actor, err := authorizeRuntimeRuleScope(ctx, tx, tenant, token, in.RuleSetScope)
		return actor, in.RuleSetScope, err
	}
	if key.Project == "" {
		key.Project = actor.Project
	}
	err = requireRuntimeRuleRepository(ctx, tx, key, in.RepositoryID)
	return actor, storage.RuleSetScope{}, err
}

func (s *Schema) ReadRuntimeRuleSet(ctx context.Context, tenant, token string, in storage.RuleSetQuery) (storage.RuleSetDetails, error) {
	var out storage.RuleSetDetails
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		actor, scope, err := authorizeRuntimeRuleSetQuery(ctx, tx, tenant, token, in)
		if err != nil {
			return err
		}
		selected, err := readRuntimeRuleSelections(ctx, tx, tenant, scope, in.RuleSet)
		if err != nil {
			return err
		}
		if len(selected) == 0 {
			return claimFault("NOT_FOUND", "Rule set not found in the requested scope.")
		}
		selection := selected[len(selected)-1].RuleSetSelection
		if !in.Draft && (selection.Release == 0 || in.Release > selection.Release) {
			return claimFault("NOT_FOUND", "Rule set release not found in the requested scope.")
		}
		if in.Release > 0 {
			selection.Release = in.Release
		}
		files, err := readRuntimeRuleFiles(ctx, tx, tenant, selection.RuleSet, selection.Release, in.Draft, actor.Owner || in.Draft)
		if err != nil {
			return err
		}
		out = storage.RuleSetDetails{RuleSetSelection: selection, Draft: in.Draft, Files: files}
		if in.Draft {
			out.DraftDigest, err = storage.RuleDraftDigest(files)
			if err != nil {
				return err
			}
		}
		raw, err := readRuntimeRuleDefaults(ctx, tx, tenant, selection.RuleSet, selection.Release)
		if err != nil {
			return err
		}
		return json.Unmarshal([]byte(raw), &out.DefaultVars)
	})
	return out, err
}

func (s *Schema) ReadRuntimeRuleRendering(ctx context.Context, key storage.ProjectKey, token, repo, task, target string) (storage.RuntimeRuleRendering, error) {
	var out storage.RuntimeRuleRendering
	timing := storage.PostgresHeartbeatTimingFrom(ctx)
	err := retryTaskTransaction(ctx, func() error {
		// Establish the snapshot and check the actor in one round trip. Keep the
		// project lock and its post-wait expiry check in the next batch.
		var authority pgx.Batch
		authority.BeginTx(pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
		var actor storage.RuntimeActor
		var expires time.Time
		authority.Queue(projectSnapshotAuthorizationSQL, key.Tenant, credentialDigest(token)).QueryRow(func(row pgx.Row) error {
			var err error
			actor, expires, err = scanProjectSnapshotActor(ctx, key, row)
			return err
		})
		var err error
		out, err = withTaskBatchStart(ctx, s.pool, &authority, func(tx pgx.Tx) (storage.RuntimeRuleRendering, error) {
			selectedRepo, labels, err := readAuthorizedRuntimeRuleTaskContext(ctx, tx, key, actor.Owner, expires, repo, task)
			if err != nil {
				return storage.RuntimeRuleRendering{}, taskStatementError(err)
			}
			view, err := readRuntimeRuleRenderingForSource(ctx, tx, key, actor, selectedRepo, target, labels)
			if err != nil {
				return view, taskStatementError(err)
			}
			return view, taskCommitError(tx.Commit(ctx))
		})
		if timing != nil {
			var fault *pgconn.PgError
			if errors.As(err, &fault) && fault.Code == "40001" {
				timing.RuleSerializationConflicts++
			}
		}
		return err
	})
	return out, err
}

func readRuntimeRuleRenderingInTx(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor storage.RuntimeActor, repo, task, target string) (storage.RuntimeRuleRendering, error) {
	selectedRepo, labels, err := readRuntimeRuleTaskContext(ctx, tx, key, repo, task)
	if err != nil {
		return storage.RuntimeRuleRendering{}, err
	}
	return readRuntimeRuleRenderingForSource(ctx, tx, key, actor, selectedRepo, target, labels)
}

func readRuntimeRuleRenderingForSource(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor storage.RuntimeActor,
	selectedRepo, target string, labels []string,
) (storage.RuntimeRuleRendering, error) {
	var out storage.RuntimeRuleRendering
	if err := requireRuntimeRuleRepository(ctx, tx, key, selectedRepo); err != nil {
		return out, err
	}
	defaultBranch, err := readRuntimeRuleDefaultBranch(ctx, tx, key, actor, selectedRepo)
	if err != nil {
		return out, err
	}
	out.DefaultBranch = defaultBranch
	// Batch the project and repository inputs inside the current transaction.
	// The selected release files and defaults depend on the catalog result.
	var batch pgx.Batch
	batch.Queue(runtimeLegacyRulesSQL, key.Tenant, key.Project).Query(func(rows pgx.Rows) error {
		var err error
		out.LegacyRules, err = pgx.CollectRows(rows, readRuntimeLegacyRuleRow)
		return err
	})
	batch.Queue(runtimeRuleVariablesSQL, key.Tenant, key.Project).QueryRow(func(row pgx.Row) error {
		var err error
		out.Variables, err = scanRuntimeRuleVariables(row, key)
		return err
	})
	var catalog []runtimeRuleSelection
	query, args := runtimeRuleSelectionQuery(key.Tenant, storage.RuleSetScope{Project: key.Project, RepositoryID: selectedRepo}, "")
	batch.Queue(query, args...).Query(func(rows pgx.Rows) error {
		var err error
		catalog, err = collectRuntimeRuleSelections(rows)
		return err
	})
	var overrides []storage.RuntimeRuleBlock
	batch.Queue(runtimeRuleOverridesSQL, key.Tenant, key.Project, selectedRepo, target).Query(func(rows pgx.Rows) error {
		var err error
		overrides, err = collectRuntimeRuleOverrides(rows)
		return err
	})
	if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
		return out, err
	}
	out.Blocks, err = readRuntimeEffectiveRuleBlocks(ctx, tx, key.Tenant, target, labels, catalog, overrides)
	return out, err
}

const runtimeRuleTaskContextSQL = `SELECT t.labels,COALESCE(p.repository_id,'')
	FROM mantis.tasks t LEFT JOIN mantis.plan_sources p USING(tenant_id,project_id,change_key)
	WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.id=$3`

// Owners have no project grant to hold the project identity. A key-share lock
// fences deletion and key changes while allowing ordinary cursor updates.
const lockRuntimeRuleProjectSQL = heartbeatLockClockSQL + `, runtime_read_project AS MATERIALIZED (
	SELECT c.started FROM mantis.projects p CROSS JOIN heartbeat_lock_clock c
	WHERE p.tenant_id=$1 AND p.id=$2 FOR KEY SHARE OF p
) SELECT clock_timestamp(),started FROM runtime_read_project`

// An Agent's locked grant has a foreign key to the selected project. Keeping
// that grant locked also fences project deletion and key changes.
const readRuntimeRuleProjectClockSQL = `SELECT clock_timestamp(),NULL::timestamptz
	FROM mantis.projects WHERE tenant_id=$1 AND id=$2`

func readAuthorizedRuntimeRuleTaskContext(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, owner bool, expires time.Time, repo, task string) (string, []string, error) {
	projectSQL := readRuntimeRuleProjectClockSQL
	if owner {
		projectSQL = lockRuntimeRuleProjectSQL
	}
	timing := storage.PostgresHeartbeatTimingFrom(ctx)
	checkProject := func(row pgx.Row) error {
		var now time.Time
		var started *time.Time
		err := row.Scan(&now, &started)
		if errors.Is(err, pgx.ErrNoRows) {
			return claimFault("NOT_FOUND", "Project not found.")
		}
		if err != nil {
			return err
		}
		if !expires.After(now) {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		if timing != nil {
			if started != nil {
				timing.RulesLock += max(now.Sub(*started), 0)
			}
			timing.ObservedRules = true
		}
		return nil
	}
	if task == "" {
		return repo, nil, checkProject(tx.QueryRow(ctx, projectSQL, key.Tenant, key.Project))
	}
	var batch pgx.Batch
	batch.Queue(projectSQL, key.Tenant, key.Project).QueryRow(checkProject)
	var selectedRepo string
	var labels []string
	batch.Queue(runtimeRuleTaskContextSQL, key.Tenant, key.Project, task).QueryRow(func(row pgx.Row) error {
		var err error
		selectedRepo, labels, err = scanRuntimeRuleTaskContext(row, repo)
		return err
	})
	err := tx.SendBatch(ctx, &batch).Close()
	return selectedRepo, labels, err
}

func readRuntimeRuleTaskContext(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, repo, task string) (string, []string, error) {
	if task == "" {
		return repo, nil, nil
	}
	return scanRuntimeRuleTaskContext(tx.QueryRow(ctx, runtimeRuleTaskContextSQL, key.Tenant, key.Project, task), repo)
}

func scanRuntimeRuleTaskContext(row pgx.Row, repo string) (string, []string, error) {
	var sourceRepo string
	var labels []string
	err := row.Scan(&labels, &sourceRepo)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil, claimFault("NOT_FOUND", "Task not found.")
	}
	if sourceRepo != "" {
		if repo != "" && repo != sourceRepo {
			return "", nil, claimFault("VALIDATION", "The selected task belongs to a different repository.")
		}
		repo = sourceRepo
	}
	return repo, labels, err
}

func readRuntimeRuleDefaultBranch(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor storage.RuntimeActor, repo string) (string, error) {
	if repo == "" {
		return "", nil
	}
	ref := storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: repo}
	access, err := readRuntimeRefVisibility(ctx, tx, ref, actor)
	if err != nil {
		return "", err
	}
	inventory, err := readRuntimeBranchInventory(ctx, tx, ref)
	if err != nil || (access.restricted && !access.branches[inventory.DefaultBranch]) {
		return "", err
	}
	return inventory.DefaultBranch, nil
}

func readRuntimeEffectiveRuleBlocks(ctx context.Context, tx pgx.Tx, tenant, target string, labels []string,
	catalog []runtimeRuleSelection, overrides []storage.RuntimeRuleBlock) ([]storage.RuntimeRuleBlock, error) {
	if len(catalog) == 0 {
		return overrides, nil
	}
	type releaseInputs struct {
		files    []storage.RuleFileVersion
		defaults string
	}
	inputs := make([]releaseInputs, len(catalog))
	var batch pgx.Batch
	for i, set := range catalog {
		batch.Queue(runtimeReleaseRuleFilesSQL+runtimeRuleFileOrderSQL, tenant, set.RuleSet, len(labels) > 0, set.Release).
			Query(func(rows pgx.Rows) error {
				var err error
				inputs[i].files, err = collectRuntimeRuleFiles(rows)
				return err
			})
		batch.Queue(runtimeRuleDefaultsSQL, tenant, set.RuleSet, set.Release).
			QueryRow(func(row pgx.Row) error { return row.Scan(&inputs[i].defaults) })
	}
	if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
		return nil, err
	}

	var phases [4][]storage.RuntimeRuleBlock
	phases[2] = overrides
	for i, set := range catalog {
		for _, file := range inputs[i].files {
			if file.Target != "all" && file.Target != target {
				continue
			}
			phase := 0
			if len(file.AppliesToLabels) > 0 {
				if !slices.ContainsFunc(file.AppliesToLabels, func(label string) bool { return slices.Contains(labels, label) }) {
					continue
				}
				phase = 3
			} else if file.Target != "all" {
				phase = 1
			}
			phases[phase] = append(phases[phase], storage.RuntimeRuleBlock{File: file, Selection: set.RuleSetSelection, Layer: set.layer, Defaults: inputs[i].defaults})
		}
	}
	return slices.Concat(phases[:]...), nil
}
