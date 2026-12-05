// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnCore reads the business projection without releasing the audited freeze.
func (s *Schema) WithVerifiedMongoReturnCore(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnCore) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		core, err := readMongoReturnCore(ctx, tx, source)
		if err != nil {
			return err
		}
		return consume(ctx, core)
	})
}

func readMongoReturnCore(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) (storage.MongoReturnCore, error) {
	core := storage.MongoReturnCore{Source: source, Deferred: make(map[string]int64)}
	tenant := source.PostgresReturn.Tenant
	projects, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT p.id,p.deps_unblock_on,p.event_cursor,p.dependency_version,
		p.rule_display_name,p.rule_variables,p.rule_variables_revision,GREATEST(f.observed_at,
			(SELECT e.created_at FROM mantis.project_events e WHERE e.tenant_id=p.tenant_id AND e.project_id=p.id ORDER BY e.cursor DESC LIMIT 1))
		FROM mantis.projects p LEFT JOIN mantis.mongo_project_clock_floors f ON (f.tenant_id,f.project_id)=(p.tenant_id,p.id)
		WHERE p.tenant_id=$1 ORDER BY p.id COLLATE "C"`, readMongoReturnProject)
	if err != nil {
		return core, err
	}
	core.Projects = projects
	byProject := make(map[string]*storage.MongoReturnProject, len(projects))
	for i := range projects {
		byProject[projects[i].Project.ID] = &projects[i]
	}
	if err := loadMongoReturnPlans(ctx, tx, tenant, byProject); err != nil {
		return core, err
	}
	if err := loadMongoReturnTasks(ctx, tx, tenant, byProject, core.Deferred); err != nil {
		return core, err
	}
	if err := loadMongoReturnEvents(ctx, tx, tenant, byProject); err != nil {
		return core, err
	}
	reviews, err := readMongoReturnReviews(ctx, tx, tenant)
	if err != nil {
		return core, err
	}
	core.Reviews = reviews
	history, err := readMongoReturnHistory(ctx, tx, tenant)
	if err != nil {
		return core, err
	}
	core.History = history
	core.Runner, err = readMongoReturnRunner(ctx, tx, tenant)
	if err != nil {
		return core, err
	}
	var planSources int64
	for _, project := range core.Projects {
		for _, plan := range project.Plans {
			if plan.RepositoryID != "" {
				planSources++
			}
		}
	}
	if pending := source.Rows["plan_sources"] - planSources; pending > 0 {
		core.Deferred["plan_sources"] = pending
	}
	for name, count := range source.Rows {
		switch name {
		case "projects", "repository_bindings", "plans", "plan_sources", "tasks", "task_dependencies", "project_events", "mongo_project_clock_floors":
		case "task_lease_recoveries":
			// The verified snapshot requires every task lease to be drained. These
			// retired digests cannot authenticate a task in the destination. The
			// portable preparation receipts retain their request bindings.
		default:
			if count != 0 {
				core.Deferred[name] = count
			}
		}
	}
	return core, nil
}

func collectMongoReturnRows[T any](ctx context.Context, tx pgx.Tx, tenant, query string, decode pgx.RowToFunc[T]) ([]T, error) {
	rows, err := tx.Query(ctx, query, tenant)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, decode)
}

func readMongoReturnProject(row pgx.CollectableRow) (storage.MongoReturnProject, error) {
	var project storage.MongoReturnProject
	var name []byte
	var rules storage.RuntimeArchiveRuleVariables
	var clock *time.Time
	err := row.Scan(&project.Project.ID, &project.Project.UnblockOn, &project.Cursor, &project.DependencyVersion,
		&name, &rules.Raw, &rules.Revision, &clock)
	if clock != nil {
		project.LeaseClock = clock.UTC()
	}
	if rules.Revision > 0 {
		rules.Name = string(name)
		project.RuleVariables = &rules
	}
	return project, err
}

type mongoReturnPlanRow struct {
	project string
	plan    storage.RuntimeArchivePlan
}

func loadMongoReturnPlans(ctx context.Context, tx pgx.Tx, tenant string, projects map[string]*storage.MongoReturnProject) error {
	repositories, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT id,project_id,remote,openspec_root FROM mantis.repository_bindings
		WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",id COLLATE "C"`, pgx.RowToStructByPos[storage.RuntimeRepository])
	if err != nil {
		return err
	}
	for _, repo := range repositories {
		project := projects[repo.Project]
		project.Repositories = append(project.Repositories, repo)
	}
	plans, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT p.project_id,p.change_key,p.goal,p.updated_at,p.import_version,
		COALESCE(s.repository_id,''),COALESCE(s.source_sha256,'') FROM mantis.plans p LEFT JOIN mantis.plan_sources s USING(tenant_id,project_id,change_key)
		WHERE p.tenant_id=$1 ORDER BY p.project_id COLLATE "C",p.change_key COLLATE "C"`, func(row pgx.CollectableRow) (mongoReturnPlanRow, error) {
		var out mongoReturnPlanRow
		p := &out.plan
		err := row.Scan(&out.project, &p.Change, &p.Goal, &p.Updated, &p.ImportVersion, &p.RepositoryID, &p.InputSHA256)
		return out, err
	})
	if err != nil {
		return err
	}
	for _, row := range plans {
		project := projects[row.project]
		project.Plans = append(project.Plans, row.plan)
	}
	return nil
}

type mongoReturnTaskRow struct {
	task                   storage.MongoReturnTask
	submission, preference bool
}

func loadMongoReturnTasks(ctx context.Context, tx pgx.Tx, tenant string, projects map[string]*storage.MongoReturnProject, deferred map[string]int64) error {
	type lineage struct {
		Project, Task, Prerequisite, Source string
		Enabled                             bool
	}
	edges, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,task_id,prerequisite_id,source,enabled FROM mantis.task_dependencies
		WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",task_id COLLATE "C",prerequisite_id COLLATE "C"`, pgx.RowToStructByPos[lineage])
	if err != nil {
		return err
	}
	type taskKey struct{ project, task string }
	byTask := make(map[taskKey][]storage.RuntimeDependencyEdge)
	for _, edge := range edges {
		key := taskKey{edge.Project, edge.Task}
		byTask[key] = append(byTask[key], storage.RuntimeDependencyEdge{PrerequisiteID: edge.Prerequisite, Source: edge.Source, Enabled: edge.Enabled})
	}
	tasks, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT `+runtimeTaskColumns+`,
		row_number() OVER (PARTITION BY project_id ORDER BY position,id COLLATE "C"),fingerprint,
		(submission_revision>0), (preferred_agent_id IS NOT NULL OR preferred_until IS NOT NULL)
		FROM mantis.tasks WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",position,id COLLATE "C"`, func(row pgx.CollectableRow) (mongoReturnTaskRow, error) {
		var out mongoReturnTaskRow
		dest := append(runtimeTaskScanTargets(&out.task.RuntimeTask), &out.task.Rank, &out.task.Fingerprint, &out.submission, &out.preference)
		err := row.Scan(dest...)
		return out, err
	})
	if err != nil {
		return err
	}
	for _, row := range tasks {
		task := row.task
		task.DependencyEdges = byTask[taskKey{task.Project, task.ID}]
		project := projects[task.Project]
		project.Tasks = append(project.Tasks, task)
		if row.submission {
			deferred["tasks.submission_provenance"]++
		}
		if row.preference {
			deferred["tasks.rework_preference"]++
		}
	}
	return nil
}

func loadMongoReturnEvents(ctx context.Context, tx pgx.Tx, tenant string, projects map[string]*storage.MongoReturnProject) error {
	type projectEvent struct {
		project string
		event   storage.RuntimeProjectEvent
	}
	rows, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,cursor,COALESCE(task_id,''),actor,kind,status,created_at
		FROM mantis.project_events WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",cursor`, func(row pgx.CollectableRow) (projectEvent, error) {
		var out projectEvent
		event := &out.event
		err := row.Scan(&out.project, &event.Cursor, &event.TaskID, &event.Actor, &event.Kind, &event.Status, &event.At)
		return out, err
	})
	if err != nil {
		return err
	}
	for _, row := range rows {
		project := projects[row.project]
		project.Events = append(project.Events, row.event)
	}
	return nil
}
