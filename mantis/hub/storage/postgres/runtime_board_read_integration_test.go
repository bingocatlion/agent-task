// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"slices"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func verifyPostgresBoardPanelsReadUnderWriter(t *testing.T, writer, peer *Schema) {
	t.Helper()
	ctx := t.Context()
	key := postgresTaskCreationProject(t, writer, "board-panels")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const reader = "postgres-fixture-board-panels-reader"
	const worker = "postgres-fixture-board-panels-worker"
	const workerID = "board-worker"
	for _, in := range []storage.RuntimeAgentDraft{
		{ID: "board-reader", Name: "Reader", Scope: "read", Credential: reader},
		{ID: workerID, Name: "Original worker", Scope: "write", Credential: worker},
	} {
		in.ProjectKey, in.OwnerCredential = key, taskCreationOwner
		_, _, err := writer.CreateRuntimeAgent(ctx, in)
		check(err)
	}
	tasks, err := writer.CreateRuntimeTasks(ctx, postgresTaskCreationInput(t, key, taskCreationOwner, "panel-task",
		storage.RuntimeTaskDraft{Ref: "task", Title: "Original Runner task"}))
	check(err)
	if len(tasks) != 1 {
		t.Fatalf("expected one fixture task, got %d", len(tasks))
	}
	binding, err := writer.PutRunnerBinding(ctx, key, taskCreationOwner, storage.DispatchBinding{
		Project: key.Project, BaseURL: "https://runner-fixture.invalid", PlatformProject: "sandbox", WorkflowID: "verify",
		RunnerID: "runner-fixture", Enabled: true,
	})
	check(err)
	reservation := storage.RunnerDispatchReservation{
		TaskClaimCommand: storage.TaskClaimCommand{ProjectKey: key, TaskID: tasks[0].ID, RequestID: "panel-runner", Credential: worker},
		BaseURL:          binding.BaseURL, PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID,
		BindingID: binding.ID, BindingVersion: binding.Version,
	}
	_, err = writer.ReserveRunnerDispatch(ctx, reservation)
	check(err)
	_, err = writer.pool.Exec(ctx, `INSERT INTO mantis.plans(tenant_id,project_id,change_key,goal) VALUES($1,$2,'release','Original goal')`,
		key.Tenant, key.Project)
	check(err)

	tx, err := writer.pool.Begin(ctx)
	check(err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, _, err = lockTaskProject(ctx, tx, key)
	check(err)
	_, err = tx.Exec(ctx, `UPDATE mantis.agents SET name='Updated worker' WHERE tenant_id=$1 AND id=$2`, key.Tenant, workerID)
	check(err)
	_, err = tx.Exec(ctx, `UPDATE mantis.plans SET goal='Updated goal' WHERE tenant_id=$1 AND project_id=$2 AND change_key='release'`,
		key.Tenant, key.Project)
	check(err)
	_, err = tx.Exec(ctx, `UPDATE mantis.tasks SET title='Updated Runner task' WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
		key.Tenant, key.Project, tasks[0].ID)
	check(err)

	expect := func(ctx context.Context, workerName, goal, title string) {
		t.Helper()
		agents, err := peer.ListRuntimeAgents(ctx, key, reader)
		if err != nil || len(agents) != 2 || !slices.ContainsFunc(agents, func(agent storage.RuntimeProjectAgent) bool {
			return agent.ID == workerID && agent.Name == workerName
		}) {
			t.Fatalf("Agent panel waited on project writer or exposed the wrong revision: %v", err)
		}
		plans, err := peer.ListRuntimePlans(ctx, key, reader, "release")
		if err != nil || len(plans) != 1 || plans[0].Goal != goal {
			t.Fatalf("plan panel waited on project writer or exposed the wrong revision: %v", err)
		}
		dispatches, err := peer.ListRuntimeDispatches(ctx, key, reader)
		if err != nil || len(dispatches) != 1 || dispatches[0].Title != title || dispatches[0].RequestID != "panel-runner" {
			t.Fatalf("Runner panel waited on project writer or exposed the wrong revision: %v", err)
		}
	}
	deadline, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	expect(deadline, "Original worker", "Original goal", "Original Runner task")
	check(tx.Commit(ctx))
	expect(ctx, "Updated worker", "Updated goal", "Updated Runner task")
	check(writer.RevokeRuntimeAgent(ctx, key.Tenant, taskCreationOwner, "board-reader"))
	_, err = peer.ListRuntimeAgents(ctx, key, reader)
	assertPostgresReviewFault(t, err, "UNAUTHORIZED")
	_, err = peer.ListRuntimePlans(ctx, key, reader, "release")
	assertPostgresReviewFault(t, err, "UNAUTHORIZED")
	_, err = peer.ListRuntimeDispatches(ctx, key, reader)
	assertPostgresReviewFault(t, err, "UNAUTHORIZED")
}
