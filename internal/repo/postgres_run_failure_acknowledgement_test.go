// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"slices"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

func TestPostgresRunFailureAcknowledgementNative(t *testing.T) {
	const env = "MANTIS_EXECUTION_TEST_POSTGRES_FAILURE_ACK_DSN"
	store := requireArchiveSQLStore(t, openPostgresContractFixture(t, env))
	ctx := t.Context()
	if !store.PostgresFailureAcknowledgementsAvailable() {
		t.Fatal("audited PostgreSQL 008 did not expose failure acknowledgement")
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if err := store.DB.WithContext(ctx).Exec(query, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	account := func(login string) domain.User {
		t.Helper()
		user, err := store.RefreshIdentity(domain.User{LoginName: login})
		if err != nil {
			t.Fatal(err)
		}
		return user
	}
	writer, viewer := account("pg-failure-writer"), account("pg-failure-viewer")
	const project, moved, runID = "pg-failure-a", "pg-failure-b", "pg-failure-run"
	exec(`INSERT INTO mantis_execution.projects(id,owner_user_id,payload)
		VALUES (?, ?, '{}'::jsonb), (?, ?, '{}'::jsonb)`, project, viewer.ID, moved, writer.ID)
	exec(`INSERT INTO mantis_execution.project_members(project_id,user_id,role) VALUES (?, ?, 'member')`, project, writer.ID)
	exec(`INSERT INTO mantis_execution.issues(id,project_id,payload) VALUES ('pg-failure-issue', ?, '{}')`, project)
	exec(`INSERT INTO mantis_execution.runs(id,status,revision,execution_generation,execution_context,snapshot,created_at,updated_at)
		VALUES (?, 'failed', 11, 3, '{"issueId":"pg-failure-issue"}', '{}', clock_timestamp(), clock_timestamp())`, runID)
	exec(`INSERT INTO mantis_execution.run_nodes(run_id,node_id,status,attempt,payload) VALUES
		(?, 'compile', 'failed', 3, '{"status":"failed","attempt":3,"reworkCount":1}'),
		(?, 'publish', 'failed', 1, '{"status":"failed","attempt":1}')`, runID, runID)

	read := func(projectID string, actor domain.User) []runstore.RunActionInboxItem {
		t.Helper()
		var seek PostgresActionInboxSeek
		for range 4 {
			page, err := store.ReadPostgresActionInboxPageFor(ctx, projectID, "failed_run", seek, 2, false, actor)
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Items) > 0 || page.Next == nil {
				return page.Items
			}
			seek = *page.Next
		}
		t.Fatal("bounded PostgreSQL failure seek did not terminate")
		return nil
	}
	current := func(projectID string, actor domain.User) runstore.RunActionInboxItem {
		t.Helper()
		items := read(projectID, actor)
		if len(items) != 1 || items[0].RunID != runID || items[0].FailureID == "" ||
			items[0].NodeID != "compile" || items[0].Expected == nil || items[0].Expected.Attempt != 3 {
			t.Fatalf("expected original node failure: %+v", items)
		}
		return items[0]
	}
	request := func(item runstore.RunActionInboxItem) runstore.RunFailureAcknowledgement {
		return runstore.RunFailureAcknowledgement{ProjectID: item.ProjectID, FailureID: item.FailureID, NodeID: item.NodeID,
			Expected: item.Expected, RunRevision: &item.RunRevision, ExecutionGeneration: &item.ExecutionGeneration}
	}
	deny := func(actor domain.User, want runstore.RunFailureAcknowledgement, reason error) {
		t.Helper()
		if got, err := store.AcknowledgePostgresRunFailure(ctx, runID, actor, want); !errors.Is(err, reason) || got.FailureID != "" {
			t.Fatalf("expected %v without receipt: %+v (%v)", reason, got, err)
		}
	}
	item := current(project, writer)
	if !slices.Equal(item.AllowedActions, []string{"open", "acknowledge_failure"}) {
		t.Fatalf("authorized action unavailable: %+v", item)
	}
	ack := request(item)
	counterfeit := writer
	counterfeit.LoginName = "pg-failure-other-identity"
	deny(counterfeit, ack, runstore.ErrRunFailureForbidden)
	wrong := ack
	revision := *ack.RunRevision - 1
	wrong.RunRevision = &revision
	deny(writer, wrong, runstore.ErrRunFailureStale)

	type actionResult struct {
		receipt runstore.RunFailureReceipt
		err     error
	}
	begin := make(chan struct{})
	results := make(chan actionResult, 2)
	for range 2 {
		go func() {
			<-begin
			receipt, err := store.AcknowledgePostgresRunFailure(ctx, runID, writer, ack)
			results <- actionResult{receipt, err}
		}()
	}
	close(begin)
	first, second := <-results, <-results
	if first.err != nil || second.err != nil || first.receipt.FailureID != ack.FailureID ||
		second.receipt.FailureID != ack.FailureID || first.receipt.AcknowledgedAt.IsZero() ||
		!first.receipt.AcknowledgedAt.Equal(second.receipt.AcknowledgedAt) {
		t.Fatalf("concurrent acknowledgement was not an exact receipt replay: %+v %+v", first, second)
	}
	var stored struct {
		ActorID, ExecutionGeneration, RunRevision int64
	}
	if err := store.DB.Raw(`SELECT actor_id,execution_generation,run_revision
		FROM mantis_execution.execution_run_failure_acknowledgements WHERE run_id = ?`, runID).
		Scan(&stored).Error; err != nil || stored.ActorID != writer.ID || stored.ExecutionGeneration != 3 || stored.RunRevision != 11 {
		t.Fatalf("wrong audit receipt: %+v (%v)", stored, err)
	}
	if rows := read(project, viewer); len(rows) != 0 {
		t.Fatalf("acknowledged failure still present to another actor: %+v", rows)
	}

	exec(`UPDATE mantis_execution.runs SET revision = 12 WHERE id = ?`, runID)
	replay, err := store.AcknowledgePostgresRunFailure(ctx, runID, writer, ack)
	if err != nil || !replay.AcknowledgedAt.Equal(first.receipt.AcknowledgedAt) {
		t.Fatalf("new presentation revision broke the current receipt replay: %+v (%v)", replay, err)
	}
	exec(`UPDATE mantis_execution.project_members SET role = 'viewer' WHERE project_id = ? AND user_id = ?`, project, writer.ID)
	deny(writer, ack, runstore.ErrRunFailureForbidden)
	exec(`UPDATE mantis_execution.project_members SET role = 'member' WHERE project_id = ? AND user_id = ?`, project, writer.ID)

	exec(`UPDATE mantis_execution.run_nodes SET payload = payload || '{"reworkCount":1}'
		WHERE run_id = ? AND node_id = 'publish'`, runID)
	reopened := current(project, writer)
	if reopened.FailureID == item.FailureID || *reopened.Expected != *item.Expected || reopened.ExecutionGeneration != item.ExecutionGeneration {
		t.Fatalf("secondary node rework failed to rotate the original episode: before=%+v after=%+v", item, reopened)
	}
	deny(writer, ack, runstore.ErrRunFailureStale)
	exec(`UPDATE mantis_execution.issues SET project_id = ? WHERE id = 'pg-failure-issue'`, moved)
	deny(writer, request(reopened), runstore.ErrRunFailureForbidden)
	if rows := read(project, writer); len(rows) != 0 {
		t.Fatalf("moved Issue left a failure in the former project: %+v", rows)
	}
	currentScope := request(current(moved, writer))
	if _, err := store.AcknowledgePostgresRunFailure(ctx, runID, writer, currentScope); err != nil {
		t.Fatalf("new current project writer could not acknowledge the moved Run: %v", err)
	}
	exec(`UPDATE mantis_execution.runs SET status = 'running' WHERE id = ?`, runID)
	exec(`UPDATE mantis_execution.runs SET status = 'failed' WHERE id = ?`, runID)
	if failure := current(moved, writer); failure.FailureID == currentScope.FailureID {
		t.Fatal("same-generation retry reused the acknowledged failure episode")
	}
	deny(writer, currentScope, runstore.ErrRunFailureStale)
}
