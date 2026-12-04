// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

// TestPostgresScyllaArchiveStagesWithExclusiveFence uses the production SQL and protection triggers.
func TestPostgresScyllaArchiveStagesWithExclusiveFence(t *testing.T) {
	ctx := t.Context()
	dsn := os.Getenv("MANTIS_POSTGRES_SCYLLA_STAGE_TEST_DSN")
	if dsn == "" {
		t.Fatal("the Scylla archive staging contract requires an isolated PostgreSQL fixture")
	}
	a, err := Open(ctx, dsn, Options{InstanceID: "scylla-stage-a"})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := Open(ctx, dsn, Options{InstanceID: "scylla-stage-b"})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	var empty, tls bool
	var database string
	if err := a.pool.QueryRow(ctx, `SELECT current_database(),to_regnamespace('mantis') IS NULL,
		(SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid())`).Scan(&database, &empty, &tls); err != nil ||
		!strings.HasPrefix(database, "mantis_test_") || !empty || !tls {
		t.Fatalf("requires a fresh mantis_test_* database and TLS: %v", err)
	}
	image := sourceScyllaStageImage()
	fullPlan := a.scripts
	a.scripts = a.scripts[:scyllaRecoveryTicketsVersion]
	previous, err := a.Migrate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.StageScyllaCutover(ctx, "move", image); err == nil || !strings.Contains(err.Error(), "apply current PostgreSQL migrations") {
		t.Fatalf("SQL 043 accepted a ScyllaDB stage requiring credential provenance: %v", err)
	}
	a.scripts = fullPlan
	migrated, err := a.Migrate(ctx)
	if err != nil || migrated.Version != latestSchemaVersion || len(migrated.Recorded) != latestSchemaVersion-scyllaRecoveryTicketsVersion ||
		!reflect.DeepEqual(previous.History, migrated.History[:len(previous.History)]) {
		t.Fatalf("upgrade did not preserve the previous ledger: %v", err)
	}
	unknown := image
	unknown.Unmapped = map[string]int{"unknown": 1}
	if _, err := a.StageScyllaCutover(ctx, "move", unknown); err == nil {
		t.Fatal("untagged source records reached staging")
	}
	broken := sourceScyllaStageImage()
	broken.Authority.Credentials[2].Digest = broken.Authority.Credentials[1].Digest
	if _, err := a.StageScyllaCutover(ctx, "move", broken); err == nil {
		t.Fatal("expected the database to reject a duplicate credential digest")
	}
	var tenants int
	if err := b.pool.QueryRow(ctx, "SELECT count(*) FROM mantis.tenants").Scan(&tenants); err != nil || tenants != 0 {
		t.Fatalf("failed stage committed tenant data: %d %v", tenants, err)
	}

	type result struct {
		stage storage.CutoverStage
		err   error
	}
	ch := make(chan result, 2)
	for _, instance := range []*Schema{a, b} {
		go func() {
			stage, err := instance.StageScyllaCutover(ctx, "move", image)
			ch <- result{stage, err}
		}()
	}
	first, second := <-ch, <-ch
	stage, err := first.stage, first.err
	if second.err != nil || !reflect.DeepEqual(stage, second.stage) {
		t.Fatalf("concurrent stage did not converge: %v / %v", err, second.err)
	}
	if err != nil || stage.ScyllaSource == nil || stage.Phase != "staged" || stage.Source != nil ||
		stage.ScyllaSource.ArchiveSHA256 != image.ArchiveSHA256 || stage.ScyllaSource.StorageEpoch != 1 ||
		stage.SourceOperation != "move" || stage.TargetID == "" || stage.Copied["tasks"] != 2 || stage.Copied["agent_tokens"] != 3 ||
		stage.Copied["scylla_recovery_tickets"] != 1 || stage.Deferred["recovery-tickets"] != 0 {
		t.Fatalf("missing fenced source-specific receipt: %+v %v", stage, err)
	}

	replayed, err := b.StageScyllaCutover(ctx, "move", image)
	if err != nil || !reflect.DeepEqual(stage, replayed) {
		t.Fatalf("exact retry changed the result: %+v %v", replayed, err)
	}
	image.ArchiveSHA256 = strings.Repeat("e", 64)
	if _, err := b.StageScyllaCutover(ctx, "move", image); err == nil {
		t.Fatal("a second archive took over the staged target")
	}
	if _, err := b.SealableCutover(ctx, image.Tenant); err == nil {
		t.Fatal("SQLite's source seal path accepted a ScyllaDB stage")
	}
	if _, err := b.StageCutover(ctx, image.Tenant, image.ArchiveSHA256, storage.SnapshotCutover{CutoverID: "move", Epoch: 2}, storage.CutoverImage{}); err == nil {
		t.Fatal("cross-engine staging paths shared a receipt")
	}
	_, err = b.pool.Exec(ctx, "UPDATE mantis.tasks SET title='unsafe'")
	var pge *pgconn.PgError
	if !errors.As(err, &pge) || pge.Code != "55000" {
		t.Fatalf("staged target accepted a write or returned a different fence: %v", err)
	}
	verifyScyllaStageRows(t, b, stage)
}

// sourceScyllaStageImage models a verified archive with an active task and a rejected task.
func sourceScyllaStageImage() storage.RuntimeArchive {
	now := time.Date(2025, 10, 1, 10, 0, 0, 0, time.UTC)
	deadline := now.Add(45 * time.Minute)
	return storage.RuntimeArchive{
		Tenant: "team", Root: strings.Repeat("a", 64), Revision: 15, StorageEpoch: 1,
		CatalogVersion: 3, ArchiveSHA256: strings.Repeat("b", 64), CommittedAt: now,
		Projects: []storage.RuntimeArchiveProject{{
			Project: storage.RuntimeProject{ID: "build", UnblockOn: "done"}, Cursor: 2,
			Tasks: []storage.RuntimeArchiveTask{
				{CreatedCursor: 1, RuntimeTask: storage.RuntimeTask{ID: "t2", Project: "build", Key: "second-id", Title: "First created",
					Status: "doing", Source: "manual", Holder: "builder", LeaseUntil: &deadline, Version: 3, Attempt: 2, Generation: 7}},
				{CreatedCursor: 2, RuntimeTask: storage.RuntimeTask{ID: "t1", Project: "build", Key: "first-id", Title: "Second created",
					Status: "todo", Source: "manual", Version: 4, Revision: 1, Dependencies: []storage.RuntimeDependency{{ID: "t2"}}}},
			},
			Events: []storage.RuntimeProjectEvent{
				{Cursor: 1, TaskID: "t2", Actor: "builder", Kind: "task_created", Status: "todo", At: now},
				{Cursor: 2, TaskID: "t1", Actor: "builder", Kind: "task_created", Status: "todo", At: now},
			},
		}},
		Authority: storage.RuntimeArchiveAuthority{
			Agents: []storage.RuntimeArchiveAgent{{ID: "owner", Name: "Owner", Owner: true}, {ID: "builder", Name: "Builder", Home: "build", Generation: 2}},
			Grants: []storage.RuntimeArchiveGrant{{AgentID: "builder", CredentialEpoch: 2, AgentProjectGrant: storage.AgentProjectGrant{
				Project: "build", Scope: "write", Enabled: true, Primary: true, Version: 2,
			}}},
			Credentials: []storage.RuntimeArchiveCredential{
				{ID: "owner", AgentID: "owner", Digest: strings.Repeat("c", 64), Channel: storage.CredentialChannelBoth},
				{ID: "old", AgentID: "builder", Project: "build", Digest: strings.Repeat("a", 64), Channel: storage.CredentialChannelBoth, Generation: 1, GrantEpoch: 1, Expires: deadline, Revoked: true},
				{ID: "newer", AgentID: "builder", Project: "build", Digest: strings.Repeat("d", 64), Channel: storage.CredentialChannelMCP, Generation: 2, GrantEpoch: 2, Expires: deadline},
			},
		},
		Execution: storage.RuntimeArchiveExecution{
			Leases:          []storage.RuntimeArchiveLease{{Project: "build", TaskID: "t2", Holder: "builder", Generation: 7, Attempt: 2, Expires: deadline, Digest: strings.Repeat("b", 64)}},
			RecoveryTickets: []storage.RuntimeArchiveRecoveryTicket{{Project: "build", TaskID: "t2", AgentID: "builder", Generation: 7, GrantEpoch: 2, Expires: deadline, Digest: strings.Repeat("f", 64)}},
		},
		History:     storage.RuntimeArchiveHistory{Submissions: []storage.RuntimeArchiveSubmission{{Project: "build", TaskID: "t1", Author: "builder", Revision: 1}}},
		Presence:    []storage.RuntimeArchivePresence{{AgentID: "builder", SeenAt: now, RuntimePresence: storage.RuntimePresence{Machine: "fixture"}}},
		Preferences: []storage.RuntimeArchivePreference{{Project: "build", TaskID: "t1", AgentID: "builder", Until: deadline}},
	}
}

// verifyScyllaStageRows checks exact lease/authority, ordering and activity in the fenced target.
func verifyScyllaStageRows(t *testing.T, b *Schema, expected storage.CutoverStage) {
	t.Helper()
	ctx := t.Context()
	status, err := b.CutoverTarget(ctx)
	if err != nil || !reflect.DeepEqual(expected, status) {
		t.Fatalf("stage did not survive across independent connections: %+v %v", status, err)
	}
	var preserved bool
	err = b.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.tasks WHERE id='t2' AND lease_generation=7 AND attempt=2 AND
			lease_until=TIMESTAMPTZ '2025-10-01 10:45:00Z' AND holder_id='builder' AND position=0)
		AND EXISTS(SELECT 1 FROM mantis.tasks WHERE id='t1' AND preferred_agent_id='builder' AND position=1 AND submitted_by='builder')
		AND EXISTS(SELECT 1 FROM mantis.task_dependencies WHERE task_id='t1' AND prerequisite_id='t2')
		AND EXISTS(SELECT 1 FROM mantis.agent_tokens WHERE token_id='old' AND revoked_at IS NOT NULL)
		AND EXISTS(SELECT 1 FROM mantis.agent_tokens WHERE token_id='newer' AND revoked_at IS NULL AND channel='mcp')
		AND EXISTS(SELECT 1 FROM mantis.runtime_owners WHERE tenant_id='team' AND agent_id='owner')
		AND EXISTS(SELECT 1 FROM mantis.agent_presence WHERE agent_id='builder' AND machine='fixture')
		AND (SELECT count(*) FROM mantis.project_events)=2`).Scan(&preserved)
	if err != nil || !preserved {
		t.Fatalf("one or more operational values changed during staging: %v", err)
	}
}
