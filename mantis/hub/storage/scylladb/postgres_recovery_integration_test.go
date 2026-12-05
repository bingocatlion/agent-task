// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package scylladb

import (
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/postgres"
)

// TestScyllaRecoveryTicketsStageAndResumeInPostgres verifies source tickets through the native target runtime.
func TestScyllaRecoveryTicketsStageAndResumeInPostgres(t *testing.T) {
	ctx := t.Context()
	query, target := postgresStageFixture(t, "MANTIS_POSTGRES_SCYLLA_RECOVERY_TEST_DSN", "scylla-recovery-target")
	source := &TenantStore{db: newProtectionTestBackend()}
	primary, secondary := setupRuntimeFixture(t, source)
	unused := sourceRecoveryFixture(t, source, primary, testAgentBearer, "unused")
	revokeAgent := sourceRecoveryFixture(t, source, primary, testAgentBearer, "deactivate-on-target")
	consumed := sourceRecoveryFixture(t, source, primary, testAgentBearer, "used")
	original, err := source.Resume(ctx, consumed.access, consumed.ticket.Token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.SaveRuntimeTaskCheckpoint(ctx, storage.RuntimeTaskCheckpoint{
		ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: consumed.access, ClaimToken: original.Token, LeaseGeneration: original.LeaseGeneration},
		Snapshot:        storage.TaskSnapshot{NextStep: "Stored after the original recovery"}, RequestID: "post-recovery-checkpoint", InputSHA256: strings.Repeat("b", 64),
	}); err != nil {
		t.Fatal(err)
	}

	grant := storage.AgentProjectGrant{Enabled: true, Scope: "write"}
	change := storage.RuntimeCredentialChange{Tenant: secondary.Tenant, Project: secondary.Project, OwnerCredential: testOwnerBearer,
		AgentID: "agent", Channel: storage.CredentialChannelBoth, Lifetime: time.Hour, NewCredential: "source-secondary-original"}
	priorGrant, grantErr := source.PutRuntimeProjectGrant(ctx, change, grant, 0)
	if grantErr != nil {
		t.Fatal(grantErr)
	}
	if _, err := source.IssueRuntimeCredential(ctx, change); err != nil {
		t.Fatal(err)
	}
	stale := sourceRecoveryFixture(t, source, secondary, change.NewCredential, "stale")
	disabled, err := source.PutRuntimeProjectGrant(ctx, change, storage.AgentProjectGrant{}, priorGrant.Version)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := source.PutRuntimeProjectGrant(ctx, change, grant, disabled.Version)
	if err != nil {
		t.Fatal(err)
	}
	change.NewCredential = "source-secondary-after-regrant"
	if _, err := source.IssueRuntimeCredential(ctx, change); err != nil {
		t.Fatal(err)
	}
	stale.access.Credential = change.NewCredential
	revokeOnPG := sourceRecoveryFixture(t, source, secondary, change.NewCredential, "revoke-on-target")
	freeze, err := source.BeginTenantWriteFreeze(ctx, primary.Tenant, "recovery-cutover")
	if err != nil {
		t.Fatal(err)
	}
	archive, err := source.ExportFrozenTenantArchive(ctx, freeze)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}

	stage, err := target.StageScyllaCutover(ctx, freeze.ID, projection)
	if err != nil || stage.Copied["scylla_recovery_tickets"] != 5 || stage.Deferred["recovery-tickets"] != 0 || stage.Copied["task_recovery_preparation_receipts"] != 5 {
		t.Fatalf("recovery and preparation receipts did not advance from deferred to staged: copied=%+v deferred=%+v (%v)", stage.Copied, stage.Deferred, err)
	}
	// Replays requiring a write use a disposable writable fixture after checking the stored projection.
	verifyStoredRecovery(t, query, consumed, original)
	verifyRecoveryAfterFencedRestage(t, query, target, projection, freeze.ID, stage)
	verifyRecoveryFenceAudit(t, query, target)
	enableDisposableRecoveryFixtureWrites(t, query)
	retry := storage.TaskRecoveryPreparation{TaskAccess: unused.access, LeaseGeneration: unused.lease.LeaseGeneration, RequestID: "unused"}
	prepared, err := target.TaskLeases().PrepareResumeWithReceipt(ctx, retry)
	if err != nil || prepared.Token != unused.ticket.Token || !prepared.ExpiresAt.Equal(unused.ticket.ExpiresAt) {
		t.Fatalf("target did not return the original live preparation receipt: %v", err)
	}
	changed := retry
	changed.LeaseGeneration++
	_, err = target.TaskLeases().PrepareResumeWithReceipt(ctx, changed)
	assertRuntimeFault(t, err, "CONFLICT")
	_, err = target.TaskLeases().PrepareResumeWithReceipt(ctx, storage.TaskRecoveryPreparation{TaskAccess: consumed.access,
		LeaseGeneration: consumed.lease.LeaseGeneration, RequestID: "used"})
	assertRuntimeFault(t, err, "LEASE_LOST")
	actual, err := target.TaskLeases().Resume(ctx, consumed.access, consumed.ticket.Token)
	assertSourceReplay(t, "imported consumed recovery", actual, original, err)
	assertRecoveryLost(t, target, stale)

	type attempt struct {
		lease *storage.TaskLease
		err   error
	}
	calls := make(chan attempt, 2)
	for range 2 {
		go func() {
			lease, err := target.TaskLeases().Resume(ctx, unused.access, unused.ticket.Token)
			calls <- attempt{lease, err}
		}()
	}
	a, b := <-calls, <-calls
	if a.err != nil || a.lease == nil || a.lease.LeaseGeneration != unused.lease.LeaseGeneration+1 ||
		a.lease.Token != storage.ResumeTaskToken(unused.ticket.Token) {
		t.Fatalf("unused source ticket did not renew the original task: %v", a.err)
	}
	assertSourceReplay(t, "concurrent recovery", b.lease, a.lease, b.err)
	var events int
	if err := query.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events WHERE task_id=$1 AND kind='task_resumed'`,
		unused.access.TaskID).Scan(&events); err != nil || events != 1 {
		t.Fatalf("target recovery published %d events: %v", events, err)
	}
	if late, err := target.TaskLeases().Heartbeat(ctx, storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{
		TaskAccess: unused.access, ClaimToken: unused.lease.Token, LeaseGeneration: unused.lease.LeaseGeneration,
	}}); late != nil {
		t.Fatal("old claim kept authority after migrated recovery")
	} else {
		assertRuntimeFault(t, err, "LEASE_LOST")
	}
	next, err := target.TaskLeases().PrepareResume(ctx, unused.access, a.lease.LeaseGeneration)
	if err != nil || next.Token == unused.ticket.Token {
		t.Fatalf("target could not replace an imported ticket: %v", err)
	}
	assertRecoveryLost(t, target, unused)
	if _, err := target.TaskLeases().Resume(ctx, unused.access, next.Token); err != nil {
		t.Fatalf("native ticket stopped working after imported ticket replacement: %v", err)
	}

	stopped, err := target.PutRuntimeProjectGrant(ctx, change, storage.AgentProjectGrant{}, reopened.Version)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := target.PutRuntimeProjectGrant(ctx, change, grant, stopped.Version); err != nil {
		t.Fatal(err)
	}
	change.NewCredential = "target-secondary-after-regrant"
	if _, err := target.IssueRuntimeCredential(ctx, change); err != nil {
		t.Fatal(err)
	}
	revokeOnPG.access.Credential = change.NewCredential
	assertRecoveryLost(t, target, revokeOnPG)

	if err := target.RevokeRuntimeAgent(ctx, primary.Tenant, testOwnerBearer, "agent"); err != nil {
		t.Fatal(err)
	}
	rotation := storage.RuntimeCredentialChange{Tenant: primary.Tenant, Project: primary.Project, AgentID: "agent",
		OwnerCredential: testOwnerBearer, NewCredential: "target-primary-after-reactivation", Lifetime: time.Hour}
	if _, err := target.RotateRuntimeAgent(ctx, rotation); err != nil {
		t.Fatal(err)
	}
	revokeAgent.access.Credential = rotation.NewCredential
	assertRecoveryLost(t, target, revokeAgent)
}

type recoveryFixture struct {
	access storage.TaskAccess
	lease  *storage.TaskLease
	ticket storage.TaskRecoveryTicket
}

// sourceRecoveryFixture issues one unconsumed ticket on the original source.
func sourceRecoveryFixture(t *testing.T, source *TenantStore, key storage.ProjectKey, bearer, request string) recoveryFixture {
	t.Helper()
	ctx := t.Context()
	tasks, err := source.CreateRuntimeTasks(ctx, taskBatch(key, bearer, request))
	if err != nil || len(tasks) != 1 {
		t.Fatalf("source recovery task creation failed: %v", err)
	}
	access := storage.TaskAccess{ProjectKey: key, TaskID: tasks[0].ID, Credential: bearer}
	lease, err := source.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: access.TaskID, Credential: bearer})
	if err != nil || lease == nil {
		t.Fatalf("source recovery lease creation failed: %v", err)
	}
	ticket, err := source.PrepareResumeWithReceipt(ctx, storage.TaskRecoveryPreparation{TaskAccess: access, LeaseGeneration: lease.LeaseGeneration, RequestID: request})
	if err != nil || ticket.Token == "" {
		t.Fatalf("source recovery ticket creation failed: %v", err)
	}
	return recoveryFixture{access: access, lease: lease, ticket: ticket}
}

// verifyStoredRecovery checks the authority and safe receipt fields while writes remain fenced.
func verifyStoredRecovery(t *testing.T, query *pgx.Conn, original recoveryFixture, result *storage.TaskLease) {
	t.Helper()
	var matched bool
	err := query.QueryRow(t.Context(), `SELECT EXISTS(
		SELECT 1 FROM mantis.task_lease_recoveries WHERE task_id=$1 AND lease_generation=$2 AND recovery_digest=$3
		AND expires_at=$4 AND consumed AND source_agent_id=$5 AND source_grant_epoch=1
		AND source_result->>'claim_token'='' AND NOT source_revoked
	)`, original.access.TaskID, original.lease.LeaseGeneration, contentRef([]byte(original.ticket.Token)), original.ticket.ExpiresAt,
		result.AgentID).Scan(&matched)
	if err != nil || !matched {
		t.Fatalf("staged recovery metadata or its redacted receipt changed: %v", err)
	}
}

// verifyRecoveryAfterFencedRestage proves a target created before ticket support can retain its identity.
func verifyRecoveryAfterFencedRestage(t *testing.T, query *pgx.Conn, target *postgres.Schema, image storage.RuntimeArchive,
	operation string, stage storage.CutoverStage) {
	t.Helper()
	if _, err := query.Exec(t.Context(), `ALTER TABLE mantis.task_lease_recoveries DISABLE TRIGGER mantis_staged_write_fence;
		TRUNCATE mantis.task_lease_recoveries;
		ALTER TABLE mantis.task_lease_recoveries ENABLE TRIGGER mantis_staged_write_fence;
		UPDATE mantis.cutover_target_stage SET copied=copied-'scylla_recovery_tickets',
			deferred=deferred || '{"recovery-tickets":5}'::jsonb WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	restaged, err := target.StageScyllaCutover(t.Context(), operation, image)
	if err != nil || restaged.TargetID != stage.TargetID || restaged.Copied["scylla_recovery_tickets"] != 5 || restaged.Deferred["recovery-tickets"] != 0 {
		t.Fatalf("same archive failed to extend the prior fenced stage: %v", err)
	}
}

// enableDisposableRecoveryFixtureWrites supplies the writable condition in this isolated test database.
func enableDisposableRecoveryFixtureWrites(t *testing.T, query *pgx.Conn) {
	t.Helper()
	if _, err := query.Exec(t.Context(), `DO $fixture$
		DECLARE relation text;
		BEGIN
			FOR relation IN SELECT event_object_table FROM information_schema.triggers
				WHERE trigger_schema='mantis' AND trigger_name='mantis_staged_write_fence' GROUP BY event_object_table
			LOOP
				EXECUTE format('ALTER TABLE mantis.%I DISABLE TRIGGER mantis_staged_write_fence', relation);
			END LOOP;
		END $fixture$`); err != nil {
		t.Fatal(err)
	}
}

// assertRecoveryLost checks that a stale recovery never returns a replacement bearer.
func assertRecoveryLost(t *testing.T, target *postgres.Schema, fixture recoveryFixture) {
	t.Helper()
	lease, err := target.TaskLeases().Resume(t.Context(), fixture.access, fixture.ticket.Token)
	if lease != nil {
		t.Fatal("stale recovery returned a replacement claim")
	}
	assertRuntimeFault(t, err, "LEASE_LOST")
}

// verifyRecoveryFenceAudit ensures unchanged migration history cannot hide a disabled revoke trigger.
func verifyRecoveryFenceAudit(t *testing.T, query *pgx.Conn, target *postgres.Schema) {
	t.Helper()
	ctx := t.Context()
	if _, err := query.Exec(ctx, `ALTER TABLE mantis.project_grants DISABLE TRIGGER revoke_scylla_recovery_grant`); err != nil {
		t.Fatal(err)
	}
	if _, err := target.Audit(ctx); err == nil || !strings.Contains(err.Error(), "recovery metadata or revoke fences") {
		t.Fatalf("startup audit accepted a disabled recovery fence: %v", err)
	}
	if _, err := query.Exec(ctx, `ALTER TABLE mantis.project_grants ENABLE TRIGGER revoke_scylla_recovery_grant`); err != nil {
		t.Fatal(err)
	}
}
