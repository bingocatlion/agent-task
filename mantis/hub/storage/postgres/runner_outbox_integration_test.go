// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"io"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

type runnerCommitLoss struct {
	transactionStarter
	afterCommit func()
}

func (s runnerCommitLoss) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	tx, err := s.transactionStarter.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return runnerLostCommitTx{Tx: tx, afterCommit: s.afterCommit}, nil
}

type runnerLostCommitTx struct {
	pgx.Tx
	afterCommit func()
}

// Commit injects reply loss before or after committing the real PostgreSQL transaction.
func (tx runnerLostCommitTx) Commit(ctx context.Context) error {
	if tx.afterCommit != nil {
		if err := tx.Tx.Commit(ctx); err != nil {
			return err
		}
		tx.afterCommit()
	}
	return io.ErrUnexpectedEOF
}

func TestPostgresRunnerOutbox_FencesLostWorkerAndStaleTaskAuthority(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	dsn := os.Getenv("MANTIS_POSTGRES_RUNNER_TEST_DSN")
	if dsn == "" {
		t.Fatal("MANTIS_POSTGRES_RUNNER_TEST_DSN is required for the true Runner outbox test")
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	connect := func(id string) *Schema {
		schema, err := Open(ctx, dsn, Options{InstanceID: id})
		check(err)
		t.Cleanup(func() { _ = schema.Close() })
		return schema
	}
	a, b := connect("runner-a"), connect("runner-b")
	var db string
	var empty, tls bool
	check(a.pool.QueryRow(ctx, `SELECT current_database(),to_regnamespace('mantis') IS NULL,
		(SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid())`).Scan(&db, &empty, &tls))
	if !strings.HasPrefix(db, "mantis_test_") || !empty || !tls {
		t.Fatalf("expected a new TLS fixture: name=%q empty=%v tls=%v", db, empty, tls)
	}
	previous := connect("runner-sql-009")
	previous.scripts = previous.scripts[:planPublicationVersion]
	old, err := previous.Migrate(ctx)
	check(err)
	key := storage.ProjectKey{Tenant: "team", Project: "demo"}
	const owner = "fixture-owner-only-for-runner-storage-12345"
	const worker = "fixture-worker-only-for-runner-storage-12345"
	const reviewer = "fixture-reviewer-only-for-runner-storage-12345"
	check(a.BootstrapRuntimeOwner(ctx, key.Tenant, owner))
	// Seed the historical schema before attaching the current runtime's authorization queries.
	check(taskCommand(ctx, a.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO mantis.projects(tenant_id,id,deps_unblock_on) VALUES($1,$2,'done')",
			key.Tenant, key.Project); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO mantis.project_grants(tenant_id,project_id,agent_id,scope,is_owner)
			SELECT tenant_id,$2,agent_id,'admin',true FROM mantis.runtime_owners WHERE tenant_id=$1`, key.Tenant, key.Project); err != nil {
			return err
		}
		for _, draft := range []storage.RuntimeAgentDraft{
			{ProjectKey: key, Credential: worker, ID: "worker", Name: "Runner worker", Scope: "write"},
			{ProjectKey: key, Credential: reviewer, ID: "reviewer", Name: "Reviewer", Scope: "read", Reviewer: true},
		} {
			if _, _, err := insertRuntimeAgent(ctx, tx, draft); err != nil {
				return err
			}
		}
		return nil
	}))
	previous.scripts = a.scripts[:runnerDispatchVersion]
	upgraded, err := previous.Migrate(ctx)
	check(err)
	if upgraded.Version != runnerDispatchVersion || len(upgraded.Recorded) != 1 ||
		!slices.Equal(old.History, upgraded.History[:planPublicationVersion]) {
		t.Fatal("SQL 010 did not preserve the SQL 009 migration history")
	}
	previous.scripts = a.scripts[:repositoryBranchVersion]
	branches, err := previous.Migrate(ctx)
	check(err)
	if branches.Version != repositoryBranchVersion || len(branches.Recorded) != 1 ||
		!slices.Equal(upgraded.History, branches.History[:runnerDispatchVersion]) {
		t.Fatal("SQL 011 did not preserve the SQL 010 migration history")
	}
	previous.scripts = a.scripts[:repositoryGraphVersion]
	latest, err := previous.Migrate(ctx)
	check(err)
	if latest.Version != repositoryGraphVersion || len(latest.Recorded) != 1 ||
		!slices.Equal(branches.History, latest.History[:repositoryBranchVersion]) {
		t.Fatal("SQL 012 did not preserve the SQL 011 migration history")
	}
	previous.scripts = a.scripts[:runnerControlVersion]
	controls, err := previous.Migrate(ctx)
	check(err)
	if controls.Version != runnerControlVersion || len(controls.Recorded) != 1 ||
		!slices.Equal(latest.History, controls.History[:repositoryGraphVersion]) {
		t.Fatal("SQL 013 did not preserve the SQL 012 migration history")
	}
	previous.scripts = a.scripts[:runnerAutomaticVersion]
	automatic, err := previous.Migrate(ctx)
	check(err)
	if automatic.Version != runnerAutomaticVersion || len(automatic.Recorded) != 1 ||
		!slices.Equal(controls.History, automatic.History[:runnerControlVersion]) {
		t.Fatal("SQL 014 did not preserve the SQL 013 migration history")
	}
	previous.scripts = a.scripts[:legacyRuleReceiptVersion]
	prior, err := previous.Migrate(ctx)
	check(err)
	previous.scripts = a.scripts[:runnerTerminalEvidenceVersion]
	terminalSchema, err := previous.Migrate(ctx)
	check(err)
	if terminalSchema.Version != runnerTerminalEvidenceVersion || len(terminalSchema.Recorded) != 1 ||
		!slices.Equal(automatic.History, prior.History[:runnerAutomaticVersion]) ||
		!slices.Equal(prior.History, terminalSchema.History[:legacyRuleReceiptVersion]) {
		t.Fatal("The terminal evidence migration changed the history through SQL 055")
	}
	previous.scripts = a.scripts[:runnerProgressObservationVersion]
	current, err := previous.Migrate(ctx)
	check(err)
	if current.Version != runnerProgressObservationVersion || len(current.Recorded) != 1 ||
		!slices.Equal(terminalSchema.History, current.History[:runnerTerminalEvidenceVersion]) {
		t.Fatal("The progress observation migration changed the history through SQL 056")
	}
	_, err = a.pool.Exec(ctx, `ALTER TABLE mantis.runner_dispatches DROP CONSTRAINT runner_terminal_evidence_digest,
		ADD CONSTRAINT runner_terminal_evidence_digest CHECK (true)`)
	check(err)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "Runner terminal evidence differs from the migration catalog") {
		t.Fatalf("audit accepted drift in the terminal evidence constraint: %v", err)
	}
	_, err = a.pool.Exec(ctx, `ALTER TABLE mantis.runner_dispatches DROP CONSTRAINT runner_terminal_evidence_digest,
		ADD CONSTRAINT runner_terminal_evidence_digest CHECK (octet_length(result_evidence_sha256) = 32)`)
	check(err)
	_, err = a.pool.Exec(ctx, `ALTER TABLE mantis.runner_dispatch_outbox DROP CONSTRAINT runner_progress_observation_size,
		ADD CONSTRAINT runner_progress_observation_size CHECK (true)`)
	check(err)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "Runner progress observation differs from the migration catalog") {
		t.Fatalf("audit accepted drift in the Runner progress observation constraint: %v", err)
	}
	_, err = a.pool.Exec(ctx, `ALTER TABLE mantis.runner_dispatch_outbox DROP CONSTRAINT runner_progress_observation_size,
		ADD CONSTRAINT runner_progress_observation_size CHECK (octet_length(progress_observation_id) = 32)`)
	check(err)
	eventDigest := func() mongoReturnRelationDigest {
		t.Helper()
		tx, err := a.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		check(err)
		defer func() { check(tx.Rollback(ctx)) }()
		digest, err := fingerprintMongoReturnRelation(ctx, tx, "project_events", false)
		check(err)
		return digest
	}
	priorEvents := eventDigest()
	latestSchema, err := a.Migrate(ctx)
	check(err)
	if latestSchema.Version != latestSchemaVersion || !slices.Equal(current.History, latestSchema.History[:runnerProgressObservationVersion]) {
		t.Fatal("The upgrade changed the history through SQL 057")
	}
	if eventDigest() != priorEvents {
		t.Fatal("SQL 058 changed the PostgreSQL-to-MongoDB project event fingerprint")
	}
	_, err = a.pool.Exec(ctx, `DROP INDEX mantis.project_events_expiry_batch`)
	check(err)
	if _, err := b.Audit(ctx); err == nil || !strings.Contains(err.Error(), "expiry batch witness differs from the migration catalog") {
		t.Fatalf("audit accepted an incomplete expiry witness index: %v", err)
	}
	_, err = a.pool.Exec(ctx, `CREATE UNIQUE INDEX project_events_expiry_batch ON mantis.project_events(tenant_id,project_id,expiry_batch)
		WHERE expiry_batch IS NOT NULL`)
	check(err)
	audited, err := b.Audit(ctx)
	check(err)
	if !slices.Equal(audited.History, latestSchema.History) {
		t.Fatal("The migration audit changed the ledger")
	}
	put, err := a.RunnerDispatches().PutRunnerBinding(ctx, key, owner, storage.DispatchBinding{Project: key.Project,
		BaseURL: "https://runner-fixture.invalid", PlatformProject: "sandbox", WorkflowID: "verify", RunnerID: "runner-a", Enabled: true})
	check(err)
	create := func(label string) string {
		t.Helper()
		items, err := b.CreateRuntimeTasks(ctx, storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: key, Credential: owner},
			RequestID: "create-" + credentialDigest(label), InputSHA256: credentialDigest(label), Drafts: []storage.RuntimeTaskDraft{{Ref: "task", Title: label, Labels: []string{}}}})
		check(err)
		return items[0].ID
	}
	reservation := func(task, id string) storage.RunnerDispatchReservation {
		return storage.RunnerDispatchReservation{TaskClaimCommand: storage.TaskClaimCommand{ProjectKey: key, TaskID: task, RequestID: id, Credential: worker},
			BaseURL: put.BaseURL, PlatformProject: put.PlatformProject, WorkflowID: put.WorkflowID, BindingID: put.ID, BindingVersion: put.Version}
	}
	want := func(err error, code string) {
		t.Helper()
		var f *storage.TaskClaimError
		if !errors.As(err, &f) || f.Code != code {
			t.Fatalf("expected %s, got %v", code, err)
		}
	}
	exec := func(sql string, args ...any) { t.Helper(); _, err := a.pool.Exec(ctx, sql, args...); check(err) }
	first := create("First Runner task")
	start := reservation(first, "one")
	wrong := start
	wrong.BindingVersion++
	_, err = a.ReserveRunnerDispatch(ctx, wrong)
	want(err, "CONFLICT")
	before, err := a.SnapshotRuntimeProject(ctx, key, owner)
	check(err)
	exec(`ALTER TABLE mantis.runner_dispatch_outbox ADD CONSTRAINT fixture_no_outbox CHECK (request_id<>'one')`)
	if _, err := b.ReserveRunnerDispatch(ctx, start); err == nil {
		t.Fatal("dispatch survived an outbox write failure")
	}
	after, err := a.SnapshotRuntimeProject(ctx, key, owner)
	check(err)
	if after.Cursor != before.Cursor || after.Tasks[0].Status != "todo" || after.Tasks[0].Attempt != 0 {
		t.Fatalf("failed outbox leaked task state: cursor=%d task=%+v", after.Cursor, after.Tasks[0])
	}
	exec(`ALTER TABLE mantis.runner_dispatch_outbox DROP CONSTRAINT fixture_no_outbox`)
	type reply struct {
		d   *storage.Dispatch
		err error
	}
	results := make(chan reply, 2)
	var workers sync.WaitGroup
	for _, s := range []*Schema{a, b} {
		workers.Go(func() { result, err := s.ReserveRunnerDispatch(ctx, start); results <- reply{result, err} })
	}
	workers.Wait()
	left, right := <-results, <-results
	check(left.err)
	check(right.err)
	if left.d.Key == "" || left.d.Key != right.d.Key || left.d.Start == right.d.Start || left.d.Attempt != 1 {
		t.Fatalf("expected one durable grant and one replay: %+v %+v", left.d, right.d)
	}
	wrong = start
	wrong.TaskID = "different"
	_, err = b.ReserveRunnerDispatch(ctx, wrong)
	want(err, "CONFLICT")
	ref := storage.RunnerDispatchRef{ProjectKey: key, RequestID: "one"}
	due, err := b.PendingRunnerDispatches(ctx, key.Tenant, put.BaseURL)
	check(err)
	if len(due) != 1 || due[0] != ref {
		t.Fatalf("expected one durable outbox row, got %+v", due)
	}
	other, err := b.PendingRunnerDispatches(ctx, "other", put.BaseURL)
	check(err)
	if len(other) != 0 {
		t.Fatal("other tenant received a Runner reservation")
	}
	unconfirmedClaim, err := a.claimRunnerDispatch(ctx, runnerCommitLoss{transactionStarter: a.pool}, put.BaseURL, ref)
	want(err, "COMMIT_UNKNOWN")
	if unconfirmedClaim.ClaimID != "" || unconfirmedClaim.CanAdvance {
		t.Fatal("an uncommitted outbox claim could start execution")
	}
	t.Run("cancelled claim reply leaves work available to the peer", func(t *testing.T) {
		claimCtx, stop := context.WithCancel(ctx)
		defer stop()
		unknown, err := a.claimRunnerDispatch(claimCtx, runnerCommitLoss{transactionStarter: a.pool, afterCommit: stop}, put.BaseURL, ref)
		want(err, "COMMIT_UNKNOWN")
		if unknown.ClaimID != "" || unknown.CanAdvance {
			t.Fatal("a cancelled outbox claim could start execution")
		}
		work, err := b.ClaimRunnerDispatch(ctx, put.BaseURL, ref)
		if err != nil || work.ClaimID == "" || !work.CanAdvance || work.Dispatch.Key != left.d.Key {
			t.Fatalf("peer could not take over the same dispatch before expiry: %+v (%v)", work, err)
		}
		if err := b.ReleaseRunnerDispatch(ctx, ref, work.ClaimID); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("cancellation while waiting for readback leaves work available to the peer", func(t *testing.T) {
		claimCtx, stop := context.WithCancel(ctx)
		defer stop()
		var blocker pgx.Tx
		afterCommit := func() {
			var err error
			blocker, err = b.pool.Begin(ctx)
			check(err)
			t.Cleanup(func() { _ = blocker.Rollback(ctx) })
			_, err = blocker.Exec(ctx, "SELECT id FROM mantis.agents WHERE tenant_id=$1 AND id='worker' FOR UPDATE", ref.Tenant)
			check(err)
		}
		watchCtx, stopWatch := context.WithTimeout(ctx, 3*time.Second)
		defer stopWatch()
		waiting := make(chan error, 1)
		go func() {
			defer stop()
			for watchCtx.Err() == nil {
				var blocked bool
				err := b.pool.QueryRow(watchCtx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
					WHERE datname=current_database() AND wait_event_type='Lock'
					AND query LIKE 'WITH credential(id,expires_at,channel,project_id,permission_policy)%')`).Scan(&blocked)
				if blocked || err != nil {
					waiting <- err
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			waiting <- watchCtx.Err()
		}()
		unknown, err := a.claimRunnerDispatch(claimCtx, runnerCommitLoss{transactionStarter: a.pool, afterCommit: afterCommit}, put.BaseURL, ref)
		if waitErr := <-waiting; waitErr != nil {
			t.Fatalf("did not observe PostgreSQL waiting for credential readback: %v", waitErr)
		}
		check(blocker.Rollback(ctx))
		want(err, "COMMIT_UNKNOWN")
		if unknown.ClaimID != "" || unknown.CanAdvance {
			t.Fatal("a cancelled readback returned a usable outbox claim")
		}
		work, err := b.ClaimRunnerDispatch(ctx, put.BaseURL, ref)
		if err != nil || work.ClaimID == "" || !work.CanAdvance || work.Dispatch.Key != left.d.Key {
			t.Fatalf("peer could not take over once the readback was cancelled: %+v (%v)", work, err)
		}
		check(b.ReleaseRunnerDispatch(ctx, ref, work.ClaimID))
	})
	var newer storage.RunnerDispatchWork
	unconfirmedClaim, err = a.claimRunnerDispatch(ctx, runnerCommitLoss{transactionStarter: a.pool, afterCommit: func() {
		_, err := b.pool.Exec(ctx, `UPDATE mantis.runner_dispatch_outbox SET claim_until=clock_timestamp()-interval '1 second'
			WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3`, ref.Tenant, ref.Project, ref.RequestID)
		check(err)
		newer, err = b.ClaimRunnerDispatch(ctx, put.BaseURL, ref)
		check(err)
	}}, put.BaseURL, ref)
	want(err, "COMMIT_UNKNOWN")
	if unconfirmedClaim.ClaimID != "" || newer.ClaimID == "" || !newer.CanAdvance {
		t.Fatal("the superseded claim could be confused with the replacement")
	}
	check(b.ReleaseRunnerDispatch(ctx, ref, newer.ClaimID))
	restricted, err := a.claimRunnerDispatch(ctx, runnerCommitLoss{transactionStarter: a.pool, afterCommit: func() {
		exec(`UPDATE mantis.project_grants SET enabled=false WHERE tenant_id=$1 AND project_id=$2 AND agent_id=$3`,
			ref.Tenant, ref.Project, "worker")
	}}, put.BaseURL, ref)
	check(err)
	if restricted.ClaimID == "" || restricted.CanAdvance {
		t.Fatal("recovery must preserve the claim while respecting revoked Agent authority")
	}
	restrictedCanStart, err := b.MayStartRunnerDispatch(ctx, put.BaseURL, ref, restricted.ClaimID)
	check(err)
	if restrictedCanStart {
		t.Fatal("the dispatched Agent was no longer allowed to start execution")
	}
	check(b.ReleaseRunnerDispatch(ctx, ref, restricted.ClaimID))
	exec(`UPDATE mantis.project_grants SET enabled=true WHERE tenant_id=$1 AND project_id=$2 AND agent_id=$3`,
		ref.Tenant, ref.Project, "worker")
	var publishedClaim string
	var projectWriter pgx.Tx
	defer func() {
		if projectWriter != nil {
			_ = projectWriter.Rollback(ctx)
		}
	}()
	readbackCtx, cancelReadback := context.WithTimeout(ctx, 3*time.Second)
	defer cancelReadback()
	leaseA, err := a.claimRunnerDispatch(readbackCtx, runnerCommitLoss{transactionStarter: a.pool, afterCommit: func() {
		check(b.pool.QueryRow(ctx, `SELECT claim_id FROM mantis.runner_dispatch_outbox
			WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3`, ref.Tenant, ref.Project, ref.RequestID).Scan(&publishedClaim))
		projectWriter, err = b.pool.Begin(ctx)
		check(err)
		_, _, err = lockTaskProject(ctx, projectWriter, ref.ProjectKey)
		check(err)
	}}, put.BaseURL, ref)
	if err != nil {
		t.Fatalf("a project writer blocked recovery of the committed outbox claim: %v", err)
	}
	check(projectWriter.Rollback(ctx))
	projectWriter = nil
	if leaseA.ClaimID == "" || leaseA.ClaimID != publishedClaim || !leaseA.CanAdvance {
		t.Fatalf("could not recover the published outbox claim: %+v", leaseA)
	}
	leaseB, err := b.ClaimRunnerDispatch(ctx, put.BaseURL, ref)
	check(err)
	if leaseA.ClaimID == "" || !leaseA.CanAdvance || leaseB.ClaimID != "" || !leaseB.Dispatch.Reconciling {
		t.Fatal("outbox lease was not exclusive")
	}
	_, err = a.TaskLeases().PrepareResume(ctx, storage.TaskAccess{ProjectKey: key, TaskID: first, Credential: worker}, 1)
	want(err, "LEASE_LOST")
	unresolved := storage.RunnerObservation{Status: "unresolved"}
	unconfirmedProgress, err := a.observeRunnerDispatch(ctx, runnerCommitLoss{transactionStarter: a.pool}, ref, leaseA.ClaimID, unresolved)
	want(err, "COMMIT_UNKNOWN")
	if unconfirmedProgress.TaskID != "" {
		t.Fatal("an uncommitted poll reported progress")
	}
	recoveredProgress, err := a.observeRunnerDispatch(ctx, runnerCommitLoss{transactionStarter: a.pool, afterCommit: func() {
		var state string
		check(b.pool.QueryRow(ctx, `SELECT status FROM mantis.runner_dispatches WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3`,
			ref.Tenant, ref.Project, ref.RequestID).Scan(&state))
		if state != unresolved.Status {
			t.Fatalf("peer did not observe the committed Runner progress: %q", state)
		}
	}}, ref, leaseA.ClaimID, unresolved)
	if err != nil || recoveredProgress.Status != unresolved.Status || recoveredProgress.Key != leaseA.Dispatch.Key {
		t.Fatalf("did not recover the published Runner progress after reply loss: %+v (%v)", recoveredProgress, err)
	}
	exec(`UPDATE mantis.runner_dispatch_outbox SET claim_until=clock_timestamp()-interval '1 second' WHERE tenant_id='team' AND request_id='one'`)
	leaseB, err = b.ClaimRunnerDispatch(ctx, put.BaseURL, ref)
	check(err)
	if leaseB.ClaimID == "" || leaseB.ClaimID == leaseA.ClaimID || leaseB.Dispatch.Key != leaseA.Dispatch.Key || leaseB.Dispatch.Status != "unresolved" {
		t.Fatal("recovery changed the original dispatch")
	}
	oldCanStart, err := a.MayStartRunnerDispatch(ctx, put.BaseURL, ref, leaseA.ClaimID)
	check(err)
	newCanStart, err := b.MayStartRunnerDispatch(ctx, put.BaseURL, ref, leaseB.ClaimID)
	check(err)
	if oldCanStart || !newCanStart {
		t.Fatal("only the current outbox lease holder may create an upstream run")
	}
	_, err = a.ObserveRunnerDispatch(ctx, ref, leaseA.ClaimID, storage.RunnerObservation{RunID: "run-a", Status: "running"})
	want(err, "LEASE_LOST")
	check(a.ReleaseRunnerDispatch(ctx, ref, leaseA.ClaimID))
	err = b.releaseRunnerDispatch(ctx, func(context.Context, string, ...any) (pgconn.CommandTag, error) {
		return pgconn.CommandTag{}, io.ErrUnexpectedEOF
	}, ref, leaseB.ClaimID)
	want(err, "COMMIT_UNKNOWN")
	var replacement storage.RunnerDispatchWork
	err = b.releaseRunnerDispatch(ctx, func(ctx context.Context, statement string, args ...any) (pgconn.CommandTag, error) {
		_, err := b.pool.Exec(ctx, statement, args...)
		if err != nil {
			return pgconn.CommandTag{}, err
		}
		replacement, err = a.ClaimRunnerDispatch(ctx, put.BaseURL, ref)
		check(err)
		return pgconn.CommandTag{}, io.ErrUnexpectedEOF
	}, ref, leaseB.ClaimID)
	check(err)
	if replacement.ClaimID == "" || replacement.ClaimID == leaseB.ClaimID || replacement.Dispatch.Key != leaseB.Dispatch.Key {
		t.Fatalf("the new worker did not inherit the released dispatch: %+v", replacement)
	}
	leaseB = replacement
	t.Log("PostgreSQL recovered a committed Runner outbox claim and confirmed release without replacing a peer's lease")
	running := storage.RunnerObservation{RunID: "run-a", Status: "running"}
	recoveredProgress, err = b.observeRunnerDispatch(ctx, runnerCommitLoss{transactionStarter: b.pool, afterCommit: func() {}}, ref, leaseB.ClaimID, running)
	if err != nil || recoveredProgress.Status != running.Status || recoveredProgress.RunID != running.RunID {
		t.Fatalf("did not recover the published running poll after reply loss: %+v (%v)", recoveredProgress, err)
	}
	unconfirmedProgress, err = b.observeRunnerDispatch(ctx, runnerCommitLoss{transactionStarter: b.pool, afterCommit: func() {
		newProgress, err := a.ObserveRunnerDispatch(ctx, ref, leaseB.ClaimID, running)
		check(err)
		if newProgress.Status != running.Status || newProgress.RunID != running.RunID {
			t.Fatal("a later poll did not publish the same Runner status")
		}
	}}, ref, leaseB.ClaimID, running)
	want(err, "COMMIT_UNKNOWN")
	if unconfirmedProgress.TaskID != "" {
		t.Fatal("a newer identical poll was mistaken for the original publication")
	}
	t.Log("PostgreSQL reconciled committed Runner progress and kept a superseded identical poll unknown")
	_, err = b.ObserveRunnerDispatch(ctx, ref, leaseB.ClaimID, storage.RunnerObservation{RunID: "wrong-run", Status: "succeeded", Evidence: "wrong"})
	want(err, "CONFLICT")
	result := storage.RunnerObservation{RunID: "run-a", Status: "succeeded", Evidence: "Verified execution result"}
	before, err = a.SnapshotRuntimeProject(ctx, key, owner)
	check(err)
	exec(`ALTER TABLE mantis.runner_dispatches ADD CONSTRAINT reject_terminal_digest
		CHECK (result_evidence_sha256 IS NULL) NOT VALID`)
	if _, err := b.ObserveRunnerDispatch(ctx, ref, leaseB.ClaimID, result); err == nil {
		t.Fatal("Runner settlement survived the rejected digest")
	}
	exec(`ALTER TABLE mantis.runner_dispatches DROP CONSTRAINT reject_terminal_digest`)
	exec(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT reject_terminal_response
		CHECK (kind <> 'runner-terminal' OR request_id <> 'one') NOT VALID`)
	if _, err := b.ObserveRunnerDispatch(ctx, ref, leaseB.ClaimID, result); err == nil {
		t.Fatal("Runner settlement survived the rejected terminal receipt")
	}
	exec(`ALTER TABLE mantis.command_receipts DROP CONSTRAINT reject_terminal_response`)
	unconfirmed, err := b.observeRunnerDispatch(ctx, runnerCommitLoss{transactionStarter: b.pool}, ref, leaseB.ClaimID, result)
	want(err, "COMMIT_UNKNOWN")
	if unconfirmed.TaskID != "" {
		t.Fatal("An uncommitted Runner reply exposed a terminal result")
	}
	after, err = a.SnapshotRuntimeProject(ctx, key, owner)
	check(err)
	var outbox bool
	check(a.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.runner_dispatch_outbox
		WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3)`, key.Tenant, key.Project, ref.RequestID).Scan(&outbox))
	if after.Cursor != before.Cursor || !outbox {
		t.Fatal("Rejected terminal settlements changed the cursor or consumed the outbox")
	}
	var unlockProject func()
	settled, err := b.observeRunnerDispatch(ctx, runnerCommitLoss{transactionStarter: b.pool, afterCommit: func() {
		current, err := a.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: first, Credential: owner})
		check(err)
		if current.Status != "review" || len(current.Notes) != 1 || current.Notes[0].Body != result.Evidence {
			t.Fatal("The peer did not observe the committed result before the reply was lost")
		}
		unlockProject = holdProjectDuringLeaseReadback(t, a, key)
	}}, ref, leaseB.ClaimID, result)
	check(err)
	if settled.Status != "succeeded" || settled.ReleasePending {
		t.Fatalf("execution did not settle: %+v", settled)
	}
	t.Run("terminal replay and altered evidence are resolved while the project is write locked", func(t *testing.T) {
		replayCtx, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		recovered, err := b.ObserveRunnerDispatch(replayCtx, ref, leaseB.ClaimID, result)
		if err != nil || !reflect.DeepEqual(recovered, settled) {
			t.Fatalf("terminal replay could not read the original committed result under the project lock: %v", err)
		}
		altered := result
		altered.Evidence = "Different execution result"
		_, err = b.ObserveRunnerDispatch(replayCtx, ref, leaseB.ClaimID, altered)
		assertPostgresReviewFault(t, err, "CONFLICT")
	})
	unlockProject()
	after, err = a.SnapshotRuntimeProject(ctx, key, owner)
	check(err)
	check(a.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.runner_dispatch_outbox
		WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3)`, key.Tenant, key.Project, ref.RequestID).Scan(&outbox))
	if after.Cursor != before.Cursor+1 || outbox {
		t.Fatal("terminal settlement and replay did not publish exactly one event and settle the outbox")
	}
	t.Log("PostgreSQL recovered the committed terminal result after reply loss, rejected changed evidence and rolled back a rejected digest")
	task, err := a.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: first, Credential: owner})
	check(err)
	if task.Status != "review" || task.Revision != 1 || task.Attempt != 1 || len(task.Notes) != 1 || task.Notes[0].Kind != "runner_result" {
		t.Fatalf("execution did not submit the original task: %+v", task)
	}
	reviewed, err := a.TaskReviews().Review(ctx, storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: first, Credential: reviewer}, Verdict: "approve", Revision: 1, RequestID: "review-one"})
	check(err)
	if reviewed.Status != "done" {
		t.Fatal("Runner result did not reach independent approval")
	}

	preCreate := create("Cancel before the Runner starts")
	_, err = a.ReserveRunnerDispatch(ctx, reservation(preCreate, "before-start"))
	check(err)
	cancelInput := storage.RunnerControlCommand{Project: key.Project, RequestID: "before-start",
		Action: "cancel", ControlRequestID: "early-cancel-receipt"}
	cancelRef := cancelInput.Ref(key.Tenant)
	before, err = b.SnapshotRuntimeProject(ctx, key, owner)
	check(err)
	exec(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT reject_cancellation_receipt
		CHECK (request_id <> 'early-cancel-receipt') NOT VALID`)
	_, err = a.RequestRunnerCancellationWithReceipt(ctx, key.Tenant, owner, put.BaseURL, cancelInput)
	if err == nil {
		t.Fatal("cancellation survived the rejected receipt insert")
	}
	pending, err := b.BeginRunnerControl(ctx, cancelRef, owner, put.BaseURL, false)
	check(err)
	after, err = b.SnapshotRuntimeProject(ctx, key, owner)
	check(err)
	due, err = b.PendingRunnerDispatches(ctx, key.Tenant, put.BaseURL)
	check(err)
	if pending.CancelRequested || before.Cursor != after.Cursor || len(due) != 1 || due[0] != cancelRef {
		t.Fatal("receipt failure changed the cancellation intent, audit cursor or pending work")
	}
	exec(`ALTER TABLE mantis.command_receipts DROP CONSTRAINT reject_cancellation_receipt`)
	accepted, err := a.RequestRunnerCancellationWithReceipt(ctx, key.Tenant, owner, put.BaseURL, cancelInput)
	check(err)
	if !accepted.CancelRequested || accepted.RunID != "" || accepted.Status != "submitting" {
		t.Fatalf("invalid pre-start cancellation: %+v", accepted)
	}
	cancelWork, err := b.ClaimRunnerDispatch(ctx, put.BaseURL, cancelRef)
	check(err)
	if cancelWork.ClaimID == "" || cancelWork.CanAdvance {
		t.Fatal("the peer could not reconcile cancellation without creating a run")
	}
	_, err = b.ObserveRunnerDispatch(ctx, cancelRef, cancelWork.ClaimID, storage.RunnerObservation{Status: "cancelled"})
	check(err)
	replayed, found, err := b.ReadRunnerControlReceipt(ctx, key.Tenant, owner, cancelInput)
	check(err)
	if !found || !replayed.CancelRequested || replayed.Status != accepted.Status || replayed.Key != accepted.Key {
		t.Fatalf("the peer did not recover the original pre-start acceptance: %+v", replayed)
	}
	t.Log("PostgreSQL rolled back cancellation intent and audit on a rejected receipt, then sealed pre-start work")

	second := create("Late Runner result")
	_, err = b.ReserveRunnerDispatch(ctx, reservation(second, "late"))
	check(err)
	late := storage.RunnerDispatchRef{ProjectKey: key, RequestID: "late"}
	exec(`UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id='team' AND id=$1`, second)
	check(a.RevokeRuntimeAgent(ctx, key.Tenant, owner, "worker"))
	n, err := a.TaskClaims().Reap(ctx, key, 10)
	check(err)
	if n != 0 {
		t.Fatal("reaper released unresolved execution")
	}
	work, err := b.ClaimRunnerDispatch(ctx, put.BaseURL, late)
	check(err)
	if work.ClaimID == "" || work.CanAdvance {
		t.Fatal("recovery could advance under stale task authority")
	}
	canStart, err := b.MayStartRunnerDispatch(ctx, put.BaseURL, late, work.ClaimID)
	check(err)
	if canStart {
		t.Fatal("recovery may inspect but cannot create a run under stale task authority")
	}
	lateEvidence := storage.RunnerObservation{RunID: "late-run", Status: "succeeded", Evidence: "Late verified evidence"}
	observed, err := b.ObserveRunnerDispatch(ctx, late, work.ClaimID, lateEvidence)
	check(err)
	if !observed.ReleasePending {
		t.Fatal("late evidence released the unresolved task attempt")
	}
	lateTask, err := a.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: second, Credential: owner})
	check(err)
	if lateTask.Status != "doing" || lateTask.Revision != 0 || len(lateTask.Notes) != 1 || lateTask.Notes[0].Kind != "runner_result_stale" {
		t.Fatalf("late evidence advanced a stale task: %+v", lateTask)
	}
	t.Run("terminal replay preserves the original response after occupancy release", func(t *testing.T) {
		release := storage.RunnerControlCommand{Project: key.Project, RequestID: late.RequestID,
			Action: "release", ControlRequestID: "release-after-late-result"}
		cleared, err := a.ApplySettledRunnerControlWithReceipt(t.Context(), key.Tenant, owner, release, observed)
		if err != nil || cleared.ReleasePending {
			t.Fatalf("Owner did not release the settled occupancy: %v", err)
		}
		replayed, err := b.ObserveRunnerDispatch(t.Context(), late, work.ClaimID, lateEvidence)
		if err != nil || !reflect.DeepEqual(replayed, observed) {
			t.Fatalf("terminal replay changed the first release_pending from %t to %t: %v", observed.ReleasePending, replayed.ReleasePending, err)
		}
		task, err := a.ReadRuntimeTask(t.Context(), storage.TaskAccess{ProjectKey: key, TaskID: second, Credential: owner})
		if err != nil || task.Status != "blocked" || task.Revision != 0 || len(task.Notes) != 1 {
			t.Fatalf("replay changed the released task or its result history: %+v (%v)", task, err)
		}
	})

	const schedulerToken = "fixture-agent-only-for-automatic-runner-12345"
	_, _, err = a.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, OwnerCredential: owner,
		Credential: schedulerToken, ID: "scheduler", Name: "Automatic Runner Agent", Scope: "write"})
	check(err)
	policy := storage.AutoDispatchPolicy{Project: key.Project, BindingID: put.ID, AgentID: "scheduler", Enabled: true}
	_, err = a.PutRunnerAutoPolicy(ctx, key, schedulerToken, policy)
	want(err, "FORBIDDEN")
	_, err = a.PutRunnerAutoPolicy(ctx, key, owner, policy)
	check(err)
	queued := create("One automatic dispatch")
	jobs, err := b.AutomaticRunnerWork(ctx, key.Tenant, put.BaseURL, "")
	check(err)
	if len(jobs) != 1 {
		t.Fatalf("expected one eligible policy, got %+v", jobs)
	}
	modified := put
	modified.RunnerID = "runner-updated"
	updated, err := a.PutRunnerBinding(ctx, key, owner, modified)
	check(err)
	auto, err := b.ReserveAutomaticRunnerDispatch(ctx, jobs[0])
	check(err)
	if auto.RequestID != "" {
		t.Fatal("a binding changed after observation consumed an automatic slot")
	}
	_, err = b.PutRunnerAutoPolicy(ctx, key, owner, policy)
	check(err)
	jobs, err = a.AutomaticRunnerWork(ctx, key.Tenant, updated.BaseURL, "")
	check(err)
	if len(jobs) != 1 || jobs[0].Target.RunnerID != modified.RunnerID || jobs[0].Target.Version != updated.Version {
		t.Fatalf("reauthorization did not pin the updated binding: %+v", jobs)
	}
	auto, err = a.reserveAutomaticRunnerDispatch(ctx, runnerCommitLoss{transactionStarter: a.pool}, jobs[0])
	want(err, "COMMIT_UNKNOWN")
	if auto.RequestID != "" {
		t.Fatal("a rejected automatic reservation returned a dispatch reference")
	}
	beforeAuto, err := b.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: queued, Credential: owner})
	check(err)
	if beforeAuto.Status != "todo" || beforeAuto.Attempt != 0 {
		t.Fatal("a rejected automatic reservation consumed a queued task")
	}
	var committedAuto string
	auto, err = a.reserveAutomaticRunnerDispatch(ctx, runnerCommitLoss{transactionStarter: a.pool, afterCommit: func() {
		check(b.pool.QueryRow(ctx, `SELECT request_id FROM mantis.runner_dispatches WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND automatic`,
			key.Tenant, key.Project, queued).Scan(&committedAuto))
	}}, jobs[0])
	if err != nil || auto.RequestID == "" || auto.RequestID != committedAuto {
		t.Fatalf("the automatic reservation was not recovered from its committed dispatch: %+v (%v)", auto, err)
	}
	t.Log("PostgreSQL recovered the original automatic Runner reservation after losing the commit reply")
	waiting := create("Wait for the active automatic attempt")
	concurrent, err := b.ReserveAutomaticRunnerDispatch(ctx, jobs[0])
	check(err)
	queuedTask, err := b.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: waiting, Credential: owner})
	check(err)
	if concurrent.RequestID != "" || queuedTask.Status != "todo" || queuedTask.Attempt != 0 {
		t.Fatal("an occupied automatic slot let another scheduler consume the next task")
	}
	autoWork, err := b.ClaimRunnerDispatch(ctx, updated.BaseURL, auto)
	check(err)
	if !autoWork.Dispatch.Automatic || autoWork.Dispatch.TaskID != queued || autoWork.ClaimID == "" {
		t.Fatalf("automatic work did not pin the expected task and provenance: %+v", autoWork)
	}
	allowed, err := b.MayStartRunnerDispatch(ctx, updated.BaseURL, auto, autoWork.ClaimID)
	check(err)
	if !allowed {
		t.Fatal("the current policy could not create its run")
	}
	_, err = a.PutRunnerAutoPolicy(ctx, key, owner, storage.AutoDispatchPolicy{Project: key.Project})
	check(err)
	allowed, err = b.MayStartRunnerDispatch(ctx, updated.BaseURL, auto, autoWork.ClaimID)
	check(err)
	if allowed {
		t.Fatal("the outbox could create a run after policy disable")
	}
	_, err = a.PutRunnerAutoPolicy(ctx, key, owner, policy)
	check(err)
	allowed, err = b.MayStartRunnerDispatch(ctx, updated.BaseURL, auto, autoWork.ClaimID)
	check(err)
	if allowed {
		t.Fatal("reauthorization revived an older automatic attempt")
	}
	t.Run("Runner commands survive commit reply loss", func(t *testing.T) {
		verifyPostgresRunnerCommandReadback(t, a, b, key.Tenant, owner)
	})
	t.Run("dispatch links keep identically named tenant projects separate", func(t *testing.T) {
		const otherOwner = "fixture-other-owner-for-runner-storage-12345"
		other := ref
		other.Tenant = "other-team"
		check(a.BootstrapRuntimeOwner(ctx, other.Tenant, otherOwner))
		_, err := a.CreateRuntimeProject(ctx, other.ProjectKey, otherOwner, "done")
		check(err)
		_, err = b.ReadRunnerDispatchLink(ctx, other, otherOwner)
		want(err, "NOT_FOUND")
		_, err = b.ReadRunnerDispatchLink(ctx, ref, otherOwner)
		want(err, "UNAUTHORIZED")
		link, err := b.ReadRunnerDispatchLink(ctx, ref, reviewer)
		check(err)
		if link.TaskID != first || link.RunID != "run-a" || link.Target == nil ||
			link.Target.BaseURL != put.BaseURL || link.Target.PlatformProject != put.PlatformProject {
			t.Fatalf("incorrect stored run link: %+v", link)
		}
	})
}
