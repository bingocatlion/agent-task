// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile"
)

func TestPostgresTaskReviews_ApprovalReworkAndWorkspaceWriteback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	dsn := os.Getenv("MANTIS_POSTGRES_REVIEW_TEST_DSN")
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil || dsn == "" {
		t.Fatal("MANTIS_POSTGRES_REVIEW_TEST_DSN must identify a fresh mantis_test_* database")
	}
	db, err := pgx.ConnectConfig(ctx, cfg.ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	var name string
	var blank bool
	if err := db.QueryRow(ctx, "SELECT current_database(),to_regnamespace('mantis') IS NULL").Scan(&name, &blank); err != nil ||
		!strings.HasPrefix(name, "mantis_test_") || !blank {
		t.Fatalf("expected isolated fresh review database, got %q empty=%v: %v", name, blank, err)
	}
	connect := func(id string) *Schema {
		t.Helper()
		store, err := Open(ctx, dsn, Options{InstanceID: id})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		return store
	}
	a, b := connect("review-a"), connect("review-b")
	previous := connect("review-previous")
	previous.scripts = previous.scripts[:taskLifecycleVersion]
	old, err := previous.Migrate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first, second := a.TaskReviews(), b.TaskReviews()
	const original = "# Task list\r\n\r\n- [ ] 1.1 Fix refund handling\r\n- [ ] 1.2 Add test coverage\r\n"
	parsed, err := openspecfile.Parse([]byte(original), false)
	if err != nil || len(parsed) != 2 {
		t.Fatalf("invalid checklist fixture: %v", err)
	}
	file := filepath.Join(t.TempDir(), "tasks.md")
	if err := os.WriteFile(file, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO mantis.tenants(id) VALUES ('team'),('foreign');
		INSERT INTO mantis.projects(tenant_id,id,deps_unblock_on) VALUES ('team','demo','review'),('foreign','demo','review');
		INSERT INTO mantis.agents(tenant_id,id,name) VALUES ('team','builder','Builder'),('team','owner','Owner'),
			('team','reviewer','Reviewer'),('team','admin','Administrator');
		INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status,submission_revision,submitted_by)
			VALUES ('team','demo','legacy-approved','legacy','1.1','Approved','a','openspec',1,'done',2,'builder'),
			('team','demo','legacy-prechecked','legacy','1.2','Done before import','b','openspec',2,'done',0,NULL);`)
	legacyCatalog := connect("review-sql-006")
	legacyCatalog.scripts = legacyCatalog.scripts[:runtimeCatalogVersion]
	prior, err := legacyCatalog.Migrate(ctx)
	if err != nil || prior.Version != runtimeCatalogVersion || len(prior.Recorded) != runtimeCatalogVersion-taskLifecycleVersion ||
		prior.History[taskLifecycleVersion-1] != old.History[taskLifecycleVersion-1] {
		t.Fatalf("migration did not preserve the prior ledger: %v", err)
	}
	exec(`INSERT INTO mantis.project_grants(tenant_id,project_id,agent_id,scope,reviewer,is_owner) VALUES
			('team','demo','builder','write',false,false),('team','demo','owner','admin',false,true),
			('team','demo','admin','admin',false,false),('team','demo','reviewer','read',true,false);
		INSERT INTO mantis.repository_bindings(tenant_id,project_id,id,remote,openspec_root)
			VALUES ('team','demo','repo-demo','https://fixture.invalid/proj','openspec');`)
	exec(`INSERT INTO mantis.plan_sources(tenant_id,project_id,change_key,repository_id,source_sha256)
		VALUES ('team','demo','change','repo-demo',$1)`, credentialDigest(original))
	exec(`INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
		VALUES ('team','demo','first','change','1.1','Refund',$1,'openspec',1,'todo'),
			('team','demo','second','change','1.2','Tests',$2,'openspec',2,'todo')`,
		parsed[0].Entry.Fingerprint, parsed[1].Entry.Fingerprint)
	exec(`INSERT INTO mantis.task_dependencies(tenant_id,project_id,task_id,prerequisite_id,enabled)
		VALUES ('team','demo','second','first',true),('team','demo','legacy-prechecked','legacy-approved',false)`)
	planCatalog := connect("review-sql-007")
	planCatalog.scripts = planCatalog.scripts[:planCatalogVersion]
	planned, err := planCatalog.Migrate(ctx)
	if err != nil || planned.Version != planCatalogVersion || len(planned.Recorded) != 1 ||
		!slices.Equal(planned.History[:runtimeCatalogVersion], prior.History) {
		t.Fatalf("SQL 007 did not preserve the previous ledger: %v", err)
	}
	exec(`UPDATE mantis.plans SET goal='Preserve the existing goal' WHERE tenant_id='team' AND project_id='demo' AND change_key='change'`)
	stageCatalog := connect("review-sql-008")
	stageCatalog.scripts = stageCatalog.scripts[:planStagingVersion]
	staged, err := stageCatalog.Migrate(ctx)
	if err != nil || staged.Version != planStagingVersion || len(staged.Recorded) != 1 ||
		!slices.Equal(staged.History[:planCatalogVersion], planned.History) {
		t.Fatalf("SQL 008 did not preserve the previous ledger: %v", err)
	}
	var goal string
	var version int64
	if err := db.QueryRow(ctx, `SELECT goal,import_version FROM mantis.plans WHERE tenant_id='team' AND project_id='demo' AND change_key='change'`).
		Scan(&goal, &version); err != nil || goal != "Preserve the existing goal" || version != 1 {
		t.Fatalf("SQL 008 lost the previous plan: goal=%q version=%d err=%v", goal, version, err)
	}
	exec(`INSERT INTO mantis.plan_previews(tenant_id,project_id,change_key,id,expected_version,fingerprint,payload,view,created_at)
		VALUES('team','demo','change','preview-before-009',1,repeat('a',64),decode('aabb','hex'),decode('ccdd','hex'),clock_timestamp())`)
	upgraded, err := a.Migrate(ctx)
	if err != nil || upgraded.Version != latestSchemaVersion || len(upgraded.Recorded) != latestSchemaVersion-planStagingVersion ||
		!slices.Equal(upgraded.History[:planStagingVersion], staged.History) {
		t.Fatalf("upgrade did not preserve the previous ledger: %v", err)
	}
	var unchanged bool
	if err := db.QueryRow(ctx, `SELECT payload=decode('aabb','hex') AND view=decode('ccdd','hex') AND result IS NULL
		AND published_version IS NULL FROM mantis.plan_previews WHERE id='preview-before-009'`).Scan(&unchanged); err != nil || !unchanged {
		t.Fatalf("SQL 009 modified a staged preview: %v", err)
	}
	var plans, sourceEdges int
	var enabled bool
	if err := db.QueryRow(ctx, `SELECT (SELECT count(*) FROM mantis.plans WHERE tenant_id='team' AND project_id='demo'),
		(SELECT count(*) FROM mantis.task_dependencies WHERE tenant_id='team' AND project_id='demo' AND source='openspec'),
		(SELECT enabled FROM mantis.task_dependencies WHERE tenant_id='team' AND project_id='demo' AND task_id='legacy-prechecked')`).
		Scan(&plans, &sourceEdges, &enabled); err != nil || plans != 2 || sourceEdges != 2 || enabled {
		t.Fatalf("SQL 007 lost plan or dependency state: plans=%d sourceEdges=%d enabled=%v err=%v", plans, sourceEdges, enabled, err)
	}
	const builder, owner, reviewer, admin = "pg-fixture-builder-bearer", "pg-fixture-owner-bearer", "pg-fixture-reviewer-bearer", "pg-fixture-admin-bearer"
	for id, token := range map[string]string{"builder": builder, "owner": owner, "reviewer": reviewer, "admin": admin} {
		exec(`INSERT INTO mantis.agent_tokens(tenant_id,token_id,agent_id,token_hash,expires_at)
			VALUES ('team',$1,$1,$2,clock_timestamp()+interval '1 hour')`, id, credentialDigest(token))
	}
	wantFault := func(err error, code string) {
		t.Helper()
		var fault *storage.TaskClaimError
		if !errors.As(err, &fault) || fault.Code != code {
			t.Fatalf("expected %s, got %v", code, err)
		}
	}
	key := storage.ProjectKey{Tenant: "team", Project: "demo"}
	legacy, err := first.PendingWriteback(ctx, storage.TaskWritebackAccess{ProjectKey: key, Change: "legacy", Credential: owner})
	if err != nil || len(legacy) != 1 || legacy[0].TaskID != "legacy-approved" || legacy[0].Revision != 2 {
		t.Fatalf("upgrade enqueued the wrong existing approvals: %+v %v", legacy, err)
	}
	claim := func(id, token string) *storage.TaskLease {
		t.Helper()
		lease, err := a.TaskClaims().Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: id, Credential: token})
		if err != nil || lease == nil {
			t.Fatalf("claim %s: %v", id, err)
		}
		return lease
	}
	submit := func(lease *storage.TaskLease, token, request string) {
		t.Helper()
		_, err := b.TaskLeases().Handoff(ctx, storage.TaskHandoff{
			ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: lease.TaskID, Credential: token},
				LeaseGeneration: lease.LeaseGeneration, ClaimToken: lease.Token},
			ToStatus: "review", Note: "Execution finished", RequestID: request,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	submit(claim("first", builder), builder, "submit-1")
	dependent := claim("second", admin)
	review := storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: "first", Credential: admin},
		Verdict: "approve", Revision: 1, RequestID: "approve"}
	_, err = first.Review(ctx, review)
	wantFault(err, "FORBIDDEN")
	exec(`UPDATE mantis.project_grants SET scope='read',reviewer=true WHERE tenant_id='team' AND project_id='demo' AND agent_id='builder'`)
	review.Credential = builder
	_, err = first.Review(ctx, review)
	wantFault(err, "FORBIDDEN")
	exec(`UPDATE mantis.project_grants SET scope='write',reviewer=false WHERE tenant_id='team' AND project_id='demo' AND agent_id='builder'`)

	review.Credential, review.Verdict, review.Note, review.RequestID = reviewer, "reject", "Cover timeout case", "reject"
	rejected, err := second.Review(ctx, review)
	if err != nil || rejected.Status != "todo" || rejected.Revision != 1 {
		t.Fatalf("rejection state mismatch: %+v %v", rejected, err)
	}
	var notice int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events WHERE tenant_id='team' AND project_id='demo'
		AND task_id='second' AND kind='dependency_reopened'`).Scan(&notice); err != nil || notice != 1 {
		t.Fatalf("rework did not reach running dependent: %d, %v", notice, err)
	}
	_, err = a.TaskClaims().Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: "first", Credential: admin})
	wantFault(err, "NOT_CLAIMABLE")
	submit(claim("first", builder), builder, "submit-2")
	review.Verdict, review.Note, review.RequestID = "approve", "", "approve"
	_, err = first.Review(ctx, review)
	wantFault(err, "CONFLICT")

	review.Revision = 2
	exec(`ALTER TABLE mantis.writeback_outbox ADD CONSTRAINT fixture_fail CHECK (task_id<>'first')`)
	if _, err := second.Review(ctx, review); err == nil {
		t.Fatal("review succeeded without creating required outbox work")
	}
	var status string
	if err := db.QueryRow(ctx, `SELECT status FROM mantis.tasks WHERE tenant_id='team' AND project_id='demo' AND id='first'`).Scan(&status); err != nil || status != "review" {
		t.Fatalf("failure left task in %q: %v", status, err)
	}
	exec(`ALTER TABLE mantis.writeback_outbox DROP CONSTRAINT fixture_fail`)
	out, err := first.Review(ctx, review)
	if err != nil || out.Status != "done" || out.Revision != 2 {
		t.Fatalf("approval state mismatch: %+v %v", out, err)
	}
	replayed, err := second.Review(ctx, review)
	if err != nil || !reflect.DeepEqual(replayed, out) {
		t.Fatalf("review receipt changed: %+v %v", replayed, err)
	}

	access := storage.TaskWritebackAccess{ProjectKey: key, Change: "change", Credential: reviewer}
	_, err = second.PendingWriteback(ctx, access)
	wantFault(err, "FORBIDDEN")
	access.Credential = owner
	pending, err := first.PendingWriteback(ctx, access)
	if err != nil || len(pending) != 1 || pending[0].Revision != 2 || pending[0].Source == nil {
		t.Fatalf("missing approved checklist entry: %+v %v", pending, err)
	}
	source := pending[0].Source
	job := pending[0]
	approved := []hub.PendingTask{{TaskID: job.TaskID, Key: job.SpecKey, Fingerprint: job.Fingerprint, SubmissionRevision: int(job.Revision)}}
	changed := strings.Replace(original, "Fix refund handling", "Investigate changed refund requirements", 1)
	if err := os.WriteFile(file, []byte(changed), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = openspecfile.PreviewWriteback(file, approved)
	var mismatch *openspecfile.Conflict
	if !errors.As(err, &mismatch) || len(mismatch.Mismatches) != 1 || mismatch.Mismatches[0].Reason != "edited" {
		t.Fatalf("expected a conflict from the changed workspace: %v", err)
	}
	report := storage.TaskWritebackReport{TaskWritebackAccess: access, ConfirmationID: "conflict-1", FileSHA256: mismatch.Fingerprint,
		RepositoryID: source.RepositoryID, Path: source.Path, Tasks: pending, Outcome: "conflict", Mismatches: mismatch.Mismatches}
	writer := second.(*taskStore)
	conflict, err := writer.recordWritebackOn(ctx, runnerCommitLoss{transactionStarter: b.pool, afterCommit: func() {}}, report)
	if err != nil || conflict.Acknowledged != 1 || conflict.Outcome != "conflict" {
		t.Fatalf("expected original conflict after a lost PostgreSQL commit reply: %+v %v", conflict, err)
	}
	if still, err := second.PendingWriteback(ctx, access); err != nil || len(still) != 1 {
		t.Fatalf("conflict consumed pending work: %+v %v", still, err)
	}
	if err := os.WriteFile(file, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	plan, err := openspecfile.PreviewWriteback(file, approved)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := plan.Apply(); err != nil || n != 1 {
		t.Fatalf("could not write the approved task: %d %v", n, err)
	}
	report.ConfirmationID, report.FileSHA256, report.Outcome, report.Mismatches = "confirm-1", plan.AfterSHA256, "confirmed", nil
	report.Path += ".unexpected"
	_, err = second.RecordWriteback(ctx, report)
	wantFault(err, "CONFLICT")
	report.Path = source.Path
	exec(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT fixture_no_ack CHECK (request_id<>'confirm-1')`)
	if _, err := second.RecordWriteback(ctx, report); err == nil {
		t.Fatal("confirmation succeeded after the receipt write failed")
	}
	if still, err := first.PendingWriteback(ctx, access); err != nil || len(still) != 1 {
		t.Fatalf("failed confirmation consumed pending work: %+v %v", still, err)
	}
	exec(`ALTER TABLE mantis.command_receipts DROP CONSTRAINT fixture_no_ack`)
	unconfirmed, err := writer.recordWritebackOn(ctx, runnerCommitLoss{transactionStarter: b.pool}, report)
	wantFault(err, "COMMIT_UNKNOWN")
	if unconfirmed.Acknowledged != 0 {
		t.Fatalf("rolled-back confirmation returned an unverified receipt: %+v", unconfirmed)
	}
	if still, err := first.PendingWriteback(ctx, access); err != nil || len(still) != 1 {
		t.Fatalf("uncommitted confirmation consumed pending work: %+v %v", still, err)
	}
	// After the real commit a peer can lock the same project before readback.
	// The published receipt remains visible without taking the project writer lock.
	readbackCtx, cancelReadback := context.WithTimeout(ctx, 2*time.Second)
	defer cancelReadback()
	var projectWriter pgx.Tx
	defer func() {
		if projectWriter != nil {
			_ = projectWriter.Rollback(ctx)
		}
	}()
	confirmed, err := writer.recordWritebackOn(readbackCtx, runnerCommitLoss{transactionStarter: b.pool, afterCommit: func() {
		saved, err := first.ReadWritebackReceipt(ctx, access, report.ConfirmationID)
		if err != nil || saved.Receipt.FileSHA256 != report.FileSHA256 {
			t.Fatalf("peer could not read the committed proof: %v", err)
		}
		projectWriter, err = a.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := lockTaskProject(ctx, projectWriter, key); err != nil {
			t.Fatal(err)
		}
	}}, report)
	if err != nil || confirmed.Acknowledged != 1 {
		t.Fatalf("could not confirm written file: %+v %v", confirmed, err)
	}
	queried, err := first.ReadWritebackReceipt(readbackCtx, access, report.ConfirmationID)
	if err != nil || queried.Receipt != confirmed {
		t.Fatalf("receipt lookup waited on an unrelated project writer: %+v %v", queried.Receipt, err)
	}
	if err := projectWriter.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	projectWriter = nil
	cached, err := first.RecordWriteback(ctx, report)
	if err != nil || cached != confirmed {
		t.Fatalf("writeback receipt changed: %+v %v", cached, err)
	}
	record, err := first.ReadWritebackReceipt(ctx, access, "conflict-1")
	if err != nil || record.Receipt != conflict || len(record.Report.Mismatches) != 1 ||
		record.Report.Mismatches[0] != mismatch.Mismatches[0] || record.Report.Credential != "" {
		t.Fatalf("stored conflict report was not preserved: %v", err)
	}
	denied := access
	denied.Credential = admin
	_, err = first.ReadWritebackReceipt(ctx, denied, "confirm-1")
	wantFault(err, "FORBIDDEN")
	denied = access
	denied.Tenant = "foreign"
	_, err = first.ReadWritebackReceipt(ctx, denied, "confirm-1")
	wantFault(err, "UNAUTHORIZED")
	report.FileSHA256 = credentialDigest("different")
	_, err = first.RecordWriteback(ctx, report)
	wantFault(err, "CONFLICT")
	if pending, err := first.PendingWriteback(ctx, access); err != nil || len(pending) != 0 {
		t.Fatalf("confirmed writeback remains pending: %+v %v", pending, err)
	}
	final, err := os.ReadFile(file)
	if err != nil || string(final) != strings.Replace(original, "- [ ] 1.1", "- [x] 1.1", 1) {
		t.Fatalf("local write touched non-approved content: %q %v", final, err)
	}

	submit(dependent, admin, "submit-dependent")
	batch := storage.TaskReviewBatch{ProjectKey: key, Credential: admin, Items: []storage.TaskReviewItem{
		{TaskID: "first", Revision: 1, RequestID: "stale-batch-item", Verdict: "approve"},
		{TaskID: "second", Revision: 1, RequestID: "approve-dependent", Verdict: "approve"},
	}}
	_, err = first.ReviewBatch(ctx, batch)
	wantFault(err, "FORBIDDEN")
	batch.Credential = reviewer
	decisions, err := first.ReviewBatch(ctx, batch)
	if err != nil || len(decisions) != 2 || decisions[0].TaskID != "first" || decisions[1].TaskID != "second" {
		t.Fatalf("batch did not preserve input order: %+v %v", decisions, err)
	}
	if decisions[0].Error == nil || decisions[0].Error.Code != "CONFLICT" ||
		decisions[1].Error != nil || decisions[1].Decision == nil || decisions[1].Decision.Status != "done" {
		t.Fatalf("stale review rolled back independent batch decision: %+v", decisions)
	}
	items, err := second.PendingWriteback(ctx, access)
	if err != nil || len(items) != 1 || items[0].TaskID != "second" {
		t.Fatalf("batch did not enqueue the independently approved task: %+v %v", items, err)
	}
	report.Tasks, report.ConfirmationID, report.FileSHA256 = items, "denied-after-commit", credentialDigest("second-file-proof")
	deniedReceipt, err := writer.recordWritebackOn(ctx, runnerCommitLoss{transactionStarter: b.pool, afterCommit: func() {
		exec(`UPDATE mantis.project_grants SET is_owner=false WHERE tenant_id='team' AND project_id='demo' AND agent_id='owner'`)
	}}, report)
	wantFault(err, "FORBIDDEN")
	if deniedReceipt.Acknowledged != 0 {
		t.Fatal("previous Owner recovered a restricted receipt after losing authority")
	}
	exec(`UPDATE mantis.project_grants SET is_owner=true WHERE tenant_id='team' AND project_id='demo' AND agent_id='owner'`)
	stored, err := first.ReadWritebackReceipt(ctx, access, report.ConfirmationID)
	if err != nil || stored.Receipt.Acknowledged != 1 {
		t.Fatalf("committed receipt was not available to an authorized Owner: %+v %v", stored.Receipt, err)
	}
	var syncEvents int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events WHERE tenant_id='team' AND project_id='demo'
		AND kind IN ('spec_synced','spec_sync_conflict')`).Scan(&syncEvents); err != nil || syncEvents != 3 {
		t.Fatalf("expected three writeback events, got %d (%v)", syncEvents, err)
	}
	t.Log("PostgreSQL reconciled the original confirmation and conflict after commit reply loss and enforced current Owner authority")
	t.Run("staged OpenSpec commit loss", func(t *testing.T) {
		verifyPostgresStageCommitRecovery(t, a, b, key, owner)
	})
	t.Run("inline preview commit loss followed by two peer publications", func(t *testing.T) {
		verifyPostgresInlinePreviewRecovery(t, a, b, key, owner)
	})
	t.Run("publication commit loss followed by another publication", func(t *testing.T) {
		verifyPostgresPublicationRecovery(t, a, b, key, owner)
	})
	t.Run("stage start commit loss followed by plan publication", func(t *testing.T) {
		verifyPostgresStageStartRecovery(t, a, b, key, owner)
	})
	t.Run("conflict review commit loss followed by recurrence", func(t *testing.T) {
		verifyPostgresConflictReviewRecovery(t, a, b, key, owner)
	})
	t.Run("conflict observation commit loss followed by review", func(t *testing.T) {
		verifyPostgresConflictObservationRecovery(t, a, b, key, owner)
	})
	t.Run("checklist commit loss followed by a later import", func(t *testing.T) {
		verifyPostgresChecklistImportReconciliation(t, a, b, key, owner)
	})
	t.Run("task review commit loss", func(t *testing.T) {
		verifyPostgresTaskReviewReadback(t, a, b, key, owner, builder, reviewer)
	})
}
