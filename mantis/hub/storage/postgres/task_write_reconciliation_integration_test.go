// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func TestPostgresTaskWriteRecoversPublishedReceiptWithoutRepeatingTheWrite(t *testing.T) {
	ctx := t.Context()
	dsn := os.Getenv("MANTIS_POSTGRES_TASK_WRITE_TEST_DSN")
	if dsn == "" {
		t.Fatal("a separate PostgreSQL TLS fixture is required")
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	faultCode := func(err error) string {
		var fault *storage.TaskClaimError
		if errors.As(err, &fault) {
			return fault.Code
		}
		return ""
	}
	connect := func(id string) *Schema {
		t.Helper()
		schema, err := Open(ctx, dsn, Options{InstanceID: id})
		check(err)
		t.Cleanup(func() { _ = schema.Close() })
		return schema
	}
	writer, peer := connect("task-write-a"), connect("task-write-b")
	var name string
	var empty, tls bool
	check(peer.pool.QueryRow(ctx, `SELECT current_database(), to_regnamespace('mantis') IS NULL,
		(SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid())`).Scan(&name, &empty, &tls))
	if !strings.HasPrefix(name, "mantis_test_") || !empty || !tls {
		t.Fatal("expected an empty TLS integration fixture")
	}

	_, err := writer.Migrate(ctx)
	check(err)
	const owner = "fixture-owner-for-task-write-reconciliation"
	const worker = "fixture-editor-for-task-write-reconciliation"
	project := storage.ProjectKey{Tenant: "receipt-team", Project: "tasks"}
	check(writer.BootstrapRuntimeOwner(ctx, project.Tenant, owner))
	_, err = writer.CreateRuntimeProject(ctx, project, owner, "done")
	check(err)
	actor, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: project, OwnerCredential: owner, Credential: worker,
		ID: "worker", Name: "Editor", Scope: "write"})
	check(err)
	tasks, err := writer.CreateRuntimeTasks(ctx, storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: project, Credential: owner},
		RequestID: "seed-task", InputSHA256: credentialDigest("seed-input"),
		Drafts: []storage.RuntimeTaskDraft{{Ref: "seed", Title: "Initial title"}}})
	check(err)
	if len(tasks) != 1 {
		t.Fatalf("expected one fixture task, got %d", len(tasks))
	}
	task := tasks[0]
	access := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: worker}
	ctx = storage.WithTaskCredentialOperation(ctx, project.Project, task.ID, storage.CredentialTaskUpdate)
	original := runtimeTaskWrite{TaskAccess: access, kind: "edit-task", requestID: "first-edit", fingerprint: credentialDigest("first-input")}
	edit := func(title string, expected int64) func(pgx.Tx, storage.RuntimeActor, time.Time) error {
		return func(tx pgx.Tx, actor storage.RuntimeActor, now time.Time) error {
			current, err := runtimeTaskForEdit(ctx, tx, actor, access, expected)
			if err != nil {
				return err
			}
			in := storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{TaskAccess: access}, Title: &title}
			kind, status, err := updateRuntimeTaskFields(ctx, tx, in, current)
			if err != nil {
				return err
			}
			_, err = appendTaskEvent(ctx, tx, project, task.ID, actor.ID, kind, status, now)
			return err
		}
	}
	unknown, err := writer.writeRuntimeTaskOn(ctx, runnerCommitLoss{transactionStarter: writer.pool}, original, edit("First revision", task.Version))
	if faultCode(err) != "COMMIT_UNKNOWN" || unknown.ID != "" {
		t.Errorf("uncommitted edit returned unverified state: task present=%v, code=%s", unknown.ID != "", faultCode(err))
	}
	before, err := peer.ReadRuntimeTask(ctx, access)
	check(err)
	if before.Title != task.Title || before.Version != task.Version {
		t.Fatal("the rolled-back write changed the original revision")
	}

	laterTitle := "Later revision"
	afterCommit := func() {
		later := original
		later.requestID, later.fingerprint = "later-edit", credentialDigest("later-input")
		_, err := peer.writeRuntimeTask(ctx, later, edit(laterTitle, task.Version+1))
		check(err)
	}
	got, err := writer.writeRuntimeTaskOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: afterCommit},
		original, edit("First revision", task.Version))
	if err != nil || got.Title != "First revision" || got.Version != task.Version+1 {
		t.Fatalf("expected first PostgreSQL receipt after lost reply, version %d (%v)", got.Version, err)
	}
	current, err := peer.ReadRuntimeTask(ctx, access)
	check(err)
	if current.Title != laterTitle || current.Version != task.Version+2 {
		t.Fatal("recovery rewrote the later revision")
	}
	_, err = peer.writeRuntimeTask(ctx, original, func(pgx.Tx, storage.RuntimeActor, time.Time) error {
		t.Fatal("replay attempted to write")
		return nil
	})
	check(err)
	changed := original
	changed.fingerprint = credentialDigest("different-input")
	if _, err := peer.writeRuntimeTask(ctx, changed, edit("Different", current.Version)); faultCode(err) != "CONFLICT" {
		t.Fatalf("changed command did not conflict: %v", err)
	}
	original.requestID = "revoked-edit"
	revoked, err := writer.writeRuntimeTaskOn(ctx, runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		check(peer.RevokeRuntimeAgent(ctx, project.Tenant, owner, actor.ID))
	}}, original, edit("After revoke fixture", current.Version))
	if faultCode(err) != "UNAUTHORIZED" || revoked.ID != "" {
		t.Fatalf("revoked worker recovered state: task present=%v, code=%s", revoked.ID != "", faultCode(err))
	}

	var events int
	check(peer.pool.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events
		WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND kind='task_updated'`,
		project.Tenant, project.Project, task.ID).Scan(&events))
	if events != 3 {
		t.Fatalf("expected only the three committed PostgreSQL edits, got %d", events)
	}
	t.Log("Recovered the original PostgreSQL receipt after a later edit and rejected recovery after Agent revocation")
}
