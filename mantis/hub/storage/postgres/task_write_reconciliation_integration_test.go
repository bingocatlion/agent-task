// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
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
	unknown, err := writer.writeRuntimeTaskOn(ctx, writer.pool, original, edit("First revision", task.Version),
		func(tx pgx.Tx) pgx.Tx { return taskCommitAborted{Tx: tx} })
	if faultCode(err) != "COMMIT_UNKNOWN" || unknown.ID != "" {
		t.Errorf("uncommitted edit returned unverified state: task present=%v, code=%s", unknown.ID != "", faultCode(err))
	}
	before, err := peer.ReadRuntimeTask(ctx, access)
	check(err)
	if before.Title != task.Title || before.Version != task.Version {
		t.Fatal("the rolled-back write changed the original revision")
	}

	t.Run("rejected receipt returns no uncommitted snapshot", func(t *testing.T) {
		rejected := original
		rejected.requestID = "fixture-rejected-edit"
		_, err := writer.pool.Exec(ctx, `ALTER TABLE mantis.command_receipts
			ADD CONSTRAINT fixture_reject_edit CHECK (request_id <> 'fixture-rejected-edit')`)
		check(err)
		out, err := writer.writeRuntimeTask(ctx, rejected, edit("Rejected revision", task.Version))
		var database *pgconn.PgError
		if out.ID != "" || !errors.As(err, &database) || database.ConstraintName != "fixture_reject_edit" {
			t.Fatalf("expected a constraint error without an uncommitted task, got task=%v, err=%v", out.ID != "", err)
		}
		current, err := peer.ReadRuntimeTask(ctx, access)
		check(err)
		if current.Title != task.Title || current.Version != task.Version {
			t.Fatal("receipt failure left an uncommitted task revision")
		}
	})

	laterTitle := "Later revision"
	afterCommit := func() {
		later := original
		later.requestID, later.fingerprint = "later-edit", credentialDigest("later-input")
		_, err := peer.writeRuntimeTask(ctx, later, edit(laterTitle, task.Version+1))
		check(err)
	}
	got, err := writer.writeRuntimeTaskOn(ctx, writer.pool, original, edit("First revision", task.Version),
		func(tx pgx.Tx) pgx.Tx { return taskCommitReplyLoss{Tx: tx, afterCommit: afterCommit} })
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
	t.Run("committed edit replays while the project is write locked", func(t *testing.T) {
		barrier, err := writer.pool.Begin(t.Context())
		check(err)
		defer func() { _ = barrier.Rollback(context.Background()) }()
		_, _, err = lockTaskProject(t.Context(), barrier, project)
		check(err)
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		replayed, err := peer.writeRuntimeTask(limited, original, func(pgx.Tx, storage.RuntimeActor, time.Time) error {
			t.Fatal("committed edit tried to write again")
			return nil
		})
		if err != nil || replayed.ID != got.ID || replayed.Version != got.Version || replayed.Title != got.Title {
			t.Fatalf("committed PostgreSQL receipt was blocked by an unrelated project write: %v", err)
		}
		_, err = peer.writeRuntimeTask(limited, changed, edit("Different", current.Version))
		if faultCode(err) != "CONFLICT" {
			t.Fatalf("locked replay accepted a different input: %v", err)
		}
	})
	t.Run("a receipt miss rechecks after waiting for the first writer", func(t *testing.T) {
		limited, cancel := context.WithTimeout(ctx, 6*time.Second)
		defer cancel()
		tracer := &runtimeQueryCount{}
		config := writer.pool.Config()
		config.ConnConfig.Tracer = tracer
		pool, err := pgxpool.NewWithConfig(limited, config)
		check(err)
		defer pool.Close()
		in := original
		in.requestID, in.fingerprint = "concurrent-edit", credentialDigest("concurrent-input")
		entered, release := make(chan struct{}), make(chan struct{})
		signal := sync.OnceFunc(func() { close(entered) })
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		type result struct {
			task storage.RuntimeTask
			err  error
		}
		first, repeat := make(chan result, 1), make(chan result, 1)
		change := edit("Concurrent revision", current.Version)
		go func() {
			out, err := writer.writeRuntimeTaskOn(limited, pool, in, func(tx pgx.Tx, actor storage.RuntimeActor, now time.Time) error {
				signal()
				select {
				case <-release:
					return change(tx, actor, now)
				case <-limited.Done():
					return limited.Err()
				}
			}, nil)
			first <- result{out, err}
		}()
		select {
		case <-entered:
		case got := <-first:
			t.Fatalf("first write never acquired the project: %v", got.err)
		case <-limited.Done():
			t.Fatal("first write did not enter its update")
		}
		go func() {
			out, err := peer.writeRuntimeTask(limited, in, func(pgx.Tx, storage.RuntimeActor, time.Time) error {
				return errors.New("the waiting duplicate tried to write")
			})
			repeat <- result{out, err}
		}()
		waitForPostgresLock(t, limited, peer.pool, "%SELECT deps_unblock_on FROM mantis.projects%")
		unblock()
		out, replayed := <-first, <-repeat
		if out.err != nil || replayed.err != nil || out.task.ID != task.ID || replayed.task.ID != out.task.ID ||
			replayed.task.Version != out.task.Version || replayed.task.Title != "Concurrent revision" {
			t.Fatalf("waiting write did not recover the newly committed receipt: %v, %v", out.err, replayed.err)
		}
		if operations := tracer.count.Load(); operations != 8 {
			t.Fatalf("fresh keyed edit used %d driver operations, expected 8 including begin and commit", operations)
		}
		t.Log("fresh keyed edit used 8 driver operations including begin and commit")
		current = out.task
	})
	t.Run("waiting writer rechecks downgraded grant", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		defer cancel()
		barrier, err := writer.pool.Begin(ctx)
		check(err)
		defer func() { _ = barrier.Rollback(context.Background()) }()
		_, err = barrier.Exec(ctx, `UPDATE mantis.project_grants SET scope='read'
			WHERE tenant_id=$1 AND project_id=$2 AND agent_id=$3`, project.Tenant, project.Project, actor.ID)
		check(err)

		in := original
		in.requestID = "downgraded-grant"
		attempt := make(chan error, 1)
		go func() {
			_, err := peer.writeRuntimeTask(ctx, in, func(pgx.Tx, storage.RuntimeActor, time.Time) error {
				return errors.New("a downgraded writer reached the mutation")
			})
			attempt <- err
		}()
		waitForPostgresLock(t, ctx, writer.pool, "%FROM actor a LEFT JOIN LATERAL%")
		check(barrier.Commit(ctx))
		if err := <-attempt; faultCode(err) != "FORBIDDEN" {
			t.Fatalf("the waiting writer kept outdated access: %v", err)
		}
		if _, err := peer.writeRuntimeTask(ctx, original, edit("Unexpected replay", current.Version)); faultCode(err) != "FORBIDDEN" {
			t.Fatalf("the downgraded writer could replay a prior write: %v", err)
		}
		_, err = writer.pool.Exec(ctx, `UPDATE mantis.project_grants SET scope='write'
			WHERE tenant_id=$1 AND project_id=$2 AND agent_id=$3`, project.Tenant, project.Project, actor.ID)
		check(err)
	})

	t.Run("receipt replay still requires the scoped channel and task operation", func(t *testing.T) {
		scoped, err := writer.IssueRuntimeCredential(ctx, storage.RuntimeCredentialChange{
			Tenant: project.Tenant, Project: project.Project, AgentID: actor.ID, OwnerCredential: owner,
			NewCredential: "fixture-exact-task-write-rest-credential", Lifetime: time.Hour, Channel: storage.CredentialChannelREST,
			PermissionPolicy: `[{"resource":"task","resource_id":"` + task.ID + `","action":"update","channel":"rest"}]`,
		})
		check(err)
		in := original
		in.Credential = scoped.Token
		neverWrite := func(pgx.Tx, storage.RuntimeActor, time.Time) error {
			return errors.New("scoped receipt check reached the mutation")
		}
		rest := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
		out, err := peer.writeRuntimeTask(rest, in, neverWrite)
		if err != nil || out.Title != got.Title || out.Version != got.Version {
			t.Fatalf("permitted scoped replay failed: %v", err)
		}
		mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
		_, err = peer.writeRuntimeTask(mcp, in, neverWrite)
		if faultCode(err) != "FORBIDDEN" {
			t.Fatalf("cross-channel replay bypassed the credential restriction: %v", err)
		}
		otherTask := storage.WithTaskCredentialOperation(rest, project.Project, "another-task", storage.CredentialTaskUpdate)
		in.TaskID = "another-task"
		_, err = peer.writeRuntimeTask(otherTask, in, neverWrite)
		if faultCode(err) != "FORBIDDEN" {
			t.Fatalf("another task bypassed the credential restriction: %v", err)
		}
	})

	original.requestID = "revoked-edit"
	revoked, err := writer.writeRuntimeTaskOn(ctx, writer.pool, original, edit("After revoke fixture", current.Version),
		func(tx pgx.Tx) pgx.Tx {
			return taskCommitReplyLoss{Tx: tx, afterCommit: func() {
				check(peer.RevokeRuntimeAgent(ctx, project.Tenant, owner, actor.ID))
			}}
		})
	if faultCode(err) != "UNAUTHORIZED" || revoked.ID != "" {
		t.Fatalf("revoked worker recovered state: task present=%v, code=%s", revoked.ID != "", faultCode(err))
	}

	var events int
	check(peer.pool.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events
		WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND kind='task_updated'`,
		project.Tenant, project.Project, task.ID).Scan(&events))
	if events != 4 {
		t.Fatalf("expected only the four committed PostgreSQL edits, got %d", events)
	}
	t.Log("Recovered the original PostgreSQL receipt after a later edit and rejected recovery after Agent revocation")
}
