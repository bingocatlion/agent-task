// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

// verifyRuntimeRevocationFence pauses the real revoke after it acquires its token locks.
func verifyRuntimeRevocationFence(t *testing.T, ctx context.Context, db *pgx.Conn, a, b *Schema) {
	t.Helper()
	const owner = "fixture-owner-key-to-test-revocation"
	const agent = "revocation-race-agent"
	const bearer = "fixture-bearer-bound-to-revocation"
	const fixtureLock = 22916621
	key := storage.ProjectKey{Tenant: "alpha", Project: "demo"}
	if err := a.BootstrapRuntimeOwner(ctx, key.Tenant, owner); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{
		ProjectKey: key, OwnerCredential: owner, ID: agent, Name: "Revocation Race", Scope: "write", Credential: bearer,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.AuthenticateRuntime(ctx, key.Tenant, bearer); err != nil {
		t.Fatal(err)
	}
	tracer := &runtimeQueryCount{}
	config := a.pool.Config()
	config.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	traced := &Schema{pool: pool}
	t.Run("transport identity uses one statement", func(t *testing.T) {
		for _, entry := range []struct {
			token, scope, project string
			owner                 bool
		}{{bearer, "write", key.Project, false}, {owner, "admin", "", true}} {
			before := tracer.count.Load()
			identity, err := traced.AuthenticateRuntime(ctx, key.Tenant, entry.token)
			if err != nil || identity.ID == "" || identity.Project != entry.project || identity.Scope != entry.scope || identity.Owner != entry.owner {
				t.Fatalf("unexpected transport identity: %v", err)
			}
			if queries := tracer.count.Load() - before; queries != 1 {
				t.Fatalf("transport authentication performed %d database statements, expected one", queries)
			}
		}
	})
	if _, err := db.Exec(ctx, `INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
		VALUES('alpha','demo','revocation-race-task','credentials','1','Revocation race','fixture','manual',5,'todo');
		CREATE FUNCTION mantis.fixture_hold_revoke() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(22916621); RETURN NEW; END $$;
		CREATE TRIGGER fixture_hold_revoke BEFORE UPDATE ON mantis.agent_tokens
		FOR EACH ROW WHEN (OLD.agent_id='revocation-race-agent' AND OLD.revoked_at IS NULL AND NEW.revoked_at IS NOT NULL)
		EXECUTE FUNCTION mantis.fixture_hold_revoke();`); err != nil {
		t.Fatal(err)
	}

	t.Run("task detail authorizes its snapshot in one statement", func(t *testing.T) {
		for _, token := range []string{bearer, owner} {
			before := tracer.count.Load()
			detail, err := traced.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: "revocation-race-task", Credential: token})
			if err != nil || detail.ID != "revocation-race-task" || detail.Status != "todo" {
				t.Fatalf("unexpected authorized task detail: %v", err)
			}
			if calls := tracer.count.Load() - before; calls != 4 {
				t.Fatalf("task detail dispatched %d driver operations, expected begin, authorization, read, and commit", calls)
			}
		}
	})

	t.Run("rule rendering reads the project and expiry clock together", func(t *testing.T) {
		before := tracer.count.Load()
		view, err := traced.ReadRuntimeRuleRendering(ctx, key, bearer, "", "revocation-race-task", "codex")
		if err != nil || view.Variables.Project != key.Project {
			t.Fatalf("could not render the authorized rules: %+v (%v)", view.Variables, err)
		}
		if operations := tracer.count.Load() - before; operations != 11 {
			t.Fatalf("rule rendering dispatched %d driver operations, want 11", operations)
		}
	})

	t.Run("rule rendering checks expiry after waiting for the project", func(t *testing.T) {
		// given
		var expires time.Time
		if err := db.QueryRow(ctx, `UPDATE mantis.agent_tokens SET expires_at=clock_timestamp()+interval '2 seconds'
			WHERE tenant_id=$1 AND token_hash=$2 RETURNING expires_at`, key.Tenant, credentialDigest(bearer)).Scan(&expires); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := db.Exec(ctx, `UPDATE mantis.agent_tokens SET expires_at=clock_timestamp()+interval '1 hour'
				WHERE tenant_id=$1 AND token_hash=$2`, key.Tenant, credentialDigest(bearer)); err != nil {
				t.Error(err)
			}
		})
		writer, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = writer.Rollback(context.Background()) }()
		if _, _, err := lockTaskProject(ctx, writer, key); err != nil {
			t.Fatal(err)
		}

		// when
		pending := make(chan error, 1)
		go func() {
			_, err := traced.ReadRuntimeRuleRendering(ctx, key, bearer, "", "revocation-race-task", "codex")
			pending <- err
		}()
		waitForPostgresLock(t, ctx, a.pool, "WITH runtime_read_project%")
		if _, err := writer.Exec(ctx, "SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp()),0))", expires); err != nil {
			t.Fatal(err)
		}
		if err := writer.Commit(ctx); err != nil {
			t.Fatal(err)
		}

		// then
		assertPostgresReviewFault(t, <-pending, "UNAUTHORIZED")
	})

	t.Run("task detail honors exact task and channel permissions", func(t *testing.T) {
		issued, err := a.IssueRuntimeCredential(ctx, storage.RuntimeCredentialChange{
			Tenant: key.Tenant, Project: key.Project, AgentID: agent, OwnerCredential: owner,
			NewCredential: "fixture-task-detail-rest-credential", Lifetime: time.Hour, Channel: storage.CredentialChannelREST,
			PermissionPolicy: `[{"resource":"task","resource_id":"revocation-race-task","action":"read","channel":"rest"}]`,
		})
		if err != nil {
			t.Fatal(err)
		}
		access := storage.TaskAccess{ProjectKey: key, TaskID: "revocation-race-task", Credential: issued.Token}
		rest := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
		detail, err := traced.ReadRuntimeTask(rest, access)
		if err != nil || detail.ID != access.TaskID {
			t.Fatalf("scoped credential could not read the permitted task: %v", err)
		}
		mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
		_, err = traced.ReadRuntimeTask(mcp, access)
		assertPostgresReviewFault(t, err, "FORBIDDEN")
		access.TaskID = "another-task"
		_, err = traced.ReadRuntimeTask(rest, access)
		assertPostgresReviewFault(t, err, "FORBIDDEN")
		access.Credential = owner
		_, err = traced.ReadRuntimeTask(rest, access)
		assertPostgresReviewFault(t, err, "NOT_FOUND")
	})

	t.Run("task detail checks expiry after waiting for the grant", func(t *testing.T) {
		var expires time.Time
		if err := db.QueryRow(ctx, `UPDATE mantis.agent_tokens SET expires_at=clock_timestamp()+interval '2 seconds'
			WHERE tenant_id=$1 AND token_hash=$2 RETURNING expires_at`, key.Tenant, credentialDigest(bearer)).Scan(&expires); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := db.Exec(ctx, `UPDATE mantis.agent_tokens SET expires_at=clock_timestamp()+interval '1 hour'
				WHERE tenant_id=$1 AND token_hash=$2`, key.Tenant, credentialDigest(bearer)); err != nil {
				t.Error(err)
			}
		})
		held, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = held.Rollback(context.Background()) }()
		if _, err := held.Exec(ctx, `SELECT 1 FROM mantis.project_grants
			WHERE tenant_id=$1 AND project_id=$2 AND agent_id=$3 FOR UPDATE`, key.Tenant, key.Project, agent); err != nil {
			t.Fatal(err)
		}
		pending := make(chan error, 1)
		go func() {
			_, err := traced.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: "revocation-race-task", Credential: bearer})
			pending <- err
		}()
		waitForPostgresLock(t, ctx, a.pool, "WITH task_read_credential%")
		if _, err := held.Exec(ctx, "SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp()),0))", expires); err != nil {
			t.Fatal(err)
		}
		if err := held.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		var fault *storage.TaskClaimError
		if err := <-pending; !errors.As(err, &fault) || fault.Code != "UNAUTHORIZED" {
			t.Fatalf("expired credential obtained task details after waiting for its grant: %v", err)
		}
	})
	barrier, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = barrier.Rollback(context.Background()) }()
	if _, err := barrier.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", fixtureLock); err != nil {
		t.Fatal(err)
	}
	revoked := make(chan error, 1)
	go func() { revoked <- a.RevokeRuntimeAgent(ctx, key.Tenant, owner, agent) }()
	waitForPostgresLock(t, ctx, b.pool, "UPDATE mantis.agent_tokens SET revoked_at=%")
	claim := make(chan error, 1)
	go func() {
		_, err := b.TaskClaims().Claim(ctx, storage.TaskClaimCommand{
			ProjectKey: key, TaskID: "revocation-race-task", Credential: bearer, RequestID: "after-revoke",
		})
		claim <- err
	}()
	waitForPostgresLock(t, ctx, a.pool, "%SELECT a.id,t.expires_at%")

	read := make(chan error, 1)
	go func() {
		_, err := b.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: "revocation-race-task", Credential: bearer})
		read <- err
	}()
	waitForPostgresLock(t, ctx, a.pool, "WITH task_read_credential%")
	if err := barrier.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-revoked; err != nil {
		t.Fatal(err)
	}
	var fault *storage.TaskClaimError
	if err := <-claim; !errors.As(err, &fault) || fault.Code != "UNAUTHORIZED" {
		t.Fatalf("stale command after revocation = %v", err)
	}

	if err := <-read; !errors.As(err, &fault) || fault.Code != "UNAUTHORIZED" {
		t.Fatalf("stale read after revocation = %v", err)
	}
	var state string
	var businessEvents, revokeEvents int
	err = db.QueryRow(ctx, `SELECT status,
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id='alpha' AND project_id='demo' AND task_id=t.id),
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id='alpha' AND project_id='demo' AND actor=$1 AND kind='agent_revoked')
		FROM mantis.tasks t WHERE tenant_id='alpha' AND project_id='demo' AND id='revocation-race-task'`, agent).
		Scan(&state, &businessEvents, &revokeEvents)
	if err != nil || state != "todo" || businessEvents != 0 || revokeEvents != 1 {
		t.Fatalf("revocation fence left state=%s, business events=%d, audit=%d: %v", state, businessEvents, revokeEvents, err)
	}
}

type runtimeQueryCount struct{ count atomic.Int64 }

func (c *runtimeQueryCount) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.count.Add(1)
	return ctx
}

func (*runtimeQueryCount) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (c *runtimeQueryCount) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	c.count.Add(1)
	return ctx
}

func (*runtimeQueryCount) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (*runtimeQueryCount) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}
