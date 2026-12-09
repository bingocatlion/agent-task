// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub"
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
	t.Run("project list reads current authority in one statement", func(t *testing.T) {
		if _, err := db.Exec(ctx, `INSERT INTO mantis.projects (tenant_id,id,deps_unblock_on)
			VALUES ($1,'z-private','review')`, key.Tenant); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := db.Exec(ctx, `DELETE FROM mantis.projects WHERE tenant_id=$1 AND id='z-private'`, key.Tenant); err != nil {
				t.Error(err)
			}
		})
		for _, entry := range []struct {
			token string
			want  []storage.RuntimeProject
		}{
			{bearer, []storage.RuntimeProject{{ID: "demo", UnblockOn: "done"}}},
			{owner, []storage.RuntimeProject{{ID: "demo", UnblockOn: "done"}, {ID: "z-private", UnblockOn: "review"}}},
		} {
			before := tracer.count.Load()
			projects, err := traced.RuntimeProjects(ctx, key.Tenant, entry.token)
			if err != nil || !slices.Equal(projects, entry.want) {
				t.Fatalf("project list crossed scope or changed ordering: %+v (%v)", projects, err)
			}
			if operations := tracer.count.Load() - before; operations != 1 {
				t.Errorf("project list used %d driver operations, want one", operations)
			}
		}
	})
	t.Run("project list distinguishes an empty tenant from an invalid credential", func(t *testing.T) {
		const emptyTenant = "project-list-empty"
		const emptyOwner = "fixture-owner-key-for-empty-project-list"
		if err := a.BootstrapRuntimeOwner(ctx, emptyTenant, emptyOwner); err != nil {
			t.Fatal(err)
		}
		empty, err := traced.RuntimeProjects(ctx, emptyTenant, emptyOwner)
		if err != nil || empty == nil || len(empty) != 0 {
			t.Fatalf("empty tenant did not return an empty project list: %+v (%v)", empty, err)
		}
		notVisible, err := traced.RuntimeProjects(ctx, emptyTenant, bearer)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		if notVisible != nil {
			t.Fatal("invalid tenant credential returned a project list")
		}
	})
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

	t.Run("reported identity batches observation and authorized references", func(t *testing.T) {
		verifyReportedIdentityBatch(t, a, traced, tracer, key.Tenant, owner)
	})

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

	t.Run("claim detail checks authorization and reads its snapshot in one statement", func(t *testing.T) {
		for _, token := range []string{bearer, owner} {
			access := storage.TaskAccess{ProjectKey: key, TaskID: "revocation-race-task", Credential: token}
			expected, err := traced.ReadRuntimeTask(ctx, access)
			if err != nil {
				t.Fatal(err)
			}
			before := tracer.count.Load()
			actual, err := traced.ReadRuntimeTaskDetail(ctx, access)
			if err != nil || !reflect.DeepEqual(actual, expected) {
				t.Fatalf("claim projection changed (%+v, %v)", actual, err)
			}
			if operations := tracer.count.Load() - before; operations != 1 {
				t.Errorf("claim detail dispatched %d driver operations, want one", operations)
			}
		}
	})

	t.Run("REST handoff reads its committed view with one authority statement", func(t *testing.T) {
		const taskID = "handoff-response-trace"
		if _, err := db.Exec(ctx, `INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
			VALUES ($1,$2,$3,'credentials','response','Trace handoff response','trace','manual',6,'todo')`,
			key.Tenant, key.Project, taskID); err != nil {
			t.Fatal(err)
		}
		lease, err := a.TaskClaims().Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: taskID, Credential: bearer})
		if err != nil || lease == nil {
			t.Fatalf("could not claim REST handoff fixture: %v", err)
		}
		runtime, err := hub.NewTeamTaskRuntime(ctx, traced, key.Tenant, owner, "")
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(hub.HandoffInput{
			LeaseInput: hub.LeaseInput{Project: key.Project, TaskID: taskID, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
			ToStatus:   "review", Note: "Check the committed response", RequestID: "trace-handoff-response",
			Snapshot: &hub.Snapshot{NextStep: "Review checkpoint"},
		})
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequestWithContext(ctx, http.MethodPost, hub.APIPrefix+"/tasks/handoff", bytes.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+bearer)
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		handler := runtime.Handler()
		before := tracer.count.Load()
		handler.ServeHTTP(response, request)
		var result hub.HandoffResult
		err = json.Unmarshal(response.Body.Bytes(), &result)
		if response.Code != http.StatusOK || err != nil || result.Task.ID != taskID ||
			result.Task.Status != "review" || result.Task.SubmissionRevision != 1 ||
			result.Task.Snapshot == nil || result.Task.Snapshot.NextStep != "Review checkpoint" ||
			len(result.Task.Notes) != 1 || result.Task.Notes[0].Body != "Check the committed response" {
			t.Fatalf("REST handoff did not return its committed revision, note and checkpoint: HTTP %d (%v)", response.Code, err)
		}
		if operations := tracer.count.Load() - before; operations != 4 {
			t.Errorf("REST handoff dispatched %d driver operations, want four including transport authentication", operations)
		}
	})
	t.Run("rule rendering batches inputs after checking project expiry", func(t *testing.T) {
		assertRender := func(wantOperations int) storage.RuntimeRuleRendering {
			t.Helper()
			before := tracer.count.Load()
			view, err := traced.ReadRuntimeRuleRendering(ctx, key, bearer, "", "revocation-race-task", "codex")
			if err != nil || view.Variables.Project != key.Project {
				t.Fatalf("could not render the authorized rules: %+v (%v)", view.Variables, err)
			}
			if operations := tracer.count.Load() - before; operations != int64(wantOperations) {
				t.Errorf("rule rendering dispatched %d driver operations, want %d", operations, wantOperations)
			}
			return view
		}
		assertRender(4)
		t.Run("heartbeat context measures a conflicting project lock on the database clock", func(t *testing.T) {
			writer, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = writer.Rollback(context.Background()) }()
			if _, err := writer.Exec(ctx, `SELECT 1 FROM mantis.projects WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, key.Tenant, key.Project); err != nil {
				t.Fatal(err)
			}
			timing := &storage.PostgresHeartbeatTiming{}
			pending := make(chan error, 1)
			go func() {
				timed := storage.WithPostgresHeartbeatTiming(ctx, timing)
				_, err := traced.ReadRuntimeRuleRendering(timed, key, owner, "", "revocation-race-task", "codex")
				pending <- err
			}()
			waitForPostgresLock(t, ctx, a.pool, "WITH heartbeat_lock_clock%runtime_read_project%FOR KEY SHARE OF p%")
			if _, err := writer.Exec(ctx, "SELECT pg_sleep(0.06)"); err != nil {
				t.Fatal(err)
			}
			if err := writer.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-pending; err != nil || !timing.ObservedRules || timing.RulesLock < 55*time.Millisecond {
				t.Fatalf("database clock did not capture the project lock: %v (%v)", timing.RulesLock, err)
			}
		})
		t.Run("a project cursor update does not block or restart rule rendering", func(t *testing.T) {
			writer, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = writer.Rollback(context.Background()) }()
			if _, err := writer.Exec(ctx, `UPDATE mantis.projects SET event_cursor=event_cursor+1 WHERE tenant_id=$1 AND id=$2`,
				key.Tenant, key.Project); err != nil {
				t.Fatal(err)
			}
			timing := &storage.PostgresHeartbeatTiming{}
			readCtx, cancel := context.WithTimeout(storage.WithPostgresHeartbeatTiming(ctx, timing), 2*time.Second)
			defer cancel()
			view, err := traced.ReadRuntimeRuleRendering(readCtx, key, bearer, "", "revocation-race-task", "codex")
			if err != nil || view.Variables.Project != key.Project || !timing.ObservedRules || timing.RulesLock != 0 || timing.RuleSerializationConflicts != 0 {
				t.Fatalf("a cursor write disrupted the locked rules snapshot: %+v (%v)", timing, err)
			}
			if err := writer.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		})

		if _, err := db.Exec(ctx, `UPDATE mantis.tasks SET labels=ARRAY['fixture']
			WHERE tenant_id=$1 AND project_id=$2 AND id='revocation-race-task'`, key.Tenant, key.Project); err != nil {
			t.Fatal(err)
		}
		zero := 0
		for _, slug := range []string{"batch-global-a", "batch-global-b"} {
			if _, err := a.CreateRuntimeRuleSet(ctx, key.Tenant, owner, storage.RuleSetInput{Slug: slug, Name: slug, Global: true}, "{}"); err != nil {
				t.Fatal(err)
			}
			if _, err := a.WriteRuntimeRuleFile(ctx, key.Tenant, owner, storage.RuleFileInput{
				RuleSet: slug, LogicalPath: "policy.md", Target: "all", Body: slug, ExpectedVersion: &zero,
			}, "[]", false); err != nil {
				t.Fatal(err)
			}
			if slug == "batch-global-b" {
				if _, err := a.WriteRuntimeRuleFile(ctx, key.Tenant, owner, storage.RuleFileInput{
					RuleSet: slug, LogicalPath: "tagged.md", Target: "codex", Body: "label-specific",
					ExpectedVersion: &zero, AppliesToLabels: []string{"fixture"},
				}, `["fixture"]`, false); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := a.ReleaseRuntimeRuleSet(ctx, key.Tenant, owner, storage.RuleSetReleaseInput{
				RuleSet: slug, ExpectedRelease: &zero, RequestID: "release-" + slug,
				DefaultVars: map[string]any{"fixture": "published"},
			}, `{"fixture":"published"}`, credentialDigest(slug)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := a.WriteRuntimeRuleOverride(ctx, key, owner, storage.RuleOverrideInput{
			Project: key.Project, LogicalPath: "policy.md", Target: "all", Body: "project override", ExpectedVersion: &zero,
		}, false); err != nil {
			t.Fatal(err)
		}
		view := assertRender(5)
		var bodies []string
		for _, block := range view.Blocks {
			bodies = append(bodies, block.File.Body)
			if block.Layer != 3 {
				var defaults map[string]string
				if err := json.Unmarshal([]byte(block.Defaults), &defaults); err != nil ||
					block.Selection.Release != 1 || block.Layer != 0 || defaults["fixture"] != "published" {
					t.Fatalf("lost selected release, layer or defaults: %+v (%v)", block, err)
				}
			}
		}
		if !slices.Equal(bodies, []string{"batch-global-a", "batch-global-b", "project override", "label-specific"}) {
			t.Fatalf("published rules, override and label blocks are missing or out of order: %v", bodies)
		}
	})

	t.Run("rule input batch resolves the task repository and keeps its scope", func(t *testing.T) {
		primary := linkPostgresGraphFixture(t, a, key, owner, "rules-repo-primary")
		other := linkPostgresGraphFixture(t, a, key, owner, "rules-repo-other")
		observePostgresGraphFixture(t, a, primary, owner, postgresGraphObservation(0, "main", "a", "observe-rule-source"))
		if _, err := db.Exec(ctx, `INSERT INTO mantis.plan_sources(tenant_id,project_id,change_key,repository_id,source_sha256)
			VALUES ($1,$2,'credentials',$3,$4)`, key.Tenant, key.Project, primary.RepositoryID, credentialDigest("rule-source")); err != nil {
			t.Fatal(err)
		}
		zero := 0
		for _, ref := range []storage.RuntimeRepositoryRef{primary, other} {
			if _, err := a.WriteRuntimeRuleOverride(ctx, key, owner, storage.RuleOverrideInput{
				Project: key.Project, RepositoryID: ref.RepositoryID, LogicalPath: "repo-policy.md",
				Target: "all", Body: ref.RepositoryID, ExpectedVersion: &zero,
			}, false); err != nil {
				t.Fatal(err)
			}
		}
		const task = "revocation-race-task"
		inferred, err := traced.ReadRuntimeRuleRendering(ctx, key, bearer, "", task, "codex")
		if err != nil || inferred.DefaultBranch != "main" {
			t.Fatalf("could not infer the repository and its default branch: %v", err)
		}
		explicit, err := traced.ReadRuntimeRuleRendering(ctx, key, bearer, primary.RepositoryID, task, "codex")
		if err != nil || !reflect.DeepEqual(explicit, inferred) {
			t.Fatalf("explicit repository changed the task rule inputs: %v", err)
		}
		primaryOnly := false
		for _, block := range inferred.Blocks {
			primaryOnly = primaryOnly || block.File.Body == primary.RepositoryID
			if block.File.Body == other.RepositoryID {
				t.Fatal("rule inputs included an unrelated repository")
			}
		}
		if !primaryOnly {
			t.Fatal("rule inputs did not contain the task repository override")
		}
		_, err = traced.ReadRuntimeRuleRendering(ctx, key, bearer, other.RepositoryID, task, "codex")
		assertPostgresReviewFault(t, err, "VALIDATION")
		_, err = traced.ReadRuntimeRuleRendering(ctx, key, bearer, "", "missing-rule-task", "codex")
		assertPostgresReviewFault(t, err, "NOT_FOUND")
	})
	t.Run("owner rule rendering checks expiry after waiting for a conflicting project lock", func(t *testing.T) {
		// given
		var expires time.Time
		if err := db.QueryRow(ctx, `UPDATE mantis.agent_tokens SET expires_at=clock_timestamp()+interval '2 seconds'
			WHERE tenant_id=$1 AND token_hash=$2 RETURNING expires_at`, key.Tenant, credentialDigest(owner)).Scan(&expires); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := db.Exec(ctx, `UPDATE mantis.agent_tokens SET expires_at=clock_timestamp()+interval '1 hour'
				WHERE tenant_id=$1 AND token_hash=$2`, key.Tenant, credentialDigest(owner)); err != nil {
				t.Error(err)
			}
		})
		writer, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = writer.Rollback(context.Background()) }()
		if _, err := writer.Exec(ctx, `SELECT 1 FROM mantis.projects WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, key.Tenant, key.Project); err != nil {
			t.Fatal(err)
		}

		// when
		pending := make(chan error, 1)
		go func() {
			_, err := traced.ReadRuntimeRuleRendering(ctx, key, owner, "", "revocation-race-task", "codex")
			pending <- err
		}()
		waitForPostgresLock(t, ctx, a.pool, "WITH heartbeat_lock_clock%runtime_read_project%FOR KEY SHARE OF p%")
		if _, err := writer.Exec(ctx, "SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp()),0))", expires); err != nil {
			t.Fatal(err)
		}
		if err := writer.Commit(ctx); err != nil {
			t.Fatal(err)
		}

		// then
		assertPostgresReviewFault(t, <-pending, "UNAUTHORIZED")
	})

	t.Run("rule rendering fences a concurrent project deletion", func(t *testing.T) {
		missing := storage.ProjectKey{Tenant: key.Tenant, Project: "rule-project-deletion"}
		if _, err := db.Exec(ctx, `INSERT INTO mantis.projects (tenant_id,id,deps_unblock_on)
			VALUES ($1,$2,'done')`, missing.Tenant, missing.Project); err != nil {
			t.Fatal(err)
		}
		writer, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = writer.Rollback(context.Background()) }()
		if _, err := writer.Exec(ctx, `DELETE FROM mantis.projects WHERE tenant_id=$1 AND id=$2`, missing.Tenant, missing.Project); err != nil {
			t.Fatal(err)
		}
		pending := make(chan error, 1)
		go func() {
			_, err := traced.ReadRuntimeRuleRendering(ctx, missing, owner, "", "", "codex")
			pending <- err
		}()
		waitForPostgresLock(t, ctx, a.pool, "WITH heartbeat_lock_clock%runtime_read_project%FOR KEY SHARE OF p%")
		if err := writer.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		assertPostgresReviewFault(t, <-pending, "NOT_FOUND")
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
		_, err = traced.RuntimeProjects(rest, key.Tenant, issued.Token)
		assertPostgresReviewFault(t, err, "FORBIDDEN")
		_, err = traced.RuntimeProjects(mcp, key.Tenant, issued.Token)
		assertPostgresReviewFault(t, err, "FORBIDDEN")
		exact := storage.WithTaskCredentialOperation(rest, key.Project, access.TaskID, storage.CredentialTaskRead)
		visible, err := traced.RuntimeProjects(exact, key.Tenant, issued.Token)
		if err != nil || !slices.Equal(visible, []storage.RuntimeProject{{ID: key.Project, UnblockOn: "done"}}) {
			t.Fatalf("explicit allowed operation did not keep the existing scoped project read: %+v (%v)", visible, err)
		}
		access.TaskID = "another-task"
		_, err = traced.ReadRuntimeTask(rest, access)
		assertPostgresReviewFault(t, err, "FORBIDDEN")
		access.Credential = owner
		_, err = traced.ReadRuntimeTask(rest, access)
		assertPostgresReviewFault(t, err, "NOT_FOUND")
	})

	t.Run("task detail and rule rendering check expiry after waiting for the grant", func(t *testing.T) {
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
		rules := make(chan error, 1)
		go func() {
			_, err := traced.ReadRuntimeRuleRendering(ctx, key, bearer, "", "revocation-race-task", "codex")
			rules <- err
		}()
		waitForPostgresLock(t, ctx, a.pool, "WITH task_read_credential%")
		pending := make(chan error, 1)
		go func() {
			_, err := traced.ReadRuntimeTaskDetail(ctx, storage.TaskAccess{ProjectKey: key, TaskID: "revocation-race-task", Credential: bearer})
			pending <- err
		}()
		waitForPostgresLock(t, ctx, a.pool, "WITH task_read_credential%")
		listing := make(chan error, 1)
		go func() {
			_, err := traced.RuntimeProjects(ctx, key.Tenant, bearer)
			listing <- err
		}()
		waitForPostgresLock(t, ctx, a.pool, "/* runtime project list */%")
		if _, err := held.Exec(ctx, "SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp()),0))", expires); err != nil {
			t.Fatal(err)
		}
		if err := held.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		assertPostgresReviewFault(t, <-rules, "UNAUTHORIZED")
		var fault *storage.TaskClaimError
		if err := <-pending; !errors.As(err, &fault) || fault.Code != "UNAUTHORIZED" {
			t.Fatalf("expired credential obtained task details after waiting for its grant: %v", err)
		}
		assertPostgresReviewFault(t, <-listing, "UNAUTHORIZED")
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
		_, err := b.ReadRuntimeTaskDetail(ctx, storage.TaskAccess{ProjectKey: key, TaskID: "revocation-race-task", Credential: bearer})
		read <- err
	}()
	waitForPostgresLock(t, ctx, a.pool, "WITH task_read_credential%")
	listing := make(chan error, 1)
	go func() {
		_, err := b.RuntimeProjects(ctx, key.Tenant, bearer)
		listing <- err
	}()
	waitForPostgresLock(t, ctx, a.pool, "/* runtime project list */%")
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
	assertPostgresReviewFault(t, <-listing, "UNAUTHORIZED")
	_, err = traced.ReadRuntimeRuleRendering(ctx, key, bearer, "", "revocation-race-task", "codex")
	assertPostgresReviewFault(t, err, "UNAUTHORIZED")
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

func verifyReportedIdentityBatch(t *testing.T, writer, reader *Schema, tracer *runtimeQueryCount, tenant, owner string) {
	t.Helper()
	ctx := t.Context()
	key := storage.ProjectKey{Tenant: tenant, Project: "identity-batch"}
	if _, err := writer.CreateRuntimeProject(ctx, key, owner, "done"); err != nil {
		t.Fatal(err)
	}
	rule, err := writer.PublishRuntimeLegacyRule(ctx, tenant, owner, storage.RuleInput{Slug: "identity-batch-rules", Body: "Review the change."})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.BindRuntimeLegacyRule(ctx, key, owner, storage.RuleBinding{Project: key.Project, Slug: rule.Slug}); err != nil {
		t.Fatal(err)
	}
	input := storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: key, Credential: owner},
		Drafts: []storage.RuntimeTaskDraft{{Ref: "identity-batch", Title: "Report the worker's active claim"}}}
	tasks, err := writer.CreateRuntimeTasks(ctx, input)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("create identity fixture task: %v", err)
	}
	for _, scope := range []string{"write", "read"} {
		t.Run(scope, func(t *testing.T) {
			agent := "identity-batch-" + scope
			token := "postgres-identity-batch-token-" + scope
			if _, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{
				ProjectKey: key, OwnerCredential: owner, ID: agent, Credential: token, Name: agent, Scope: scope,
			}); err != nil {
				t.Fatal(err)
			}
			var lease *storage.TaskLease
			if scope == "write" {
				lease, err = writer.TaskClaims().Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: tasks[0].ID, Credential: token})
				if err != nil || lease == nil {
					t.Fatalf("claim the identity fixture task: %v", err)
				}
			}
			before := tracer.count.Load()
			report, err := reader.ReportRuntimeIdentity(ctx, tenant, token, storage.RuntimePresence{})
			if operations := tracer.count.Load() - before; operations != 7 {
				t.Errorf("identity dispatched %d driver operations, expected 7 including begin and commit", operations)
			}
			if err != nil || report.Actor.ID != agent || report.Actor.Scope != scope ||
				len(report.RuleVersions) != 1 || report.RuleVersions[0].Slug != rule.Slug || report.RuleVersions[0].Version != rule.Version {
				t.Fatalf("identity lost its actor or rule reference: %+v (%v)", report, err)
			}
			if lease == nil {
				if len(report.ActiveClaims) != 0 {
					t.Fatalf("read-only identity received task claims: %+v", report.ActiveClaims)
				}
			} else if len(report.ActiveClaims) != 1 || report.ActiveClaims[0].TaskID != lease.TaskID ||
				report.ActiveClaims[0].LeaseGeneration != lease.LeaseGeneration || !report.ActiveClaims[0].LeaseUntil.Equal(lease.LeaseUntil) {
				t.Fatalf("worker identity lost its active claim: %+v", report.ActiveClaims)
			}
			var observed bool
			err = writer.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM mantis.agent_token_activity a
				JOIN mantis.agent_tokens t USING (tenant_id,token_id)
				WHERE a.tenant_id=$1 AND t.token_hash=$2)`, tenant, credentialDigest(token)).Scan(&observed)
			if err != nil || !observed {
				t.Fatalf("identity did not record credential activity: %v", err)
			}
		})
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
