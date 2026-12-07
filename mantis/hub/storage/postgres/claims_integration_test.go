// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

func TestPostgresTaskClaims_AuthorityAndReceiptsAcrossTwoPools(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 35*time.Second)
	defer stop()
	dsn := os.Getenv("MANTIS_POSTGRES_CLAIM_TEST_DSN")
	if dsn == "" {
		t.Fatal("MANTIS_POSTGRES_CLAIM_TEST_DSN is required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid claim fixture configuration")
	}
	db, err := pgx.ConnectConfig(ctx, cfg.ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	var name string
	var empty bool
	if err := db.QueryRow(ctx, "SELECT current_database(), to_regnamespace('mantis') IS NULL").Scan(&name, &empty); err != nil ||
		!strings.HasPrefix(name, "mantis_test_") || !empty {
		t.Fatalf("claim fixture requires a fresh mantis_test_* database, got %q empty=%v (%v)", name, empty, err)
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
	a, b := connect("claim-a"), connect("claim-b")
	previous := connect("claim-previous")
	previous.scripts = previous.scripts[:readyIndexVersion]
	old, err := previous.Migrate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO mantis.tenants (id) VALUES ('alpha'),('beta')")
	exec("INSERT INTO mantis.projects (tenant_id,id,deps_unblock_on) VALUES ('alpha','demo','done'),('beta','demo','done')")
	const bearerA = "postgres-real-fixture-claim-bearer-a"
	const bearerB = "postgres-real-fixture-claim-bearer-b"
	const reader = "postgres-real-fixture-read-bearer"
	for _, agent := range []struct{ id, key, scope string }{
		{"a", bearerA, "write"}, {"b", bearerB, "write"}, {"reader", reader, "read"},
	} {
		exec("INSERT INTO mantis.agents (tenant_id,id,name) VALUES ('alpha',$1,$1)", agent.id)
		exec(`INSERT INTO mantis.agent_tokens(tenant_id,token_id,agent_id,token_hash,expires_at)
			VALUES('alpha',$1,$1,$2,clock_timestamp()+interval '1 hour')`, agent.id, fmt.Sprintf("%x", sha256.Sum256([]byte(agent.key))))
		exec("INSERT INTO mantis.project_grants(tenant_id,project_id,agent_id,scope) VALUES('alpha','demo',$1,$2)", agent.id, agent.scope)
	}
	exec(`INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,priority,status)
		VALUES ('alpha','demo','ready','fixture','1.1','ready','ready','manual',1,10,'todo'),
		       ('alpha','demo','dependent','fixture','1.2','dependent','dependent','manual',2,99,'todo'),
		       ('beta','demo','ready','fixture','1.1','foreign','foreign','manual',1,100,'todo')`)
	exec("INSERT INTO mantis.task_dependencies(tenant_id,project_id,task_id,prerequisite_id) VALUES ('alpha','demo','dependent','ready')")
	upgraded, err := a.Migrate(ctx)
	if err != nil || upgraded.Version != latestSchemaVersion || len(upgraded.Recorded) != latestSchemaVersion-readyIndexVersion ||
		len(old.History) != readyIndexVersion || upgraded.History[0] != old.History[0] || upgraded.History[1] != old.History[1] {
		t.Fatalf("upgrade changed the previous migration ledger: %v", err)
	}

	first, second := a.TaskClaims(), b.TaskClaims()
	key := storage.ProjectKey{Tenant: "alpha", Project: "demo"}
	expectFault := func(err error, code string) {
		t.Helper()
		var result *storage.TaskClaimError
		if !errors.As(err, &result) || result.Code != code {
			t.Fatalf("expected %s, got %v", code, err)
		}
	}
	_, err = first.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, Credential: reader, TaskID: "ready"})
	expectFault(err, "FORBIDDEN")
	_, err = first.Claim(ctx, storage.TaskClaimCommand{ProjectKey: storage.ProjectKey{Tenant: "beta", Project: "demo"}, Credential: bearerA, TaskID: "ready"})
	expectFault(err, "UNAUTHORIZED")
	_, err = first.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, Credential: bearerA, TaskID: "dependent"})
	expectFault(err, "DEPS_UNMET")

	type result struct {
		lease *storage.TaskLease
		err   error
		input storage.TaskClaimCommand
	}
	start := make(chan struct{})
	out := make(chan result, 16)
	var queue sync.WaitGroup
	for i := range 16 {
		adapter, bearer := first, bearerA
		if i%2 == 1 {
			adapter, bearer = second, bearerB
		}
		queue.Go(func() {
			<-start
			cmd := storage.TaskClaimCommand{ProjectKey: key, Credential: bearer, TaskID: "ready", RequestID: fmt.Sprintf("compete-%d", i)}
			lease, err := adapter.Claim(ctx, cmd)
			out <- result{lease, err, cmd}
		})
	}
	close(start)
	queue.Wait()
	close(out)
	var original result
	for item := range out {
		if item.err != nil {
			expectFault(item.err, "NOT_CLAIMABLE")
			continue
		}
		if original.lease != nil || item.lease == nil {
			t.Fatal("same task issued multiple leases")
		}
		original = item
	}
	if original.lease == nil || original.lease.Attempt != 1 || original.lease.LeaseGeneration != 1 || original.lease.Token == "" {
		t.Fatalf("invalid winner: %v", original.err)
	}
	replayed, err := second.Claim(ctx, original.input)
	if err != nil || replayed == nil || replayed.Token != original.lease.Token || replayed.Version != original.lease.Version {
		t.Fatalf("another instance could not replay the original lease: %v", err)
	}
	var sealed []byte
	if err := db.QueryRow(ctx, "SELECT body FROM mantis.command_receipts WHERE tenant_id='alpha' AND project_id='demo' AND request_id=$1", original.input.RequestID).Scan(&sealed); err != nil ||
		bytes.Contains(sealed, []byte(original.lease.Token)) {
		t.Fatalf("receipt exposed a lease credential or was absent: %v", err)
	}
	conflict := original.input
	conflict.TaskID = "dependent"
	_, err = second.Claim(ctx, conflict)
	expectFault(err, "CONFLICT")

	exec("UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id='alpha' AND project_id='demo' AND id='ready'")
	n, err := second.Reap(ctx, key, 1)
	if err != nil || n != 1 {
		t.Fatalf("recovery count=%d: %v", n, err)
	}
	_, err = first.Claim(ctx, original.input)
	expectFault(err, "LEASE_LOST")
	again := storage.TaskClaimCommand{ProjectKey: key, Credential: bearerB, RequestID: "retry-after-expiration"}
	recovered, err := second.Claim(ctx, again)
	if err != nil || recovered == nil || recovered.TaskID != "ready" || recovered.Attempt != 2 || recovered.LeaseGeneration != 2 {
		t.Fatalf("recovered lease has the wrong attempt or task: %v", err)
	}
	exec("UPDATE mantis.agent_tokens SET revoked_at=clock_timestamp() WHERE tenant_id='alpha' AND token_id='b'")
	_, err = first.Claim(ctx, again)
	expectFault(err, "UNAUTHORIZED")
	var events []string
	if err := db.QueryRow(ctx, `SELECT array_agg(kind ORDER BY cursor) FROM mantis.project_events WHERE tenant_id='alpha' AND project_id='demo'`).Scan(&events); err != nil ||
		strings.Join(events, ",") != "task_claimed,lease_expired,task_claimed" {
		t.Fatalf("project committed the wrong event stream: %v (%v)", events, err)
	}
	var foreign string
	if err := db.QueryRow(ctx, "SELECT status FROM mantis.tasks WHERE tenant_id='beta' AND project_id='demo' AND id='ready'").Scan(&foreign); err != nil || foreign != "todo" {
		t.Fatalf("claim changed the other tenant: %q, %v", foreign, err)
	}

	// A negative queue receipt remains empty even after a new task appears.
	emptyClaim := storage.TaskClaimCommand{ProjectKey: key, Credential: bearerA, RequestID: "empty-queue", Labels: []string{"triage", "go", "go"}}
	if lease, err := first.Claim(ctx, emptyClaim); err != nil || lease != nil {
		t.Fatalf("expected an empty queue: %v", err)
	}
	exec(`INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status,labels)
		VALUES ('alpha','demo','triage','fixture','1.3','triage','triage','manual',3,'todo',ARRAY['go','triage'])`)
	emptyClaim.Labels = []string{"go", "triage"}
	if lease, err := second.Claim(ctx, emptyClaim); err != nil || lease != nil {
		t.Fatalf("empty result changed when replayed with equivalent labels: %v", err)
	}
	exec(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT fixture_reject_receipt CHECK (request_id<>'fail-persist')`)
	failing := storage.TaskClaimCommand{ProjectKey: key, Credential: bearerA, TaskID: "triage", RequestID: "fail-persist"}
	if lease, err := second.Claim(ctx, failing); err == nil || lease != nil {
		t.Fatal("claim reported success after receipt storage failed")
	}
	var state string
	var version, cursor int64
	if err := db.QueryRow(ctx, `SELECT t.status,t.version,p.event_cursor FROM mantis.tasks t JOIN mantis.projects p
		ON p.tenant_id=t.tenant_id AND p.id=t.project_id
		WHERE t.tenant_id='alpha' AND t.project_id='demo' AND t.id='triage'`).Scan(&state, &version, &cursor); err != nil ||
		state != "todo" || version != 1 || cursor != 3 {
		t.Fatalf("failed receipt left state=%q, task version=%d, project cursor=%d: %v", state, version, cursor, err)
	}

	// The claim reaches a real lock wait. It must evaluate prerequisites only
	// after the other connection commits the new graph.
	type claimReply struct {
		lease *storage.TaskLease
		err   error
	}
	waiting := make(chan claimReply, 1)
	dependencyTx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dependencyTx.Rollback(context.Background()) }()
	if _, err := dependencyTx.Exec(ctx, `UPDATE mantis.projects SET dependency_version=dependency_version+1
		WHERE tenant_id='alpha' AND id='demo'`); err != nil {
		t.Fatal(err)
	}
	if _, err := dependencyTx.Exec(ctx, `INSERT INTO mantis.task_dependencies(tenant_id,project_id,task_id,prerequisite_id)
		VALUES ('alpha','demo','triage','ready')`); err != nil {
		t.Fatal(err)
	}
	pending := failing
	pending.RequestID = "dependency-race"
	go func() {
		lease, err := second.Claim(ctx, pending)
		waiting <- claimReply{lease, err}
	}()
	waitForPostgresLock(t, ctx, a.pool, "%SELECT deps_unblock_on FROM mantis.projects%")
	if err := dependencyTx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	expectFault((<-waiting).err, "DEPS_UNMET")

	// Work assigned to a Runner stays occupied even after its local lease
	// expires. On reconciliation the attempt limit turns it into blocked work.
	exec(`UPDATE mantis.tasks SET attempt=$1,lease_until=clock_timestamp()-interval '1 second'
		WHERE tenant_id='alpha' AND project_id='demo' AND id='ready'`, storage.MaxTaskAttempts)
	exec(`INSERT INTO mantis.task_dispatch_occupancy(tenant_id,project_id,task_id,attempt)
		VALUES ('alpha','demo','ready',$1)`, storage.MaxTaskAttempts)
	if n, err := first.Reap(ctx, key, 1); err != nil || n != 0 {
		t.Fatalf("reaper disturbed a Runner attempt: %d, %v", n, err)
	}
	exec(`DELETE FROM mantis.task_dispatch_occupancy WHERE tenant_id='alpha' AND project_id='demo' AND task_id='ready'`)
	if n, err := second.Reap(ctx, key, 1); err != nil || n != 1 {
		t.Fatalf("reaper failed after Runner released the attempt: %d, %v", n, err)
	}
	if err := db.QueryRow(ctx, `SELECT t.status,n.body FROM mantis.tasks t JOIN mantis.task_notes n
		ON n.tenant_id=t.tenant_id AND n.project_id=t.project_id AND n.task_id=t.id
		WHERE t.tenant_id='alpha' AND t.project_id='demo' AND t.id='ready'
		ORDER BY n.event_cursor DESC LIMIT 1`).Scan(&state, &foreign); err != nil || state != "blocked" || !strings.Contains(foreign, "retry limit reached") {
		t.Fatalf("exhausted task has state %q and note %q: %v", state, foreign, err)
	}

	grantTx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = grantTx.Rollback(context.Background()) }()
	if _, err := grantTx.Exec(ctx, `UPDATE mantis.project_grants SET scope='read',version=version+1
		WHERE tenant_id='alpha' AND project_id='demo' AND agent_id='a'`); err != nil {
		t.Fatal(err)
	}
	pending.RequestID = "grant-race"
	go func() {
		lease, err := second.Claim(ctx, pending)
		waiting <- claimReply{lease, err}
	}()
	waitForPostgresLock(t, ctx, a.pool, "%SELECT g.scope FROM mantis.project_grants%")
	if err := grantTx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	expectFault((<-waiting).err, "FORBIDDEN")

	cancelTx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cancelTx.Rollback(context.Background()) }()
	if _, err := cancelTx.Exec(ctx, `UPDATE mantis.projects SET dependency_version=dependency_version+1
		WHERE tenant_id='alpha' AND id='demo'`); err != nil {
		t.Fatal(err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_, err := second.Reap(cancelCtx, key, 1)
		waiting <- claimReply{err: err}
	}()
	waitForPostgresLock(t, ctx, a.pool, "%SELECT deps_unblock_on FROM mantis.projects%")
	cancel()
	if err := (<-waiting).err; !errors.Is(err, context.Canceled) {
		t.Fatalf("recovery ignored cancellation while waiting for the project: %v", err)
	}
	if err := cancelTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := second.Reap(ctx, key, 1); err != nil || n != 0 {
		t.Fatalf("pool could not recover after cancellation: %d, %v", n, err)
	}

	exec(`UPDATE mantis.project_grants SET scope='write',version=version+1
		WHERE tenant_id='alpha' AND project_id='demo' AND agent_id='a'`)
	exec(`UPDATE mantis.task_dependencies SET enabled=false
		WHERE tenant_id='alpha' AND project_id='demo' AND task_id='triage'`)
	exec(`CREATE SEQUENCE mantis.fixture_attempts;
		CREATE FUNCTION mantis.fixture_retry_claim() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF new.request_id='retry-conflict' AND nextval('mantis.fixture_attempts')<=2 THEN
				RAISE EXCEPTION 'fixture serialization failure' USING ERRCODE='40001';
			END IF;
			RETURN new;
		END $$;
		CREATE TRIGGER fixture_retry BEFORE INSERT ON mantis.command_receipts
			FOR EACH ROW EXECUTE FUNCTION mantis.fixture_retry_claim()`)
	retry := pending
	retry.RequestID = "retry-conflict"
	issued, err := first.Claim(ctx, retry)
	if err != nil || issued == nil || issued.TaskID != "triage" || issued.Attempt != 1 || issued.Version != 2 {
		t.Fatalf("retry did not eventually commit one task lease: %v", err)
	}
	var attempts, committed int
	if err := db.QueryRow(ctx, `SELECT last_value,(SELECT count(*) FROM mantis.project_events
		WHERE tenant_id='alpha' AND project_id='demo' AND task_id='triage') FROM mantis.fixture_attempts`).Scan(&attempts, &committed); err != nil ||
		attempts != 3 || committed != 1 {
		t.Fatalf("transient SQL conflict made %d attempts and %d commits: %v", attempts, committed, err)
	}
	t.Run("real revocation is ordered before a waiting mutation", func(t *testing.T) {
		verifyRuntimeRevocationFence(t, ctx, db, a, b)
	})
	t.Run("project lock precedes the batched receipt snapshot", func(t *testing.T) {
		verifyClaimReceiptBatch(t, ctx, db, a, b, key, bearerA)
	})
	t.Run("keyed point claim checks expiry after the project lock", func(t *testing.T) {
		verifyKeyedPointClaimExpiry(t, ctx, db, a, b, key)
	})
}

func waitForPostgresLock(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pattern string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var waiting bool
		err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
			WHERE pid<>pg_backend_pid() AND datname=current_database() AND wait_event_type='Lock' AND query LIKE $1)`, pattern).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("claim did not reach the expected PostgreSQL row lock")
		case <-ticker.C:
		}
	}
}
