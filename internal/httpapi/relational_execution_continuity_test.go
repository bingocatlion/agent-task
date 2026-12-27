// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
	"github.com/go-sql-driver/mysql"
)

// The first API writes a keyed execution before either replacement pool opens.
// On MySQL this crosses the legacy Open -> installer upgrade -> audited runtime boundary.
func TestRelationalExecutionContinuity(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "relational-execution-continuity-test")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Run("SQLite", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "execution.sqlite")
		_, err := executionstorage.MigrateSQLite(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		open := func() (*repo.Store, error) { return repo.OpenSQLite(t.Context(), path) }
		exerciseExecutionContinuity(t, open, open, nil)
	})
	t.Run("Postgres", func(t *testing.T) {
		dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_CONTINUITY_DSN")
		if dsn == "" {
			t.Skip("requires a migrated empty PostgreSQL fixture with a runtime role")
		}
		u, err := url.Parse(dsn)
		if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Hostname() != "127.0.0.1" || !strings.HasPrefix(u.Path, "/mantis_test_") || u.Query().Get("sslmode") != "verify-full" {
			t.Fatal("requires loopback mantis_test_* PostgreSQL with verified TLS")
		}
		open := func() (*repo.Store, error) { return repo.OpenPostgresExecution(t.Context(), dsn) }
		exerciseExecutionContinuity(t, open, open, nil)
	})
	t.Run("MySQL", func(t *testing.T) {
		dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_CONTINUITY_DSN")
		if dsn == "" {
			t.Skip("requires an empty MySQL database with installer privileges")
		}
		cfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			t.Fatal("invalid MySQL fixture")
		}
		host, _, err := net.SplitHostPort(cfg.Addr)
		if err != nil || cfg.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(cfg.DBName, "mantis_test_") {
			t.Fatal("requires a loopback mantis_test_* MySQL fixture")
		}
		db, err := executionstorage.ConnectMySQL(t.Context(), dsn, true)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var tables int
		if err := db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()").Scan(&tables); err != nil || tables != 0 {
			t.Fatalf("MySQL fixture must be empty: tables=%d err=%v", tables, err)
		}
		exerciseExecutionContinuity(t, func() (*repo.Store, error) { return repo.Open(dsn) }, func() (*repo.Store, error) { return repo.OpenMySQLExecution(t.Context(), dsn) }, func() {
			audit, err := executionstorage.ApplyMySQL(t.Context(), db, false, repo.PrepareMySQLExecution)
			if err != nil || audit.Version != audit.TargetVersion {
				t.Fatalf("upgrade %d/%d: %v", audit.Version, audit.TargetVersion, err)
			}
		})
	})
}

func exerciseExecutionContinuity(t *testing.T, original, reopen func() (*repo.Store, error), upgrade func()) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	connect := func(open func() (*repo.Store, error)) *repo.Store {
		t.Helper()
		s, err := open()
		must(err)
		t.Cleanup(s.Close)
		return s
	}
	api := func(s *repo.Store, name string) http.Handler {
		e := engine.New(s, runtime.NewManager(t.TempDir()))
		e.ConfigureExecution(name, name, time.Minute, false)
		return New(s, e, tracker.NewService(), "", "")
	}
	s := connect(original)
	for _, table := range []string{"users", "projects", "workflows", "runs", "runners", "runner_tasks"} {
		var n int64
		must(s.DB.Table(table).Count(&n).Error)
		if n != 0 {
			t.Fatalf("fixture must have no %s", table)
		}
	}
	user := func(staff int, login string) domain.User {
		must(s.PutUser(domain.User{StaffID: staff, LoginName: login}))
		u, ok := s.UserByLoginName(login)
		if !ok {
			t.Fatal("missing identity", login)
		}
		return u
	}
	owner, reviewer, outsider := user(601, "contract-owner"), user(602, "contract-reviewer"), user(603, "contract-outsider")
	must(s.PutProject(domain.Project{ID: "platform", Key: "CONT", Name: "Continuity", OwnerID: owner.ID, Members: []domain.ProjectMember{{UserID: owner.ID, Role: domain.ProjectRoleMaintainer}, {UserID: reviewer.ID, Role: domain.ProjectRoleMaintainer}}}))
	must(s.PutSandbox(domain.SandboxProfile{ID: repo.TestNativeSandboxID, Name: "Native fixture", ProjectID: "platform", Shared: true, Driver: domain.SandboxDriverNative}))
	must(s.PutRunner(domain.Runner{ID: "dispatch-runner", OwnerUserID: owner.ID, Status: domain.RunnerStatusOnline, RunnerVersion: "99.0.0", NativeSandboxAvailable: true, OS: "darwin"}))

	must(s.PutWorkflow(domain.WorkflowDefinition{ID: "dispatch-flow", Name: "Continuity", ProjectID: "platform", SandboxProfileID: repo.TestNativeSandboxID, Nodes: []domain.WorkflowNode{{ID: "proof", Name: "Proof", Type: "script", ScriptLanguage: "shell", Script: "printf proof", MaxAttempts: 1}}}))
	request := func(h http.Handler, u domain.User, method, path, body string, status int) string {
		t.Helper()
		rec := doJSONAsUser(t, h, u, method, path, body)
		if rec.Code != status {
			t.Fatalf("%s %s as %s returned %d, want %d: %s", method, path, u.LoginName, rec.Code, status, rec.Body.String())
		}
		return rec.Body.String()
	}
	before := api(s, "original")
	const share = "/api/runners/dispatch-runner/shared-projects"
	request(before, owner, http.MethodPut, share, `{"projectIds":["platform"]}`, http.StatusOK)
	request(before, reviewer, http.MethodPut, share, `{"projectIds":[]}`, http.StatusForbidden)
	checkGrant := func(db *repo.Store) {
		t.Helper()
		runner, ok := db.Runner("dispatch-runner")
		if !ok || !reflect.DeepEqual(runner.SharedProjectIDs, []string{"platform"}) || !db.CanUseRunner(runner, "platform", reviewer.ID) || db.CanUseRunner(runner, "platform", outsider.ID) {
			t.Fatal("runner grant must be usable only by writable project members")
		}
	}
	checkGrant(s)
	var created domain.Run
	must(json.Unmarshal([]byte(request(before, owner, http.MethodPost, "/api/runs", dispatchTestPayload, 201)), &created))
	if created.ID == "" || created.WorkflowID != "dispatch-flow" {
		t.Fatalf("invalid dispatch %+v", created)
	}
	const lookup = "/api/runs/by-dispatch-key/d_concurrent?projectId=platform"
	detail := "/api/runs/" + created.ID
	baseline := func(h http.Handler, db *repo.Store) []string {
		state, ok := db.RunState(created.ID)
		if !ok {
			t.Fatal("missing dispatched run")
		}
		raw, err := json.Marshal(state)
		must(err)
		// Both GETs compute live elapsed time at response generation. Verify
		// that projection against the persisted events at the reported instant,
		// then compare all remaining fields, including dispatchSettled.
		stable := func(path string) string {
			var fields map[string]json.RawMessage
			must(json.Unmarshal([]byte(request(h, owner, http.MethodGet, path, "", 200)), &fields))
			var timing domain.RunTiming
			must(json.Unmarshal(fields["timing"], &timing))
			if timing.AsOf.IsZero() || timing != domain.ComputeRunTiming(state, state.Events, timing.AsOf) {
				t.Fatalf("invalid live timing for %s: %+v", path, timing)
			}
			delete(fields, "timing")
			body, err := json.Marshal(fields)
			must(err)
			return string(body)
		}
		return []string{stable(detail), stable(lookup), request(h, outsider, http.MethodGet, lookup, "", 403), string(raw)}
	}
	want := baseline(before, s)
	s.Close()
	if upgrade != nil {
		upgrade()
	}
	a, b := connect(reopen), connect(reopen)
	first, second := api(a, "api-a"), api(b, "api-b")
	checkGrant(b)
	request(first, owner, http.MethodPut, share, `{"projectIds":["platform"]}`, http.StatusOK)
	checkGrant(b)
	if got := baseline(first, a); !reflect.DeepEqual(got, want) {
		t.Fatalf("API or durable state changed on reopen: got %q want %q", got, want)
	}
	var replay domain.Run
	must(json.Unmarshal([]byte(request(second, owner, http.MethodPost, "/api/runs", dispatchTestPayload, 201)), &replay))
	if replay.ID != created.ID {
		t.Fatalf("replayed %s, expected %s", replay.ID, created.ID)
	}
	conflict := request(second, owner, http.MethodPost, "/api/runs", strings.Replace(dispatchTestPayload, "fixed fixture", "changed input", 1), 409)
	if !strings.Contains(conflict, `"code":"dispatch_conflict"`) {
		t.Fatal(conflict)
	}
	if got := baseline(second, b); !reflect.DeepEqual(got, want) {
		t.Fatal("replay or conflict mutated the saved execution")
	}
	runs, err := a.RunSummariesFor(domain.AnalyticsFilter{ProjectID: "platform"}, "")
	must(err)
	if len(runs) != 1 || runs[0].ID != created.ID {
		t.Fatalf("unexpected runs %+v", runs)
	}
	exerciseExecutionHandover(t, a.RunsRepo, b.RunsRepo, created.ID)
	exerciseTaskHandover(t, a.RunnersRepo, b.RunnersRepo, created.ID)
	pending, ok := a.RunState(created.ID)
	if !ok || pending.Nodes["proof"] == nil {
		t.Fatal("missing pending node")
	}
	decide := func(h http.Handler, u domain.User, attempt string) int {
		rec := doJSONAsUser(t, h, u, http.MethodPost, detail+"/approve", `{"nodeId":"proof","expected":{"status":"waiting_approval","attempt":`+attempt+`,"reworkCount":1}}`)
		return rec.Code
	}
	if status := decide(first, owner, "1"); status != 409 {
		t.Fatalf("stale approval returned %d", status)
	}
	type result struct {
		u      domain.User
		status int
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	for h, u := range map[http.Handler]domain.User{first: owner, second: reviewer} {
		go func() { <-start; results <- result{u, decide(h, u, "2")} }()
	}
	close(start)
	winner, loser := <-results, <-results
	if loser.status == 200 {
		winner, loser = loser, winner
	}
	if winner.status != 200 || loser.status != 409 {
		t.Fatalf("concurrent approvals returned %d, %d", winner.status, loser.status)
	}
	if err := b.PutRunAtRevision(pending, pending.Revision); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("stale decision write: %v", err)
	}
	committed, ok := connect(reopen).RunState(created.ID)
	approval := domain.NodeApproval{UserID: winner.u.ID, Login: winner.u.LoginName, Attempt: 2, ReworkCount: 1}
	node := committed.Nodes["proof"]
	if !ok || committed.Revision != pending.Revision+1 || node == nil || node.Status != "succeeded" || node.Approval == nil || *node.Approval != approval {
		t.Fatalf("wrong durable approval: node=%+v revision=%d, expected %+v at %d", node, committed.Revision, approval, pending.Revision+1)
	}
	t.Run("SelectedReplay", func(t *testing.T) {
		exerciseEvolutionReplayPlanAndMonitor(t, b)
	})
	t.Run("SelectedRuleReplayScope", func(t *testing.T) {
		exerciseEvolutionRuleReplayRuntimeScope(t, b)
	})
}

func exerciseExecutionHandover(t *testing.T, a, b runstore.Lifecycle, id string) {
	t.Helper()
	initial, ok := a.RunState(id)
	if !ok {
		t.Fatal("missing execution")
	}
	if err := a.TryAcquireRunLease(id, "worker-a", initial.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	stale, ok := a.RunState(id)
	if !ok || stale.OwnerInstanceID != "worker-a" {
		t.Fatal("worker-a did not acquire the run")
	}
	if err := a.ReleaseRunLease(id, "worker-a", stale.Generation); err != nil {
		t.Fatal(err)
	}
	if err := b.TryAcquireRunLease(id, "worker-b", stale.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := a.RenewRunLease(id, "worker-a", stale.Generation, time.Minute); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("stale renewal: %v", err)
	}
	stale.Status = "failed"
	if err := a.PutRun(stale); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("stale worker write: %v", err)
	}
	current, ok := b.RunState(id)
	if !ok || current.Generation != stale.Generation+1 || current.OwnerInstanceID != "worker-b" || current.Status != initial.Status || current.Nodes["proof"] == nil {
		t.Fatalf("unexpected worker state: %+v", current)
	}
	current.Status = "waiting"
	node := current.Nodes["proof"]
	node.Status, node.Attempt, node.ReworkCount = "waiting_approval", 2, 1
	if err := b.PutRunAtRevision(current, current.Revision); err != nil {
		t.Fatal(err)
	}
	if err := b.ReleaseRunLease(id, "worker-b", current.Generation); err != nil {
		t.Fatal(err)
	}
}

func exerciseTaskHandover(t *testing.T, a, b runnertaskstore.Store, id string) {
	t.Helper()
	const runner = "dispatch-runner"
	task := domain.RunnerTask{ID: "continuity-task", RunID: id, NodeID: "proof", RunnerID: runner, Provider: "codex", MaxAttempts: 2}
	if err := a.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	claim := func(q runnertaskstore.Store, attempt int) {
		t.Helper()
		got, ok, err := q.ClaimRunnerTask(runner, []string{task.Provider}, now, time.Minute, true)
		if err != nil || !ok || got.ID != task.ID || got.Attempt != attempt {
			t.Fatalf("claim %d: %+v %v", attempt, got, err)
		}
	}
	claim(a, 1)
	now = now.Add(2 * time.Minute)
	if expired, err := b.ExpireRunnerTasks(now); err != nil || len(expired) != 1 || expired[0].ID != task.ID {
		t.Fatalf("expired tasks: %+v %v", expired, err)
	}
	claim(b, 2)
	complete := func(q runnertaskstore.Store, attempt int, result string) error {
		exit := 0
		return q.CompleteRunnerTask(task.ID, runner, attempt, domain.RunnerTaskSuccess, &exit, result, "", nil, nil, now)
	}
	if err := complete(a, 1, "stale"); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("stale attempt: %v", err)
	}
	if err := complete(b, 2, "accepted"); err != nil {
		t.Fatal(err)
	}
	if got, ok := a.RunnerTask(task.ID); !ok || got.Attempt != 2 || got.Result != "accepted" || got.RunID != id || got.Status != domain.RunnerTaskSuccess {
		t.Fatalf("completed task: %+v", got)
	}
}
