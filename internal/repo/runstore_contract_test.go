// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"

	"github.com/go-sql-driver/mysql"
)

func TestSQLiteRunStoreContract(t *testing.T) {
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	store, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testRunStoreContract(t, store.RunsRepo)
	t.Run("instance registry", func(t *testing.T) { testEngineInstanceRegistry(t, store) })
}

func TestPostgresRunStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_RUNSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_RUNSTORE_DSN to a fresh PostgreSQL execution fixture")
	}
	store, err := OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testRunStoreContract(t, store.RunsRepo)
	t.Run("instance registry", func(t *testing.T) { testEngineInstanceRegistry(t, store) })
}

func TestMySQLRunStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_RUNSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_RUNSTORE_DSN to a fresh MySQL execution fixture")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL fixture configuration")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || config.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("MySQL run store fixture requires a fresh mantis_test_* database on 127.0.0.1")
	}
	store, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	var count int64
	if err := store.DB.Model(&runRow{}).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("MySQL run store fixture must be empty: rows=%d error=%v", count, err)
	}
	if err := store.DB.Model(&runDispatchRow{}).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("MySQL dispatch registry must be empty: rows=%d error=%v", count, err)
	}
	testRunStoreContract(t, store.RunsRepo)
	t.Run("instance registry", func(t *testing.T) { testEngineInstanceRegistry(t, store) })
}

func testRunStoreContract(t *testing.T, adapter interface {
	runstore.DispatchRegistry
	runstore.Lifecycle
	runstore.Workspaces
}) {
	t.Helper()

	t.Run("atomic dispatch", func(t *testing.T) {
		dispatch := runstore.Dispatch{ProjectID: "project", DispatchKey: "shared", Fingerprint: strings.Repeat("a", 64)}
		start := make(chan struct{})
		type result struct {
			id      string
			created bool
			err     error
		}
		results := make(chan result, 2)
		create := func(id string) {
			<-start
			run, created, err := adapter.CreateDispatchedRun(domain.Run{ID: id, Status: "waiting"}, dispatch)
			results <- result{id: run.ID, created: created, err: err}
		}
		go create("run-dispatch-a")
		go create("run-dispatch-b")
		close(start)
		a, b := <-results, <-results
		if a.err != nil || b.err != nil || a.id == "" || a.id != b.id || a.created == b.created {
			t.Fatalf("idempotent dispatch results: %+v %+v", a, b)
		}
		other := "run-dispatch-b"
		if a.id == other {
			other = "run-dispatch-a"
		}
		if _, found := adapter.RunState(other); found {
			t.Fatal("the losing dispatch left a second run")
		}
		if _, err := adapter.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, strings.Repeat("b", 64)); !errors.Is(err, runstore.ErrRunDispatchConflict) {
			t.Fatalf("mismatched input returned %v", err)
		}
		if _, err := adapter.RunForDispatch("another-project", dispatch.DispatchKey, ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			t.Fatalf("project-scoped lookup returned %v", err)
		}
		if run, err := adapter.SealRunDispatch(dispatch.ProjectID, dispatch.DispatchKey); err != nil || run.ID != a.id {
			t.Fatalf("sealing a committed key returned %s: %v", run.ID, err)
		}
		if err := adapter.RequireRunRestartable(a.id); !errors.Is(err, runstore.ErrRunDispatchClosed) {
			t.Fatalf("Hub run restart returned %v", err)
		}
		dispatch.DispatchKey = "invalid-new-association"
		if _, _, err := adapter.CreateDispatchedRun(domain.Run{ID: a.id, Status: "waiting"}, dispatch); err == nil {
			t.Fatal("an already claimed run ID was accepted")
		}
		if _, err := adapter.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			t.Fatal("a failed run insert left a key behind")
		}
	})

	t.Run("sealed dispatch", func(t *testing.T) {
		message := runstore.Dispatch{ProjectID: "project", DispatchKey: "sealed", Fingerprint: strings.Repeat("c", 64)}
		if _, err := adapter.SealRunDispatch(message.ProjectID, message.DispatchKey); !errors.Is(err, runstore.ErrRunDispatchSealed) {
			t.Fatalf("seal returned %v", err)
		}
		const id = "run-sealed-fixture"
		if _, created, err := adapter.CreateDispatchedRun(domain.Run{ID: id, Status: "waiting"}, message); created || !errors.Is(err, runstore.ErrRunDispatchSealed) {
			t.Fatalf("create behind a seal: created=%v error=%v", created, err)
		}
		if _, exists := adapter.RunState(id); exists {
			t.Fatal("a new run was written behind a sealed key")
		}
	})

	t.Run("seal races with creation", func(t *testing.T) {
		message := runstore.Dispatch{ProjectID: "project", DispatchKey: "race", Fingerprint: strings.Repeat("d", 64)}
		const id = "run-races-seal"
		type result struct {
			runID   string
			created bool
			err     error
		}
		start := make(chan struct{})
		create, seal := make(chan result, 1), make(chan result, 1)
		go func() {
			<-start
			run, created, err := adapter.CreateDispatchedRun(domain.Run{ID: id, Status: "waiting"}, message)
			create <- result{runID: run.ID, created: created, err: err}
		}()
		go func() {
			<-start
			run, err := adapter.SealRunDispatch(message.ProjectID, message.DispatchKey)
			seal <- result{runID: run.ID, err: err}
		}()
		close(start)
		first, second := <-create, <-seal
		stored, err := adapter.RunForDispatch(message.ProjectID, message.DispatchKey, message.Fingerprint)
		if first.created {
			if first.err != nil || second.err != nil || err != nil || first.runID != id || second.runID != id || stored.ID != id {
				t.Fatalf("creation won but callers disagree: create=%+v seal=%+v lookup=%s (%v)", first, second, stored.ID, err)
			}
			return
		}
		if !errors.Is(first.err, runstore.ErrRunDispatchSealed) || !errors.Is(second.err, runstore.ErrRunDispatchSealed) || !errors.Is(err, runstore.ErrRunDispatchSealed) {
			t.Fatalf("seal won but callers disagree: create=%+v seal=%+v lookup=%s (%v)", first, second, stored.ID, err)
		}
		if _, exists := adapter.RunState(id); exists {
			t.Fatal("the losing creation left a run")
		}
	})

	t.Run("lease handover", func(t *testing.T) {
		run := domain.Run{ID: "run-taken-over", Status: "waiting", Generation: 1,
			OwnerInstanceID: "old", LeaseUntil: time.Now().UTC().Add(-time.Minute)}
		if err := adapter.PutRun(run); err != nil {
			t.Fatal(err)
		}
		stale, ok := adapter.RunState(run.ID)
		if !ok {
			t.Fatal("run missing")
		}
		if err := adapter.TryAcquireRunLease(run.ID, "new", stale.Generation, time.Minute); err != nil {
			t.Fatal(err)
		}
		if err := adapter.TryAcquireRunLease(run.ID, "third", 2, time.Minute); !errors.Is(err, runstore.ErrRunLeaseHeld) {
			t.Fatalf("third owner returned %v", err)
		}
		if err := adapter.RenewRunLease(run.ID, "old", stale.Generation, time.Minute); !errors.Is(err, runstore.ErrRunLeaseLost) {
			t.Fatalf("old lease renewal returned %v", err)
		}
		stale.Status = "failed"
		if err := adapter.PutRun(stale); !errors.Is(err, runstore.ErrRunLeaseLost) {
			t.Fatalf("old owner write returned %v", err)
		}
		current, ok := adapter.RunState(run.ID)
		if !ok || current.Status != "waiting" || current.OwnerInstanceID != "new" || current.Generation != 2 {
			t.Fatalf("invalid state after takeover: %+v", current)
		}
	})

	t.Run("expired leases cannot renew or change workspace placement", func(t *testing.T) {
		const id = "expired-placement"
		run := domain.Run{ID: id, Status: "running", OwnerInstanceID: "worker-a", Generation: 3,
			LeaseUntil: time.Now().UTC().Add(-time.Minute), WorkspaceHost: "host-a", WorkspaceRoot: "/before",
			WorkspaceCleanedAt: time.Now().UTC().Add(-2 * time.Minute)}
		if err := adapter.PutRun(run); err != nil {
			t.Fatal(err)
		}
		if err := adapter.RenewRunLease(id, "worker-a", 3, time.Minute); !errors.Is(err, runstore.ErrRunLeaseLost) {
			t.Fatalf("an expired worker renewed its generation: %v", err)
		}
		if _, err := adapter.BindRunWorkspace(id, "worker-a", 3, "host-a", "/before"); !errors.Is(err, runstore.ErrRunLeaseLost) {
			t.Fatalf("an expired worker validated its binding: %v", err)
		}
		if err := adapter.RebindRunWorkspace(id, "worker-a", 3, "host-a", "/stale"); !errors.Is(err, runstore.ErrRunLeaseLost) {
			t.Fatalf("an expired worker changed its binding: %v", err)
		}
		if err := adapter.ActivateRunWorkspace(id, "worker-a", 3); !errors.Is(err, runstore.ErrRunLeaseLost) {
			t.Fatalf("an expired worker cleared the cleanup marker: %v", err)
		}
		if err := adapter.TryAcquireRunLease(id, "worker-a", 3, time.Minute); err != nil {
			t.Fatal(err)
		}
		got, ok := adapter.RunState(id)
		if !ok || got.Generation != 4 || got.WorkspaceRoot != "/before" || got.WorkspaceCleanedAt.IsZero() {
			t.Fatalf("same worker must acquire a new generation without changing placement: %+v", got)
		}
		if err := adapter.RebindRunWorkspace(id, "worker-a", 3, "host-a", "/wrong"); !errors.Is(err, runstore.ErrRunLeaseLost) {
			t.Fatalf("the earlier generation remained writable: %v", err)
		}
		if err := adapter.RebindRunWorkspace(id, "worker-a", 4, "host-b", "/after"); err != nil {
			t.Fatal(err)
		}
		if err := adapter.ActivateRunWorkspace(id, "worker-a", 4); err != nil {
			t.Fatal(err)
		}
		got, ok = adapter.RunState(id)
		if !ok || got.WorkspaceRoot != "/after" || got.WorkspaceHost != "host-b" || !got.WorkspaceCleanedAt.IsZero() {
			t.Fatalf("new generation failed to rebuild its binding: %+v", got)
		}
	})

	t.Run("approval revision", func(t *testing.T) {
		const id = "run-review-contract"
		previous := domain.Run{ID: id, Status: "waiting", Nodes: map[string]*domain.NodeRun{
			"review": {NodeID: "review", Status: "waiting_approval", Attempt: 2},
		}}
		if err := adapter.PutRun(previous); err != nil {
			t.Fatal(err)
		}
		if _, err := adapter.RequestRunPause(id); err != nil {
			t.Fatal(err)
		}
		first, ok := adapter.RunState(id)
		second, exists := adapter.RunState(id)
		if !ok || !exists || first.Nodes["review"] == nil || second.Nodes["review"] == nil {
			t.Fatal("approval state is missing")
		}
		first.Nodes["review"].Status = "succeeded"
		first.PauseRequested = false
		second.Nodes["review"].Status = "failed"
		if err := adapter.PutRunAtRevision(first, first.Revision); err != nil {
			t.Fatal(err)
		}
		if err := adapter.PutRunAtRevision(second, second.Revision); !errors.Is(err, runstore.ErrRunDecisionStale) {
			t.Fatalf("stale approval returned %v", err)
		}
		current, ok := adapter.RunState(id)
		if !ok || current.Nodes["review"] == nil || current.Nodes["review"].Status != "succeeded" ||
			current.Revision != first.Revision+1 || current.PauseRequested {
			t.Fatal("the losing approval overwrote the committed decision")
		}
	})
	t.Run("pending cancellation survives pause and worker writes", func(t *testing.T) {
		const id = "run-cancel-contract"
		if err := adapter.PutRun(domain.Run{ID: id, Status: "waiting"}); err != nil {
			t.Fatal(err)
		}
		worker, ok := adapter.RunState(id)
		if !ok {
			t.Fatal("could not read worker snapshot")
		}
		if _, err := adapter.RequestRunPause(id); err != nil {
			t.Fatal(err)
		}
		cancelled, err := adapter.RequestRunCancel(id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adapter.RequestRunPause(id); !errors.Is(err, runstore.ErrRunCancelPending) {
			t.Fatalf("pause replaced a pending cancel: %v", err)
		}
		if err := adapter.PutRun(worker); err != nil {
			t.Fatal(err)
		}
		current, ok := adapter.RunState(id)
		if !ok || !current.CancelRequested || current.PauseRequested || current.Revision <= cancelled.Revision {
			t.Fatalf("stale worker snapshot rewound the control state: %+v", current)
		}
		stale := worker
		stale.Status = "running"
		if err := adapter.PutRunAtRevision(stale, stale.Revision); !errors.Is(err, runstore.ErrRunDecisionStale) {
			t.Fatalf("stale decision returned %v", err)
		}
		current.Status, current.CancelRequested = "running", false
		if err := adapter.PutRunAtRevision(current, current.Revision); !errors.Is(err, runstore.ErrRunCancelPending) {
			t.Fatalf("a decision cleared the pending cancel: %v", err)
		}
		if !adapter.RunControlRequested(id) {
			t.Fatal("worker cannot see its pending interrupt")
		}
	})

}
