// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"os"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"
)

func TestSQLiteAdmissionStoreContract(t *testing.T) {
	open := openSQLiteContractFixture(t)
	testAdmissionStoreContract(t, open)
}

func TestPostgresAdmissionStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_ADMISSION_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_ADMISSION_DSN to a fresh PostgreSQL execution fixture")
	}
	first, err := OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	testAdmissionStoreContract(t, func() (*Store, error) {
		if first != nil {
			store := first
			first = nil
			return store, nil
		}
		db, err := executionstorage.ConnectPostgres(t.Context(), dsn)
		if err != nil {
			return nil, err
		}
		adapter, err := postgresExecutionGorm(db)
		if err != nil {
			db.Close()
			return nil, err
		}
		return newStore(adapter), nil
	})
}

func TestMySQLAdmissionStoreContract(t *testing.T) {
	open := openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_MYSQL_ADMISSION_DSN")
	testAdmissionStoreContract(t, open)
}

func testAdmissionStoreContract(t *testing.T, open func() (*Store, error)) {
	t.Helper()
	var stores [2]*Store
	for i := range stores {
		store, err := open()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(store.Close)
		stores[i] = store
	}
	if err := stores[0].SetPlatformRunnerRunLimit(1, 0); err != nil {
		t.Fatal(err)
	}
	const occupiedID = "contract-occupied"
	if err := stores[0].PutRun(contractAdmissionRun(occupiedID, "project-a")); err != nil {
		t.Fatal(err)
	}
	const firstID, secondID = "contract-queued-first", "contract-queued-second"
	if err := stores[1].PutRun(contractAdmissionRun(firstID, "project-b")); err != nil {
		t.Fatal(err)
	}
	if err := stores[0].PutRun(contractAdmissionRun(secondID, "project-c")); err != nil {
		t.Fatal(err)
	}
	contractAdmissionState(t, stores[0], firstID, "queued")
	contractAdmissionState(t, stores[1], secondID, "queued")
	var reader runstore.Admission = stores[1].RunsRepo
	loads, err := reader.LoadSnapshots(nil)
	if err != nil || loads[runstore.PlatformAdmissionBucketKey] != (domain.RunnerLoad{RunningRuns: 1, OccupiedRuns: 1, QueuedRuns: 2}) {
		t.Fatalf("different connection saw incorrect queue counts: %v (%v)", loads, err)
	}
	running := contractAdmissionState(t, stores[1], occupiedID, "running")
	running.Status = "succeeded"
	if err := stores[1].PutRun(running); err != nil {
		t.Fatal(err)
	}
	type result struct {
		promoted []string
		err      error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, store := range stores {
		go func(admission runstore.Admission) {
			<-start
			ids, err := admission.PromoteQueuedRunsWithAuto(nil)
			results <- result{ids, err}
		}(store.RunsRepo)
	}
	close(start)
	var promoted []string
	for range stores {
		res := <-results
		if res.err != nil {
			t.Fatal(res.err)
		}
		promoted = append(promoted, res.promoted...)
	}
	if len(promoted) != 1 || promoted[0] != firstID {
		t.Fatalf("two independent passes must promote only the FIFO head: %v", promoted)
	}
	contractAdmissionState(t, stores[1], secondID, "queued")
	candidates, err := stores[0].RunsForRecovery()
	if err != nil || len(candidates) != 1 || candidates[0].ID != firstID || len(candidates[0].Nodes) != 0 || len(candidates[0].Artifacts) != 0 {
		t.Fatalf("recovery should read live headers only: %+v (%v)", candidates, err)
	}
	t.Run("owned_runner_run_limit", func(t *testing.T) {
		testOwnedRunnerRunLimit(t, stores[0], stores[1])
	})
	t.Run("owned_runner_runtime_preferences", func(t *testing.T) {
		testOwnedRunnerRuntimePreferences(t, stores[0], stores[1])
	})
}

func testOwnedRunnerRuntimePreferences(t *testing.T, reader, writer *Store) {
	t.Helper()
	const id, owner, foreign = "contract-owned-runtime-preferences", 703, 704
	initial := domain.RunnerRuntime{Provider: "codex", Status: domain.RuntimeStatusOnline, AuthMode: domain.RuntimeAuthLocal}
	if err := reader.RegisterRunner(domain.Runner{ID: id, OwnerUserID: owner, Runtimes: []domain.RunnerRuntime{initial}}, false); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	preference := runnerstore.RuntimePreference{Provider: "codex", Status: domain.RuntimeStatusDisabled, AuthMode: domain.RuntimeAuthPersonal}
	if _, err := writer.SetOwnedRunnerRuntimePreference(t.Context(), id, foreign, preference, now); !errors.Is(err, runnerstore.ErrShareForbidden) {
		t.Fatalf("foreign owner Runtime preference update: %v", err)
	}
	invalid := preference
	invalid.AuthMode = "invalid"
	if _, err := writer.SetOwnedRunnerRuntimePreference(t.Context(), id, owner, invalid, now); !errors.Is(err, runnerstore.ErrInvalidRuntimePreference) {
		t.Fatalf("invalid combined Runtime preference update: %v", err)
	}
	before, found := reader.Runner(id)
	if !found || len(before.Runtimes) != 1 || before.Runtimes[0].Status != initial.Status ||
		before.Runtimes[0].AuthMode != initial.AuthMode {
		t.Fatalf("a rejected update changed the Runner: %+v", before)
	}
	reported := initial
	reported.Version = "2.0.0"
	start := make(chan struct{})
	done := make(chan error, 2)
	go func() {
		<-start
		_, err := writer.SetOwnedRunnerRuntimePreference(t.Context(), id, owner, preference, now)
		done <- err
	}()
	go func() {
		<-start
		done <- reader.RunnerHeartbeat(id, []domain.RunnerRuntime{reported}, "1.2.3", true, now, now.Add(time.Hour))
	}()
	close(start)
	for range 2 {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	after, found := reader.Runner(id)
	if !found || len(after.Runtimes) != 1 || after.Runtimes[0].Status != preference.Status ||
		after.Runtimes[0].AuthMode != preference.AuthMode || after.Runtimes[0].Version != reported.Version || !after.NativeSandboxAvailable {
		t.Fatalf("concurrent heartbeat and preferences lost a committed field: %+v", after)
	}
}

func testOwnedRunnerRunLimit(t *testing.T, reader, writer *Store) {
	t.Helper()
	const id, owner, newOwner = "contract-owned-run-limit", 701, 702
	var edit runnerstore.OwnedRunLimitWriter = writer.RunnersRepo
	runner := domain.Runner{ID: id, OwnerUserID: owner}
	if err := reader.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	assertLimit := func(wantOwner int64, wantLimit int) {
		t.Helper()
		got, found := reader.Runner(id)
		if !found || got.OwnerUserID != wantOwner || got.RunLimit != wantLimit {
			t.Fatalf("Runner owner=%d limit=%d found=%v, want owner=%d limit=%d", got.OwnerUserID, got.RunLimit, found, wantOwner, wantLimit)
		}
	}
	assertLimit(owner, domain.DefaultRunnerRunLimit)
	if err := edit.SetOwnedRunnerRunLimit(t.Context(), "contract-missing-runner", owner, 2); !errors.Is(err, runnerstore.ErrNotFound) {
		t.Fatalf("missing Runner: %v", err)
	}
	if err := edit.SetOwnedRunnerRunLimit(t.Context(), id, 0, 2); !errors.Is(err, runnerstore.ErrShareForbidden) {
		t.Fatalf("missing actor: %v", err)
	}
	if err := edit.SetOwnedRunnerRunLimit(t.Context(), id, owner, -1); err == nil {
		t.Fatal("negative run limit accepted")
	}
	assertLimit(owner, domain.DefaultRunnerRunLimit)
	for _, limit := range []int{3, 3, 0} {
		if err := edit.SetOwnedRunnerRunLimit(t.Context(), id, owner, limit); err != nil {
			t.Fatal(err)
		}
		assertLimit(owner, limit)
	}
	var row runnerRow
	if err := reader.DB.Select("run_limit").Where("id = ?", id).Take(&row).Error; err != nil || row.RunLimit != nil {
		t.Fatalf("unlimited run limit must retain the legacy NULL encoding: %v", err)
	}

	// Simulate a registration replacement after the old owner read the Runner.
	if err := reader.DeregisterRunner(id, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	runner.OwnerUserID = newOwner
	if err := reader.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	if err := edit.SetOwnedRunnerRunLimit(t.Context(), id, owner, 1); !errors.Is(err, runnerstore.ErrShareForbidden) {
		t.Fatalf("stale owner changed the replacement Runner: %v", err)
	}
	assertLimit(newOwner, domain.DefaultRunnerRunLimit)
	if err := edit.SetOwnedRunnerRunLimit(t.Context(), id, newOwner, 1); err != nil {
		t.Fatal(err)
	}
	assertLimit(newOwner, 1)
}

func contractAdmissionState(t *testing.T, store *Store, id, status string) domain.Run {
	t.Helper()
	run, ok := store.RunState(id)
	if !ok || run.Status != status {
		t.Fatalf("run %q: found=%v status=%q, want %q", id, ok, run.Status, status)
	}
	return run
}

func contractAdmissionRun(id, project string) domain.Run {
	return domain.Run{ID: id, Status: "running", CreatedAt: time.Now().UTC(),
		ExecutionContext: domain.TelemetryContext{ProjectID: project},
		Nodes:            map[string]*domain.NodeRun{"task": {NodeID: "task", Status: "pending"}},
	}
}
