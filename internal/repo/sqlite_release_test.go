// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func TestSQLiteReleaseSchemaLifecycle(t *testing.T) {
	const releaseVersion = 4
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "execution #1?.sqlite")
	before, err := executionstorage.AuditSQLite(ctx, path)
	if err != nil || before.Version != 0 || before.TargetVersion != releaseVersion || len(before.Pending) != releaseVersion ||
		before.Pending[3].Filename != "004_run_failure_acknowledgements.sql" {
		t.Fatalf("unexpected empty audit: %+v (%v)", before, err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("audit created or stat failed for database: %v", err)
	}
	if s, err := OpenSQLite(ctx, path); err == nil {
		s.Close()
		t.Fatal("execution store opened before its database was initialized")
	}

	start := make(chan struct{})
	results := make(chan executionstorage.Audit, 2)
	var group sync.WaitGroup
	for range 2 {
		group.Go(func() {
			<-start
			audit, err := executionstorage.MigrateSQLite(ctx, path)
			if err != nil {
				t.Error(err)
			}
			results <- audit
		})
	}
	close(start)
	group.Wait()
	a, b := <-results, <-results
	if a.Version != before.TargetVersion || b.Version != a.Version || len(a.History) != a.Version ||
		len(b.History) != b.Version || a.History[0].BatchID == "" || a.History[0] != b.History[0] {
		t.Fatalf("concurrent setup rewrote or lost the ledger: %+v, %+v", a, b)
	}
	store, err := OpenSQLite(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	for _, model := range allModels() {
		migrator := store.DB.Migrator()
		if !migrator.HasTable(model) {
			t.Errorf("release schema is missing %T", model)
		}
	}
	if err := store.PutProject(domain.Project{ID: "desktop", Name: "Desktop"}); err != nil {
		store.Close()
		t.Fatal(err)
	}
	store.Close()

	reopened, err := OpenSQLite(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if project, ok := reopened.Project("desktop"); !ok || project.Name != "Desktop" {
		t.Errorf("project was lost on restart: %+v", project)
	}
	if err := reopened.DB.Exec("UPDATE mantis_execution_schema_history SET sha256 = 'changed' WHERE version = 1").Error; err != nil {
		t.Error(err)
	}
	reopened.Close()
	if _, err := executionstorage.AuditSQLite(ctx, path); err == nil {
		t.Fatal("audit accepted a modified migration checksum")
	}
	if corrupt, err := OpenSQLite(ctx, path); err == nil {
		corrupt.Close()
		t.Fatal("execution store opened with a modified migration checksum")
	}

	future := filepath.Join(t.TempDir(), "future.sqlite")
	if _, err := executionstorage.MigrateSQLite(ctx, future); err != nil {
		t.Fatal(err)
	}
	futureStore, err := OpenSQLite(ctx, future)
	if err != nil {
		t.Fatal(err)
	}
	err = futureStore.DB.Exec("PRAGMA user_version = 9999").Error
	futureStore.Close()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executionstorage.AuditSQLite(ctx, future); err == nil {
		t.Fatal("audit accepted an unknown future schema version")
	}
	if _, err := executionstorage.MigrateSQLite(ctx, future); err == nil {
		t.Fatal("upgrade accepted an unknown future schema version")
	}
}

func TestSQLiteReleaseRejectsMissingDispatchAttemptLedger(t *testing.T) {
	for _, test := range []struct{ name, statement, failure string }{
		{"table", "DROP TABLE issue_dispatch_attempts", "issue_dispatch_attempts"},
		{"index", "DROP INDEX idx_issue_dispatch_attempts_issue_sequence", "index idx_issue_dispatch_attempts_issue_sequence"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, path := t.Context(), filepath.Join(t.TempDir(), "execution.sqlite")
			if _, err := executionstorage.MigrateSQLite(ctx, path); err != nil {
				t.Fatal(err)
			}
			store, err := OpenSQLite(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
			err = store.DB.Exec(test.statement).Error
			store.Close()
			if err != nil {
				t.Fatal(err)
			}
			corrupt, err := OpenSQLite(ctx, path)
			if corrupt != nil {
				corrupt.Close()
			}
			if err == nil || !strings.Contains(err.Error(), test.failure) {
				t.Fatalf("expected startup refusal for missing %s, got %v", test.failure, err)
			}
		})
	}
}
