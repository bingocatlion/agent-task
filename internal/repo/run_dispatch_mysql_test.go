// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"errors"
	"net"
	"os"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	mysqldriver "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestMySQLMantisDispatchMigrationPreservesExistingRun(t *testing.T) {
	dsn := os.Getenv("MANTIS_MYSQL_MIGRATION_TEST_DSN")
	if dsn == "" {
		t.Skip("requires an empty, disposable local MySQL database")
	}
	config, err := mysqldriver.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	host, _, err := net.SplitHostPort(config.Addr)
	ip := net.ParseIP(host)
	if err != nil || config.Net != "tcp" || ip == nil || !ip.IsLoopback() || !strings.HasPrefix(config.DBName, "mantis_migration_test_") {
		t.Fatal("requires a loopback MySQL DSN and a mantis_migration_test_ database")
	}
	config.ParseTime = true
	db, err := gorm.Open(mysql.Open(config.FormatDSN()), &gorm.Config{
		TranslateError: true,
		Logger:         logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatal(err)
	}
	store := newStore(db)
	t.Cleanup(store.Close)
	tables, err := db.Migrator().GetTables()
	if err != nil || len(tables) != 0 {
		t.Fatalf("database must start empty, found %d tables: %v", len(tables), err)
	}
	var previousModels []any
	for _, model := range allModels() {
		if _, dispatch := model.(runDispatchRow); !dispatch {
			previousModels = append(previousModels, model)
		}
	}
	if err := db.AutoMigrate(previousModels...); err != nil {
		t.Fatal(err)
	}
	if db.Migrator().HasTable(&runDispatchRow{}) {
		t.Fatal("dispatch table already exists in the previous schema")
	}
	old := domain.Run{ID: "run-before-050", WorkflowID: "existing-flow", Status: "succeeded", Input: "existing input"}
	if err := store.PutRun(old); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.Run(old.ID); !ok {
		t.Fatal("old platform fixture did not persist the pre-upgrade run")
	}
	script, err := os.ReadFile("../../migrations/050_mantis_run_dispatch_keys.sql")
	if err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= 2; attempt++ {
		if err := db.Exec(string(script)).Error; err != nil {
			t.Fatalf("applying migration 050, attempt %d: %v", attempt, err)
		}
	}
	upgraded, err := Open(config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(upgraded.Close)
	if got, err := upgraded.RunWithNodes(old.ID); err != nil || got.Input != old.Input || got.Status != old.Status || got.WorkflowID != old.WorkflowID {
		t.Fatalf("old run after migration 050: %+v (%v)", got, err)
	}
	if _, err := upgraded.RunForDispatch("project", "d_existing", ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("migration must leave old runs unkeyed, got %v", err)
	}
	dispatch := runstore.Dispatch{ProjectID: "project", DispatchKey: "d_new", Fingerprint: strings.Repeat("a", 64)}
	newRun := domain.Run{ID: "run-after-050", WorkflowID: old.WorkflowID, Status: "queued", Input: "new input"}
	if run, created, err := upgraded.CreateDispatchedRun(newRun, dispatch); err != nil || !created || run.ID != newRun.ID {
		t.Fatalf("insert keyed run: id=%s created=%v error=%v", run.ID, created, err)
	}
	replay := newRun
	replay.ID = "run-duplicate-050"
	if run, created, err := upgraded.CreateDispatchedRun(replay, dispatch); err != nil || created || run.ID != newRun.ID {
		t.Fatalf("replay keyed run: id=%s created=%v error=%v", run.ID, created, err)
	}
	if _, ok := upgraded.Run(replay.ID); ok {
		t.Fatal("duplicate dispatch left a second run behind")
	}
	if run, err := upgraded.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, ""); err != nil || run.ID != newRun.ID {
		t.Fatalf("resolve migrated key: id=%s error=%v", run.ID, err)
	}
}
