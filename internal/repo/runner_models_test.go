package repo

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
)

func TestMySQLRunnerLoginCatalogSurvivesReregistration(t *testing.T) {
	dsn := os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("AGENTFLOW_TEST_MYSQL_DSN is not set")
	}
	store, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	runner := domain.Runner{ID: fmt.Sprintf("runner-models-%d", time.Now().UnixNano()), OwnerUserID: 1, Name: "Model catalog runner"}
	t.Cleanup(func() { _ = store.DeregisterRunner(runner.ID, time.Now().UTC()) })
	if err := store.PutRunner(runner); err != nil {
		t.Fatal(err)
	}
	if err := store.SetRunnerLoginModels(runner.ID, runner.OwnerUserID, "codex", []domain.CLIModel{{ID: "account-model"}}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetRunnerLoginModels(runner.ID, runner.OwnerUserID, "claude-code", []domain.CLIModel{{ID: "account-sonnet"}}); err != nil {
		t.Fatal(err)
	}
	runner.Status = domain.RunnerStatusOnline
	if err := store.PutRunner(runner); err != nil {
		t.Fatal(err)
	}
	got, _ := store.Runner(runner.ID)
	if len(got.LoginModels["codex"]) != 1 || len(got.LoginModels["claude-code"]) != 1 {
		t.Fatalf("reregistration lost a catalog: %+v", got.LoginModels)
	}
}

func TestSQLiteRunnerLoginCatalogContract(t *testing.T) {
	testRunnerLoginCatalogContract(t, openSQLiteContractFixture(t))
}

func TestMySQLRunnerLoginCatalogContract(t *testing.T) {
	testRunnerLoginCatalogContract(t, openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_MYSQL_RUNNERMODELS_DSN"))
}

func TestPostgresRunnerLoginCatalogContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_RUNNERMODELS_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_RUNNERMODELS_DSN to a fresh PostgreSQL TLS fixture")
	}
	testRunnerLoginCatalogContract(t, func() (*Store, error) {
		return OpenPostgresTest(dsn)
	})
}

func testRunnerLoginCatalogContract(t *testing.T, open func() (*Store, error)) {
	t.Helper()
	store, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const owner, stranger = 773, 774
	runner := domain.Runner{
		ID: "runner-login-catalog-contract", OwnerUserID: owner, Name: "Catalog Runner",
		Runtimes: []domain.RunnerRuntime{
			{Provider: "codex", Status: domain.RuntimeStatusOnline, AuthMode: domain.RuntimeAuthLocal},
			{Provider: "claude-code", Status: domain.RuntimeStatusOnline, AuthMode: domain.RuntimeAuthLocal},
		},
	}
	if err := store.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	write := func(actor int64, provider string, models ...string) error {
		catalog := make([]domain.CLIModel, len(models))
		for i, id := range models {
			catalog[i] = domain.CLIModel{ID: id}
		}
		_, err := store.SetOwnedRunnerLoginModels(t.Context(), runner.ID, actor, provider, catalog)
		return err
	}
	check := func(provider string, want ...string) {
		t.Helper()
		saved, found := store.Runner(runner.ID)
		if !found || saved.OwnerUserID != owner {
			t.Fatalf("Runner %s ownership was lost", runner.ID)
		}
		var got []string
		for _, model := range saved.LoginModels[provider] {
			got = append(got, model.ID)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s catalog = %v, want %v", provider, got, want)
		}
	}
	if err := write(owner, "codex", "fixture-codex"); err != nil {
		t.Fatal(err)
	}
	if err := write(owner, "claude-code", "fixture-claude"); err != nil {
		t.Fatal(err)
	}
	if err := write(stranger, "codex", "foreign-model"); !errors.Is(err, runnerstore.ErrShareForbidden) {
		t.Fatalf("foreign catalog write: %v", err)
	}
	check("codex", "fixture-codex")
	check("claude-code", "fixture-claude")
	if err := store.RegisterRunner(runner, true); err != nil {
		t.Fatal(err)
	}
	check("codex", "fixture-codex")
	check("claude-code", "fixture-claude")
	if err := write(owner, "claude-code"); err != nil {
		t.Fatal(err)
	}
	check("claude-code")
	check("codex", "fixture-codex")
	preference := runnerstore.RuntimePreference{
		Provider: "codex", Status: domain.RuntimeStatusOnline, AuthMode: domain.RuntimeAuthPersonal,
	}
	if _, err := store.SetOwnedRunnerRuntimePreference(t.Context(), runner.ID, owner, preference, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := write(owner, "codex", "api-key-model"); !errors.Is(err, runnerstore.ErrRunnerLocalLoginRequired) {
		t.Fatalf("save account catalog after switching auth mode: %v", err)
	}
	check("codex", "fixture-codex")
}
