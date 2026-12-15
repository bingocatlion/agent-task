// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/workflowstore"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

func TestSQLiteWorkflowStoreContract(t *testing.T) {
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	store, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testWorkflowStoreContract(t, store)
}

func TestPostgresWorkflowStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_WORKFLOWSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_WORKFLOWSTORE_DSN to a fresh PostgreSQL execution fixture")
	}
	store, err := OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testWorkflowStoreContract(t, store)
}

func TestMySQLWorkflowStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_WORKFLOWSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_WORKFLOWSTORE_DSN to a fresh MySQL execution fixture")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL workflow store fixture")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || config.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("MySQL workflow store fixture requires a fresh mantis_test_* database on 127.0.0.1")
	}
	store, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if _, found := store.Workflow("workflow-contract-project"); found {
		t.Fatal("MySQL workflow store fixture already contains contract data")
	}
	testWorkflowStoreContract(t, store)
}

func testWorkflowStoreContract(t *testing.T, execution *Store) {
	t.Helper()
	catalog := execution.CatalogRepo
	var store workflowstore.Store = catalog

	t.Run("project create edit and publish", func(t *testing.T) {
		draft := domain.WorkflowDefinition{
			ID: "workflow-contract-project", Name: "Workflow", ProjectID: "workflow-project", AutoSelectSandbox: true,
		}
		base := requireOneWorkflowCommit(t, raceWorkflowWrites(8, func(i int) (domain.WorkflowDefinition, error) {
			input := draft
			input.Description = fmt.Sprintf("create %d", i)
			return store.SaveWorkflow(input)
		}))
		if base.Revision != 1 || len(store.WorkflowRevisions(base.ID)) != 0 {
			t.Fatalf("concurrent create left unexpected state: %+v", base)
		}
		saved := requireOneWorkflowCommit(t, raceWorkflowWrites(8, func(i int) (domain.WorkflowDefinition, error) {
			input := base
			input.Description = fmt.Sprintf("edit %d", i)
			return store.SaveWorkflow(input)
		}))
		history := store.WorkflowRevisions(base.ID)
		if saved.Revision != base.Revision+1 || len(history) != 1 || history[0].Revision != base.Revision {
			t.Fatalf("lost or duplicated history: saved=%+v history=%+v", saved, history)
		}
		if _, ok := store.WorkflowRevision("another-workflow", history[0].ID); ok {
			t.Fatal("revision was readable under another workflow")
		}
		for _, result := range raceWorkflowWrites(8, func(_ int) (domain.WorkflowDefinition, error) {
			return store.PublishWorkflow(base.ID)
		}) {
			p := result.workflow
			if result.err != nil || p.Version != 1 || p.Revision != saved.Revision+1 ||
				p.PublishedRevision != p.Revision || p.Description != saved.Description {
				t.Fatalf("published results diverged: %+v %v", p, result.err)
			}
		}
		if got := store.WorkflowRevisions(base.ID); len(got) != 2 {
			t.Fatalf("published more than once: %+v", got)
		}
		restored, err := store.RestoreWorkflowRevision(history[0].ID)
		if err != nil || restored.Description != base.Description || restored.Revision != saved.Revision+2 {
			t.Fatalf("restore did not return the committed definition: %+v %v", restored, err)
		}
		if err := store.DeleteWorkflow(base.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := store.SaveWorkflow(restored); !workflowConflict(err) {
			t.Fatalf("stale edit resurrected a deleted workflow or returned the wrong error: %v", err)
		}
		if _, found := store.Workflow(base.ID); found {
			t.Fatal("deleted workflow still exists")
		}
	})

	t.Run("generic role update publish and restore", func(t *testing.T) {
		draft := domain.WorkflowDefinition{
			ID: "workflow-contract-generic", Name: "Generic", Description: "first", AutoSelectSandbox: true, Revision: 1,
		}
		agent := domain.AgentDefinition{ID: "author", Name: "Author", Prompt: "before", Version: 1}
		if err := catalog.PutGenericTemplate(GenericTemplate{Workflow: draft, Agents: []domain.AgentDefinition{agent}}); err != nil {
			t.Fatal(err)
		}
		shadow := domain.WorkflowDefinition{
			ID: draft.ID, Name: "Private legacy workflow", ProjectID: "private-project", AutoSelectSandbox: true,
		}
		if err := catalog.PutWorkflow(shadow); err != nil {
			t.Fatal(err)
		}
		shadow.Revision = 1
		shadow.Description = "changed privately"
		if err := catalog.PutWorkflow(shadow); err != nil {
			t.Fatal(err)
		}
		rawHistory := catalog.Revisions("workflow", draft.ID)
		if len(rawHistory) != 1 || len(store.WorkflowRevisions(draft.ID)) != 0 {
			t.Fatal("generic history exposes the colliding legacy project")
		}
		if _, found := store.WorkflowRevision(draft.ID, rawHistory[0].ID); found {
			t.Fatal("generic detail exposes a legacy project snapshot")
		}
		draft, _ = store.GenericWorkflowByID(draft.ID)
		saved := requireOneWorkflowCommit(t, raceWorkflowWrites(8, func(i int) (domain.WorkflowDefinition, error) {
			input := draft
			input.Description = fmt.Sprintf("generic edit %d", i)
			return store.UpdateGenericWorkflow(input)
		}))
		agent.Prompt = "after"
		start := make(chan struct{})
		roleResult := make(chan error, 1)
		go func() {
			<-start
			_, err := catalog.UpdateGenericAgent(draft.ID, agent)
			roleResult <- err
		}()
		saved.Description = "workflow and role edited concurrently"
		close(start)
		saved, err := store.UpdateGenericWorkflow(saved)
		roleErr := <-roleResult
		template, exists := catalog.GenericTemplateByWorkflow(draft.ID)
		if err != nil || roleErr != nil || !exists || template.Workflow.Description != saved.Description ||
			len(template.Agents) != 1 || template.Agents[0].Prompt != agent.Prompt {
			t.Fatalf("template edits overwrote each other: %+v, %v %v", template, err, roleErr)
		}
		for _, result := range raceWorkflowWrites(8, func(_ int) (domain.WorkflowDefinition, error) {
			return store.PublishGenericWorkflow(draft.ID)
		}) {
			wf := result.workflow
			if result.err != nil || wf.Version != 1 || wf.Revision != saved.Revision+1 || wf.PublishedRevision != wf.Revision {
				t.Fatalf("generic publication diverged: %+v %v", wf, result.err)
			}
		}
		history := store.WorkflowRevisions(draft.ID)
		if len(history) != 2 {
			t.Fatalf("generic workflow history: %+v", history)
		}
		var original domain.WorkflowDefinition
		if err := json.Unmarshal(history[1].Payload, &original); err != nil || original.Description != "first" {
			t.Fatalf("wrong template restore source: %+v %v", original, err)
		}
		restored, err := store.RestoreWorkflowRevision(history[1].ID)
		template, exists = catalog.GenericTemplateByWorkflow(draft.ID)
		if err != nil || !exists || !restored.Generic || restored.Description != original.Description ||
			restored.Revision != saved.Revision+2 || template.Workflow.Revision != restored.Revision ||
			len(template.Agents) != 1 || template.Agents[0].Prompt != agent.Prompt {
			t.Fatalf("generic restore failed or overwrote a bundled role: %+v %v", template, err)
		}
	})

	t.Run("failed workflow write rolls back its history", func(t *testing.T) {
		base, err := store.SaveWorkflow(domain.WorkflowDefinition{
			ID: "workflow-contract-rollback", Name: "Workflow", AutoSelectSandbox: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		const callback = "workflow-fail-after-snapshot"
		injected := errors.New("workflow write failed")
		if err := catalog.DB.Callback().Create().Before("gorm:create").Register(callback, func(tx *gorm.DB) {
			if tx.Statement.Table == "workflows" {
				tx.AddError(injected)
			}
		}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = catalog.DB.Callback().Create().Remove(callback) })
		changed := base
		changed.Description = "failed edit"
		if _, err := store.SaveWorkflow(changed); !errors.Is(err, injected) {
			t.Fatalf("write failed for an unexpected reason: %v", err)
		}
		current, ok := store.Workflow(base.ID)
		if !ok || current.Revision != base.Revision || current.Description != base.Description ||
			len(store.WorkflowRevisions(base.ID)) != 0 {
			t.Fatalf("failed save left a partial definition or history: %+v", current)
		}
	})

	t.Run("workflow with project notifications", func(t *testing.T) {
		_, run := notificationFixture(t, execution, "workflow-contract")
		workflow := run.WorkflowSnapshot
		workflow.AutoSelectSandbox = true
		saved, err := store.SaveWorkflow(workflow)
		if err != nil {
			t.Fatal(err)
		}
		published, err := store.PublishWorkflow(saved.ID)
		if err != nil || published.PublishedRevision != published.Revision ||
			len(published.Nodes) != 1 || len(published.Nodes[0].Notifications) != 1 {
			t.Fatalf("publishing changed the workflow's notification binding: %+v %v", published, err)
		}
	})
}

type workflowWriteResult struct {
	workflow domain.WorkflowDefinition
	err      error
}

func raceWorkflowWrites(count int, write func(int) (domain.WorkflowDefinition, error)) []workflowWriteResult {
	start := make(chan struct{})
	results := make(chan workflowWriteResult, count)
	for i := range count {
		go func() {
			<-start
			wf, err := write(i)
			results <- workflowWriteResult{wf, err}
		}()
	}
	close(start)
	out := make([]workflowWriteResult, 0, count)
	for range count {
		out = append(out, <-results)
	}
	return out
}

func requireOneWorkflowCommit(t *testing.T, results []workflowWriteResult) domain.WorkflowDefinition {
	t.Helper()
	commits := 0
	var saved domain.WorkflowDefinition
	for _, result := range results {
		if result.err == nil {
			commits++
			saved = result.workflow
		} else if !workflowConflict(result.err) {
			t.Errorf("write did not return a version conflict: %v", result.err)
		}
	}
	if commits != 1 {
		t.Fatalf("expected one committed write, got %d", commits)
	}
	return saved
}

func workflowConflict(err error) bool {
	app, ok := apperr.As(err)
	return ok && app.Kind == apperr.Conflict
}
