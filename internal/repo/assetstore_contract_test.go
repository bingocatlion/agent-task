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

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

func TestSQLiteAssetStoreContract(t *testing.T) {
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	execution, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(execution.Close)
	testAssetStoreContract(t, execution.CatalogRepo)
}

func TestPostgresAssetStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_ASSETSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_ASSETSTORE_DSN to a fresh PostgreSQL execution fixture")
	}
	execution, err := OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(execution.Close)
	testAssetStoreContract(t, execution.CatalogRepo)
}

func TestMySQLAssetStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_ASSETSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_ASSETSTORE_DSN to a fresh MySQL execution fixture")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL asset store fixture")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || config.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("MySQL asset store fixture requires a fresh mantis_test_* database on 127.0.0.1")
	}
	execution, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(execution.Close)
	if _, exists := execution.Agent("asset-contract-agent"); exists {
		t.Fatal("MySQL asset store already contains contract fixture")
	}
	testAssetStoreContract(t, execution.CatalogRepo)
}

func testAssetStoreContract(t *testing.T, catalog *CatalogRepo) {
	t.Helper()
	var store assetstore.Store = catalog
	const project = "asset-contract"
	t.Run("role sharing and history are atomic", func(t *testing.T) {
		rule := domain.RuleDefinition{ID: "asset-contract-rule", Name: "Rule", ProjectID: project}
		skill := domain.SkillDefinition{ID: "asset-contract-skill", Name: "Skill", ProjectID: project}
		role := domain.AgentDefinition{
			ID: "asset-contract-agent", Name: "Agent", ProjectID: project,
			Rules: []string{rule.ID}, Skills: []string{skill.ID}, Version: 1,
		}
		for _, err := range []error{
			store.SaveRule(rule, domain.RuleDefinition{}),
			store.CreateSkill(skill),
			store.SaveAgent(role, domain.AgentDefinition{}),
		} {
			if err != nil {
				t.Fatal(err)
			}
		}
		previous, _ := store.Agent(role.ID)
		role.Shared, role.Name = true, "Shared agent"
		const hook = "asset-check-shared-skill-failure"
		expected := errors.New("skill sharing failed")
		if err := catalog.DB.Callback().Create().Before("gorm:create").Register(hook, func(tx *gorm.DB) {
			if tx.Statement.Table == "skills" {
				tx.AddError(expected)
			}
		}); err != nil {
			t.Fatal(err)
		}
		err := store.SaveAgent(role, previous)
		if removeErr := catalog.DB.Callback().Create().Remove(hook); removeErr != nil {
			t.Fatal(removeErr)
		}
		if !errors.Is(err, expected) {
			t.Fatalf("unexpected error after a failed shared asset write: %v", err)
		}
		current, _ := store.Agent(role.ID)
		currentRule, _ := store.Rule(rule.ID)
		if current.Name != previous.Name || current.Shared || currentRule.Shared || len(store.AgentRevisions(role.ID)) != 0 {
			t.Fatal("failed sharing left a partial role, rule or history")
		}
		if err := store.SaveAgent(role, previous); err != nil {
			t.Fatal(err)
		}
		current, _ = store.Agent(role.ID)
		currentRule, _ = store.Rule(rule.ID)
		currentSkill, _ := store.Skill(skill.ID)
		history := store.AgentRevisions(role.ID)
		if !current.Shared || !currentRule.Shared || !currentSkill.Shared || len(history) != 1 {
			t.Fatal("successful sharing diverged from its stored assets or history")
		}
		if _, found := store.AgentRevision("other-role", history[0].ID); found {
			t.Fatal("history from another role was returned")
		}
		if err := store.SaveAgent(role, domain.AgentDefinition{}); !errors.Is(err, assetstore.ErrChanged) {
			t.Fatalf("another writer was allowed to create the occupied role: %v", err)
		}
	})

	t.Run("metadata and source edits retain the current skill files", func(t *testing.T) {
		skill := domain.SkillDefinition{ID: "asset-contract-package", Name: "Skill", ProjectID: project}
		now := time.Now().UTC()
		skill.Source = &domain.SkillSource{Provider: domain.SkillSourceSkillHub, Slug: "asset-test", Version: "1.0.0", InstalledAt: now, UpdatedAt: now}
		if err := store.PutSkillSnapshot(skill, []assetstore.FileInput{{Path: "SKILL.md", Content: []byte("v1")}}, true); err != nil {
			t.Fatal(err)
		}
		previous, _ := store.Skill(skill.ID)
		edited := previous
		edited.Name = "Updated label"
		nextSource := *previous.Source
		nextSource.Version = "2.0.0"
		start := make(chan struct{})
		results := make(chan error, 2)
		go func() {
			<-start
			results <- store.SaveSkillMetadata(edited, previous)
		}()
		go func() {
			<-start
			results <- store.UpdateSkillSource(previous, nextSource, []assetstore.FileInput{{Path: "SKILL.md", Content: []byte("v2")}})
		}()
		close(start)
		for range 2 {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		stored, _ := store.Skill(skill.ID)
		body, ok := store.SkillFileContent(skill.ID, "SKILL.md")
		if stored.Source.Version != "2.0.0" || stored.Name != edited.Name || !ok || string(body) != "v2" || len(stored.FileRefs) != 1 {
			t.Fatalf("skill metadata lost its source, files or manifest: %+v", stored)
		}
		if err := store.UpdateSkillSource(previous, nextSource, []assetstore.FileInput{{Path: "SKILL.md", Content: []byte("stale")}}); !errors.Is(err, assetstore.ErrChanged) {
			t.Fatalf("old package source was accepted: %v", err)
		}
	})

	t.Run("MCP batches preserve scope and attachment manifest", func(t *testing.T) {
		initial := domain.MCPServerDefinition{ID: "asset-contract-mcp", Name: "Tool", Scope: "project", ProjectID: project, Transport: "stdio", Command: "node"}
		ready := make(chan struct{})
		created := make(chan error, 6)
		for range 6 {
			go func() {
				<-ready
				_, err := store.SaveMCPServers(assetstore.MCPServerChange{Definition: initial})
				created <- err
			}()
		}
		close(ready)
		commits := 0
		for range 6 {
			err := <-created
			if err == nil {
				commits++
			} else if !errors.Is(err, assetstore.ErrMCPServerChanged) {
				t.Errorf("unexpected error during concurrent MCP creation: %v", err)
			}
		}
		old, exists := store.MCPServer(initial.ID)
		if commits != 1 || !exists {
			t.Fatalf("expected one committed MCP definition, got %d", commits)
		}
		renamed := old
		renamed.Name = "Edited MCP"
		renamed.FileRefs = []domain.MCPFileRef{{Path: "stale.js", Size: 4}}
		start := make(chan struct{})
		results := make(chan error, 2)
		go func() {
			<-start
			_, err := store.SaveMCPServers(assetstore.MCPServerChange{Definition: renamed, Previous: old})
			results <- err
		}()
		go func() {
			<-start
			results <- store.PutMCPFiles(initial.ID, []assetstore.FileInput{{Path: "index.js", Content: []byte("test data")}})
		}()
		close(start)
		for range 2 {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		current, _ := store.MCPServer(initial.ID)
		file, found := store.MCPFileContent(initial.ID, "index.js")
		if current.Name != renamed.Name || len(current.FileRefs) != 1 || current.FileRefs[0].Path != "index.js" ||
			!found || string(file) != "test data" {
			t.Fatalf("concurrent MCP changes lost a name, file or manifest: %+v", current)
		}
		other := initial
		other.ID = "asset-contract-mcp-rollback"
		changed := old
		changed.ProjectID = "other-project"
		if _, err := store.SaveMCPServers(assetstore.MCPServerChange{Definition: other}, assetstore.MCPServerChange{Definition: renamed, Previous: changed}); !errors.Is(err, assetstore.ErrMCPServerChanged) {
			t.Fatalf("expected an authorization snapshot conflict: %v", err)
		}
		if _, ok := store.MCPServer(other.ID); ok {
			t.Fatal("MCP import persisted the first row of a rejected batch")
		}
		if err := store.DeleteMCPServer(initial.ID); err != nil {
			t.Fatal(err)
		}
		if _, ok := store.MCPFileContent(initial.ID, "index.js"); ok {
			t.Fatal("deleting MCP left an orphaned file")
		}
	})
}
