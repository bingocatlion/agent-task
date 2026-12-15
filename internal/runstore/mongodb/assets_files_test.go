// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoAssetsSkillSnapshotScopesAndSourceCAS(t *testing.T) {
	ctx, store, db := newMongoAssetFilesFixture(t, nil)
	skill := domain.SkillDefinition{ID: "ordinary", Name: "Fixture", ProjectID: "alpha", Content: "# ordinary"}
	if err := store.CreateSkill(skill); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateSkill(skill); !errors.Is(err, assetstore.ErrSkillExists) {
		t.Fatalf("duplicate skill: %v", err)
	}
	old, ok := store.Skill(skill.ID)
	if !ok || len(old.FileRefs) != 1 || old.FileRefs[0].Path != "SKILL.md" || old.Content != "" {
		t.Fatal("initial Skill body was not represented by its file manifest")
	}
	replacement := []assetstore.FileInput{{Path: "scripts/start.sh", Content: []byte("fixture body"), Mode: 0o4755}}
	if err := store.PutSkillFilesForSnapshot(old, replacement); err != nil {
		t.Fatal(err)
	}
	if data, found := store.SkillFileContent(skill.ID, "SKILL.md"); found || len(data) != 0 {
		t.Fatal("old attachment survived replacement")
	}
	newName := old
	newName.Name = "Renamed"
	newName.Source = &domain.SkillSource{Version: "forged"}
	if err := store.SaveSkillMetadata(newName, old); err != nil {
		t.Fatal(err)
	}
	current, _ := store.Skill(skill.ID)
	if current.Source != nil || current.Name != newName.Name || len(current.FileRefs) != 1 || current.FileRefs[0].Mode != 0o755 {
		t.Fatal("metadata write changed the authoritative source or current manifest")
	}
	files, err := store.SkillFileContentsForSnapshot(current)
	if err != nil || !bytes.Equal(files[replacement[0].Path], replacement[0].Content) {
		t.Fatalf("read current skill bytes: %v", err)
	}
	if _, err := store.SkillFileContentsForSnapshot(old); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("stale runtime manifest: %v", err)
	}
	foreign := current
	foreign.ProjectID = "beta"
	if err := store.SaveSkillMetadata(foreign, current); err != nil {
		t.Fatal(err)
	}
	if _, found := store.SkillFileContentForSnapshot(current, replacement[0].Path); found {
		t.Fatal("authorized old project could download new project's file")
	}
	if err := store.DeleteSkillFileForSnapshot(current, replacement[0].Path); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("stale project delete: %v", err)
	}

	installed := domain.SkillDefinition{ID: "market-snapshot", Name: "Market snapshot", ProjectID: "alpha", Source: &domain.SkillSource{
		Provider: domain.SkillSourceSkillHub, Namespace: "test", Slug: "test-skill", Version: "1", InstalledAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}}
	if err := store.PutSkillSnapshot(installed, replacement, true); err != nil {
		t.Fatal(err)
	}
	marketOld, _ := store.Skill(installed.ID)
	if err := store.PutSkillFiles(installed.ID, replacement); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("market immutability: %v", err)
	}
	next := *marketOld.Source
	next.Version, next.UpdatedAt = "2", next.UpdatedAt.Add(time.Second)
	if err := store.UpdateSkillSource(marketOld, next, []assetstore.FileInput{{Path: "new.md", Content: []byte("v2")}}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpdateSkillSource(marketOld, next, replacement); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("old installed version overwrote current package: %v", err)
	}
	marketCurrent, _ := store.Skill(installed.ID)
	if marketCurrent.Source.Version != "2" || len(marketCurrent.FileRefs) != 1 || marketCurrent.FileRefs[0].Path != "new.md" {
		t.Fatal("source and installed file manifest were not committed together")
	}
	if err := store.DeleteSkill(installed.ID); err != nil {
		t.Fatal(err)
	}
	assertAssetFilesCount(t, ctx, db, 1)
}

func TestMongoAssetsMCPBatchSecretsAndScopes(t *testing.T) {
	ctx, store, db := newMongoAssetFilesFixture(t, nil)
	alpha := domain.MCPServerDefinition{ID: "Alpha", Name: "Fixture", Scope: "personal", OwnerUserID: 101, Command: "fixture",
		Headers: map[string]string{"Authorization": "fixture-literal"}, Environment: map[string]string{"TEST_SECRET": "fixture-value"}}
	beta := domain.MCPServerDefinition{ID: "Beta", Name: "Fixture", Scope: "project", ProjectID: "beta", Command: "fixture"}
	saved, err := store.SaveMCPServers(assetstore.MCPServerChange{Definition: alpha}, assetstore.MCPServerChange{Definition: beta})
	if err != nil || len(saved) != 2 {
		t.Fatalf("create MCP batch: %v", err)
	}
	alpha = saved[0]
	beta = saved[1]
	files := []assetstore.FileInput{{Path: "src/server.bin", Content: bytes.Repeat([]byte{0, 255}, (1<<20)/2)}}
	if err := store.PutMCPFilesForSnapshot(alpha, files); err != nil {
		t.Fatal(err)
	}
	mask := domain.PublicMCPServer(alpha)
	if mask.Headers["Authorization"] != domain.MaskedSecretValue || mask.Environment["TEST_SECRET"] != domain.MaskedSecretValue {
		t.Fatal("public projection exposed private MCP values")
	}
	mask.ID, mask.Name = "alpha", "Renamed"
	saved, err = store.SaveMCPServers(assetstore.MCPServerChange{Definition: mask, Previous: alpha})
	if err != nil || len(saved) != 1 || saved[0].ID != alpha.ID || len(saved[0].FileRefs) != 1 ||
		saved[0].Headers["Authorization"] != alpha.Headers["Authorization"] || mask.Headers["Authorization"] != domain.MaskedSecretValue {
		t.Fatalf("mask round trip or canonical id failed: %v", err)
	}
	current := saved[0]
	uninstalled := domain.MCPServerDefinition{ID: "not-installed", Name: "Batch item", Command: "fixture"}
	forged := beta
	forged.MarketID = "stale-market"
	_, err = store.SaveMCPServers(assetstore.MCPServerChange{Definition: uninstalled}, assetstore.MCPServerChange{Definition: beta, Previous: forged})
	if !errors.Is(err, assetstore.ErrMCPServerChanged) {
		t.Fatalf("stale MCP Market identity: %v", err)
	}
	if _, found := store.MCPServer(uninstalled.ID); found {
		t.Fatal("failed batch partially installed an MCP server")
	}
	dupe := uninstalled
	dupe.ID = "NOT-INSTALLED"
	if _, err := store.SaveMCPServers(assetstore.MCPServerChange{Definition: uninstalled}, assetstore.MCPServerChange{Definition: dupe}); !errors.Is(err, assetstore.ErrMCPImportDuplicateID) {
		t.Fatalf("case-equivalent batch ID: %v", err)
	}
	move := domain.PublicMCPServer(current)
	move.OwnerUserID = 202
	saved, err = store.SaveMCPServers(assetstore.MCPServerChange{Definition: move, Previous: current})
	if err != nil || saved[0].Headers["Authorization"] != "" || saved[0].Environment["TEST_SECRET"] != "" {
		t.Fatalf("transfer restored credentials across owners: %v", err)
	}
	if _, found := store.MCPFileContentForSnapshot(current, files[0].Path); found {
		t.Fatal("old owner downloaded MCP body after transfer")
	}
	if err := store.PutMCPFilesForSnapshot(current, files); !errors.Is(err, assetstore.ErrMCPServerChanged) {
		t.Fatalf("old owner replaced current attachments: %v", err)
	}
	content, err := store.MCPFileContentsForSnapshot(saved[0])
	if err != nil || !bytes.Equal(content[files[0].Path], files[0].Content) {
		t.Fatalf("current MCP runtime snapshot: %v", err)
	}
	if err := store.PutMCPFiles(saved[0].ID, []assetstore.FileInput{{Path: "too-large", Content: make([]byte, (1<<20)+1)}}); err == nil {
		t.Fatal("accepted file exceeding MCP limit")
	}
	if err := store.DeleteMCPFileForSnapshot(saved[0], files[0].Path); err != nil {
		t.Fatal(err)
	}
	assertAssetFilesCount(t, ctx, db, 0)
}

func TestMongoAssetsStagingRaceAndDigestIntegrity(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var armed atomic.Bool
	ctx, store, db := newMongoAssetFilesFixture(t, &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		if cmd.CommandName == "insert" && cmd.Command.Lookup("insert").StringValue() == assetFileChunks && armed.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
	}})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	skill := domain.SkillDefinition{ID: "race", Name: "Race", Content: "initial", ProjectID: "before"}
	if err := store.CreateSkill(skill); err != nil {
		t.Fatal(err)
	}
	original, _ := store.Skill(skill.ID)
	armed.Store(true)
	result := make(chan error, 1)
	go func() {
		result <- store.PutSkillFilesForSnapshot(original, []assetstore.FileInput{{Path: "replacement", Content: bytes.Repeat([]byte{0, 1}, 900000)}})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("file write never entered staging")
	}
	body, found := store.SkillFileContentForSnapshot(original, "SKILL.md")
	if !found || string(body) != skill.Content {
		t.Fatal("reader did not see old complete file during staging")
	}
	transferred := original
	transferred.ProjectID = "after"
	if err := store.SaveSkillMetadata(transferred, original); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-result; !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("staged upload passed stale authorization: %v", err)
	}
	latest, _ := store.Skill(skill.ID)
	if latest.ProjectID != "after" || len(latest.FileRefs) != 1 || latest.FileRefs[0].Path != "SKILL.md" {
		t.Fatal("rejected staged generation altered live metadata")
	}
	assertAssetFilesCount(t, ctx, db, 1)
	// The physical corruption is injected only into this disposable fixture.
	_, err := db.Collection(assetFileChunks).UpdateOne(ctx, bson.D{}, setFields(bson.D{{Key: "data", Value: []byte("corrupt")}}))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := store.SkillFileContent(skill.ID, "SKILL.md"); ok {
		t.Fatal("single-file reader returned corrupted bytes")
	}
	if _, err := store.SkillFileContentsForSnapshot(latest); err == nil {
		t.Fatal("runtime snapshot accepted corrupted bytes")
	}
}

func TestMongoAssetsRecoversExpiredStagesAndRejectsInvalidPaths(t *testing.T) {
	ctx, store, db := newMongoAssetFilesFixture(t, nil)
	skill := domain.SkillDefinition{ID: "stage-recovery", Name: "Fixture", Content: "live bytes"}
	if err := store.CreateSkill(skill); err != nil {
		t.Fatal(err)
	}
	abandoned, err := store.stageAssetFiles(ctx, []assetstore.FileInput{{Path: "staged", Content: []byte("abandoned")}},
		skillFileLimits.fileBytes, skillFileLimits.totalBytes, skillFileLimits.count)
	if err != nil || len(abandoned) != 1 {
		t.Fatalf("fixture staging: %v", err)
	}
	if err := store.sweepAssetFiles(ctx, time.Now().Add(assetFileStagingLifetime+time.Second)); err != nil {
		t.Fatal(err)
	}
	assertAssetFilesCount(t, ctx, db, 1)
	for _, path := range []string{"../escape", "root/../escape", "ambiguous\\file", " space", "root/invalid\x00"} {
		if err := store.PutSkillFiles(skill.ID, []assetstore.FileInput{{Path: path, Content: []byte("unpublished")}}); err == nil {
			t.Fatalf("accepted invalid asset path %q", path)
		}
	}
	current, _ := store.Skill(skill.ID)
	body, ok := store.SkillFileContentForSnapshot(current, "SKILL.md")
	if !ok || string(body) != skill.Content {
		t.Fatal("recovery changed the live generation")
	}
	assertAssetFilesCount(t, ctx, db, 1)
}

func TestMongoAssets64MiBSkillPackage(t *testing.T) {
	if os.Getenv("MANTIS_MONGO_LARGE_ASSET_TEST") != "1" {
		t.Skip("set MANTIS_MONGO_LARGE_ASSET_TEST=1 for the 64 MiB physical-storage boundary")
	}
	_, store, _ := newMongoAssetFilesFixture(t, nil)
	contents := transferBytes(int(domain.SkillTotalMaxBytes))
	files := make([]assetstore.FileInput, 0, 7)
	for offset := 0; offset < len(contents); offset += int(domain.SkillFileMaxBytes) {
		end := min(offset+int(domain.SkillFileMaxBytes), len(contents))
		files = append(files, assetstore.FileInput{Path: fmt.Sprintf("file-%d", offset), Content: contents[offset:end]})
	}
	skill := domain.SkillDefinition{ID: "large-skill-package", Name: "Fixture package", ProjectID: "alpha"}
	if err := store.PutSkillSnapshot(skill, files, true); err != nil {
		t.Fatal(err)
	}
	saved, found := store.Skill(skill.ID)
	if !found || len(saved.FileRefs) != len(files) {
		t.Fatal("whole package manifest is missing")
	}
	bodies, err := store.SkillFileContentsForSnapshot(saved)
	if err != nil || len(bodies) != len(files) {
		t.Fatalf("read complete package: %v", err)
	}
	for _, input := range files {
		if !bytes.Equal(bodies[input.Path], input.Content) {
			t.Fatalf("body verification failed for %q", input.Path)
		}
	}
	tooBig := append(files, assetstore.FileInput{Path: "over-limit", Content: []byte{1}})
	if err := store.PutSkillFiles(skill.ID, tooBig); err == nil {
		t.Fatal("64 MiB + 1 byte exceeded package cap")
	}
	if err := store.DeleteSkill(skill.ID); err != nil {
		t.Fatal(err)
	}
}

func newMongoAssetFilesFixture(t *testing.T, monitor *event.CommandMonitor) (context.Context, *AssetsRepo, *mongo.Database) {
	t.Helper()
	ctx, db := testDatabase(t, monitor)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	store, err := OpenAssetsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, store, db
}

func assertAssetFilesCount(t *testing.T, ctx context.Context, db *mongo.Database, want int64) {
	t.Helper()
	for _, collection := range []string{assetFileManifests, assetFileChunks} {
		got, err := db.Collection(collection).CountDocuments(ctx, bson.D{})
		if err != nil || got != want {
			t.Fatalf("count %s: got %d, want %d: %v", collection, got, want, err)
		}
	}
}
