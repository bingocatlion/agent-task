// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func testScyllaAssetPackages(t *testing.T) (context.Context, *AssetsRepo, *AssetsRepo) {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	open := func(conn *gocql.Session) *AssetsRepo {
		t.Helper()
		sandboxes, err := OpenSandboxRepo(ctx, conn, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		assets, err := OpenAssetsRepo(ctx, conn, keyspace, sandboxes)
		if err != nil {
			t.Fatal(err)
		}
		return assets
	}
	return ctx, open(session), open(peer)
}

func readScyllaPackageAssetRefs(t *testing.T, ctx context.Context, repo *AssetsRepo, key assetCatalogKey,
	limits packageAssetFileLimits,
) []packageAssetFile {
	t.Helper()
	record, found, err := repo.readAsset(ctx, key)
	if err != nil || !found {
		t.Fatalf("read actual Scylla package refs: %t %v", found, err)
	}
	refs, err := decodePackageAssetFiles(record.files, limits)
	if err != nil {
		t.Fatal(err)
	}
	return refs
}

func TestScyllaExecutionAssetSkillPackagePublishesAndFencesSnapshots(t *testing.T) {
	ctx, first, peer := testScyllaAssetPackages(t)
	skill := domain.SkillDefinition{ID: "fixture-scylla-skill", Name: "Skill fixture", ProjectID: "scope-one"}
	binary := bytes.Repeat([]byte{0, 1, 255, 7}, (packageAssetChunkBytes/4)*2+7)
	inputs := []assetstore.FileInput{
		{Path: "SKILL.md", Content: []byte("# old")},
		{Path: "scripts/native.bin", Content: binary, Mode: 0o1755},
		{Path: "zero", Content: []byte{}},
	}
	if err := first.PutSkillSnapshot(skill, inputs, true); err != nil {
		t.Fatal(err)
	}
	if err := peer.PutSkillSnapshot(skill, inputs, true); !errors.Is(err, assetstore.ErrSkillExists) {
		t.Fatalf("second creation replaced the Skill package: %v", err)
	}
	initial, found := peer.Skill(skill.ID)
	if !found || len(initial.FileRefs) != 3 || initial.FileRefs[1].Mode != 0o755 ||
		initial.FileRefs[1].SHA256 != packageAssetDigest(binary) {
		t.Fatal("binary mode or manifest digest was not preserved")
	}
	if empty, found := peer.SkillFileContentForSnapshot(initial, "zero"); !found || len(empty) != 0 {
		t.Fatal("an empty file was absent from the published package")
	}
	refs := readScyllaPackageAssetRefs(t, ctx, peer, skillAssetKey(skill.ID), skillPackageLimits)
	if _, err := peer.SkillFileContentsForSnapshot(initial); err != nil {
		t.Fatal(err)
	}

	updated := slices.Clone(inputs[:2])
	updated[0].Content = []byte("# new")
	if err := first.PutSkillFilesForSnapshot(initial, updated); err != nil {
		t.Fatal(err)
	}
	activeRefs := readScyllaPackageAssetRefs(t, ctx, peer, skillAssetKey(skill.ID), skillPackageLimits)
	if len(activeRefs) != 2 || activeRefs[0].Snapshot == refs[0].Snapshot || activeRefs[1] != refs[1] {
		t.Fatal("complete replacement rewrote an unchanged body or kept an omitted entry")
	}
	if _, found := peer.SkillFileContent(skill.ID, "zero"); found {
		t.Fatal("omitted file remained reachable in the new snapshot")
	}
	if _, found := peer.SkillFileContentForSnapshot(initial, "SKILL.md"); found {
		t.Fatal("stale manifest authorized byte access")
	}
	if _, err := peer.SkillFileContentsForSnapshot(initial); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("runtime accepted stale package metadata: %v", err)
	}

	current, _ := peer.Skill(skill.ID)
	invalid := []assetstore.FileInput{{Path: "SKILL.md", Content: []byte("must not replace")}, {Path: "../escape"}}
	if err := first.PutSkillFilesForSnapshot(current, invalid); err == nil {
		t.Fatal("accepted an invalid path in a complete package")
	}
	if after := readScyllaPackageAssetRefs(t, ctx, first, skillAssetKey(skill.ID), skillPackageLimits); !slices.Equal(after, activeRefs) {
		t.Fatal("an invalid package partially modified the published manifest")
	}
	moved := current
	moved.ProjectID, moved.Name = "scope-two", "Moved Skill"
	if err := first.SaveSkillMetadata(moved, current); err != nil {
		t.Fatal(err)
	}
	if _, exists := peer.SkillFileContentForSnapshot(current, "scripts/native.bin"); exists {
		t.Fatal("old project authorized a read after the Skill move")
	}
	if err := peer.PutSkillFilesForSnapshot(current, updated); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("old project authored files after the Skill move: %v", err)
	}
	if err := peer.DeleteSkillFileForSnapshot(current, "SKILL.md"); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("old project deleted a file after the Skill move: %v", err)
	}
	moved, _ = peer.Skill(skill.ID)
	published, err := first.SkillFileContentsForSnapshot(moved)
	if err != nil || string(published["SKILL.md"]) != "# new" || !bytes.Equal(published["scripts/native.bin"], binary) {
		t.Fatalf("new owner did not see the complete package: %v", err)
	}
	if err := first.session.QueryWithContext(ctx, "UPDATE "+first.fileChunks+" SET digest = ? WHERE snapshot_id = ? AND file_path = ? AND sequence = ?",
		"corrupt", refs[1].Snapshot, refs[1].Path, 1).Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Exec(); err != nil {
		t.Fatal(err)
	}
	if contents, err := peer.SkillFileContentsForSnapshot(moved); contents != nil || !errors.Is(err, errAssetPackageInvalid) {
		t.Fatalf("corrupt body was returned from the runtime package: %v", err)
	}
}

func TestScyllaExecutionAssetSkillMarketReplacesExactSource(t *testing.T) {
	_, first, peer := testScyllaAssetPackages(t)
	now := time.Now().UTC()
	skill := domain.SkillDefinition{ID: "market-fixture-skill", Name: "Market Skill", ProjectID: "scope-one",
		Source: &domain.SkillSource{Provider: domain.SkillSourceSkillHub, Namespace: "fixture", Slug: "skill", Version: "1",
			InstalledAt: now, UpdatedAt: now}}
	source := []assetstore.FileInput{{Path: "SKILL.md", Content: []byte("v1")}}
	if err := first.PutSkillSnapshot(skill, source, true); err != nil {
		t.Fatal(err)
	}
	previous, _ := peer.Skill(skill.ID)
	if err := peer.PutSkillFilesForSnapshot(previous, source); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("manual write bypassed the installed package source: %v", err)
	}
	next := *previous.Source
	next.Version, next.UpdatedAt = "2", now.Add(time.Second)
	if err := first.UpdateSkillSource(previous, next, []assetstore.FileInput{{Path: "SKILL.md", Content: []byte("v2")}}); err != nil {
		t.Fatal(err)
	}
	if err := peer.UpdateSkillSource(previous, next, source); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("stale market request rewrote the committed package: %v", err)
	}
	active, ok := peer.Skill(skill.ID)
	body, loaded := peer.SkillFileContentForSnapshot(active, "SKILL.md")
	if !ok || active.Source == nil || active.Source.Version != "2" || !loaded || string(body) != "v2" {
		t.Fatal("market metadata and file snapshot did not commit together")
	}
}

func TestScyllaExecutionAssetSkillConcurrentReplacementAndRecreation(t *testing.T) {
	_, first, peer := testScyllaAssetPackages(t)
	skill := domain.SkillDefinition{ID: "concurrent-skill", Name: "Concurrent Skill", ProjectID: "scope-one", Content: "original"}
	if err := first.CreateSkill(skill); err != nil {
		t.Fatal(err)
	}
	if err := peer.CreateSkill(skill); !errors.Is(err, assetstore.ErrSkillExists) {
		t.Fatalf("duplicate legacy creation must preserve the original Skill: %v", err)
	}
	listed := peer.Skills()
	if len(listed) != 1 || listed[0].ID != skill.ID || listed[0].ProjectID != skill.ProjectID {
		t.Fatalf("created Skill was not listed in the expected scope: %#v", listed)
	}
	previous := listed[0]
	if body := first.SkillFileContents(skill.ID)["SKILL.md"]; string(body) != "original" {
		t.Fatalf("legacy content was not committed as a package file: %q", body)
	}

	type replacement struct {
		body string
		err  error
	}
	start := make(chan struct{})
	results := make(chan replacement, 2)
	write := func(repo *AssetsRepo, body string) {
		<-start
		err := repo.PutSkillFilesForSnapshot(previous, []assetstore.FileInput{
			{Path: "SKILL.md", Content: []byte(body)},
			{Path: "companion", Content: []byte(body + " companion")},
		})
		results <- replacement{body: body, err: err}
	}
	go write(first, "first replacement")
	go write(peer, "peer replacement")
	close(start)
	winner, loser := <-results, <-results
	if winner.err != nil {
		winner, loser = loser, winner
	}
	if winner.err != nil || !errors.Is(loser.err, assetstore.ErrChanged) {
		t.Fatalf("expected one winner and one stale snapshot: winner=%v, loser=%v", winner.err, loser.err)
	}
	active, found := peer.Skill(skill.ID)
	if !found || !active.UpdatedAt.After(previous.UpdatedAt) {
		t.Fatal("replacement did not advance the published Skill revision")
	}
	contents, err := first.SkillFileContentsForSnapshot(active)
	if err != nil || len(contents) != 2 || string(contents["SKILL.md"]) != winner.body ||
		string(contents["companion"]) != winner.body+" companion" {
		t.Fatalf("published Skill was not the complete winning replacement: %v", err)
	}

	if err := peer.DeleteSkillFileForSnapshot(active, "companion"); err != nil {
		t.Fatal(err)
	}
	if _, found := first.SkillFileContent(skill.ID, "companion"); found {
		t.Fatal("deleted file remained reachable")
	}
	if err := first.DeleteSkillFileForSnapshot(active, "SKILL.md"); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("stale revision deleted the remaining file: %v", err)
	}
	if err := first.DeleteSkill(skill.ID); err != nil {
		t.Fatal(err)
	}
	if _, found := peer.Skill(skill.ID); found || len(peer.Skills()) != 0 {
		t.Fatal("deleted Skill remained visible")
	}
	if stale, err := peer.SkillFileContentsForSnapshot(active); stale != nil || !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("deleted Skill still authorized reads: %v", err)
	}
	skill.Content = "recreated"
	if err := peer.CreateSkill(skill); err != nil {
		t.Fatal(err)
	}
	if err := first.PutSkillFilesForSnapshot(active, []assetstore.FileInput{{Path: "SKILL.md"}}); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("prior revision overwrote the recreated Skill: %v", err)
	}
	contents = first.SkillFileContents(skill.ID)
	if len(contents) != 1 || string(contents["SKILL.md"]) != "recreated" {
		t.Fatal("recreated Skill inherited the prior revision's files")
	}
}
