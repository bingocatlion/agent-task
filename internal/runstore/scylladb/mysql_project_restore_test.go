// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func TestScyllaRestoreProjectNamePreservesUnrelatedNativeJSON(t *testing.T) {
	for _, pair := range []struct {
		before, after string
	}{
		{`{"id":"p", "name" : "Old", "notes": {"name": "nested"}, "large": 9007199254740993}`,
			`{"id":"p", "name" : "New", "notes": {"name": "nested"}, "large": 9007199254740993}`},
		{`{"id":"p" }`, `{"id":"p" ,"name":"New"}`},
		{`{"id":"p", "name": null}`, `{"id":"p", "name": "New"}`},
	} {
		got, err := restoreScyllaProjectName([]byte(pair.before), "New")
		if err != nil || string(got) != pair.after {
			t.Fatalf("native project rename changed unrelated bytes: %q %v", got, err)
		}
	}
	for _, bad := range []string{`{"name":"old","name":"new"}`, `{"Name":"old"}`, `{"name":32}`, `[]`, `{"name":`} {
		if result, err := restoreScyllaProjectName([]byte(bad), "New"); err == nil || result != nil {
			t.Fatalf("ambiguous native project settings were accepted: %v", err)
		}
	}
}

func TestScyllaProjectRestoreV26CASPersistsOneVersionAndOldFence(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	repo, err := OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	const project, priorName, nextName = "restore-project-v26", "Original project", "Restored project"
	if err := repo.PutProject(domain.Project{ID: project, OwnerID: 19, Name: priorName, Description: "preserve this field",
		Members: []domain.ProjectMember{{UserID: 31, Role: domain.ProjectRoleMember}}}); err != nil {
		t.Fatal(err)
	}
	original, found, err := repo.ReadProject(ctx, project)
	if err != nil || !found {
		t.Fatal("could not open the original project fixture")
	}
	target := mySQLScyllaTarget{candidate: MySQLScyllaCandidate{Administrator: ConnectionConfig{Keyspace: keyspace}}, admin: session,
		runs: versionedRunsRepo(session, keyspace, catalogMySQLHandoffVersion)}
	db := catalogDB{session: session, keyspace: keyspace}
	seal := []byte(`{"fixture":"old-source-seal"}`)
	_, err = db.catalogLWT(ctx, "INSERT INTO "+target.handoffTable()+" (scope,receipt) VALUES (?,?) IF NOT EXISTS", mySQLReverseSourceScope, seal)
	if err != nil {
		t.Fatal(err)
	}
	stageClaim := qualifiedTable(keyspace, mySQLStageClaimTable)
	_, err = db.catalogLWT(ctx, "INSERT INTO "+stageClaim+" (scope,intent) VALUES (?,?) IF NOT EXISTS", mySQLStageScope, []byte("fixture"))
	if err != nil {
		t.Fatal(err)
	}
	tables, err := reverseSourceTables()
	if err != nil {
		t.Fatal(err)
	}
	var rawProject ScyllaMySQLReverseNativeRow
	originalDigest, err := target.digestReverseSnapshot(ctx, tables, func(table string, columns []string, cells []reverseSourceCell) error {
		if table == projectTable {
			rawProject.Table, rawProject.Columns = table, slices.Clone(columns)
			for _, cell := range cells {
				rawProject.Cells = append(rawProject.Cells, slices.Clone(cell.data))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := readProjectRestoreCatalogPlan()
	if err != nil {
		t.Fatal(err)
	}
	restore := plan[mySQLReverseSourceCatalog]
	prepared, err := db.prepare(ctx, restore)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ensureMigrationSchema(ctx, plan, restore); err != nil {
		t.Fatal(err)
	}
	if err := db.seal(ctx, prepared); err != nil {
		t.Fatal(err)
	}
	if err := target.loadProjectRestoreCatalog(ctx, false, 0); err != nil {
		t.Fatal(err)
	}
	digestAfterCatalog, err := target.digestReverseSnapshot(ctx, tables, nil)
	if err != nil || digestAfterCatalog != originalDigest {
		t.Fatalf("opt-in v26 catalog changed the sealed v25 native history: %v", err)
	}
	if _, err := AuditCatalog(ctx, session, keyspace); err == nil {
		t.Fatal("ordinary v25 opening accepted the opt-in restore catalog")
	}
	previousName := priorName
	image, err := buildScyllaRestoreProjectImage(rawProject, project, &previousName, nextName, strings.Repeat("d", 64),
		rawProject.number("updated_at")+1)
	if err != nil {
		t.Fatal(err)
	}
	receipt := []byte(`{"fixture":"exact-restore"}`)
	if err := target.writeRestoreRecord(ctx, db, scyllaRestorePrepareScope, receipt); err != nil {
		t.Fatal(err)
	}
	if err := target.writeRestoreRecord(ctx, db, scyllaRestorePrepareScope, []byte(`{"fixture":"competing-restore"}`)); err == nil {
		t.Fatal("another intent replaced the prepared restore")
	}
	stale := image
	stale.old.Cells = slices.Clone(stale.old.Cells)
	stale.old.Cells[slices.Index(stale.old.Columns, `"settings"`)] = []byte(`{"id":"restore-project-v26","name":"stale"}`)
	if err := target.applyRestoreProject(ctx, db, repo, project, stale); err == nil {
		t.Fatal("stale settings changed the original project")
	}

	var racers sync.WaitGroup
	results := make(chan error, 2)
	for range 2 {
		racers.Go(func() { results <- target.applyRestoreProject(ctx, db, repo, project, image) })
	}
	racers.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatalf("concurrent reply did not resolve the one exact project version: %v", err)
		}
	}
	if raw, err := target.readRestoreRecord(ctx, scyllaRestoreCommitScope); err != nil || len(raw) != 0 {
		t.Fatal("a partial recovery reported a final receipt before readback")
	}
	if err := target.applyRestoreProject(ctx, db, repo, project, image); err != nil {
		t.Fatal("retry after project CAS but before receipt did not recognize its exact durable operation")
	}
	if err := target.writeRestoreRecord(ctx, db, scyllaRestoreCommitScope, receipt); err != nil {
		t.Fatal(err)
	}
	if err := target.writeRestoreRecord(ctx, db, scyllaRestoreCommitScope, receipt); err != nil {
		t.Fatalf("replaying the exact final receipt failed: %v", err)
	}
	observed, found, err := repo.ReadProject(ctx, project)
	row, rowFound, rowErr := repo.readRecord(ctx, project, true)
	if err != nil || rowErr != nil || !found || !rowFound || observed.Name != nextName || row.version != image.previousVersion()+1 ||
		!row.updated.Equal(image.restoredAt()) || observed.Description != original.Description || observed.OwnerID != original.OwnerID ||
		observed.MembersVersion != original.MembersVersion || !slices.Equal(observed.Members, original.Members) {
		t.Fatalf("normal Scylla project read did not preserve settings, owners and roster: %v %v", err, rowErr)
	}
	observedReceipt, err := target.readRestoreRecord(ctx, scyllaRestoreCommitScope)
	if err != nil || !bytes.Equal(observedReceipt, receipt) {
		t.Fatalf("independent restore journal read differed: %v", err)
	}
	oldSeal, err := target.readReverseSourceRecord(ctx)
	if err != nil || !bytes.Equal(oldSeal, seal) ||
		target.requireReverseSourceUnsealed(ctx) == nil || RequireMySQLScyllaRuntimeAllowed(ctx, session, keyspace) == nil {
		t.Fatal("the restore reopened an old startup path or altered the original reverse source fence")
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var pending gocql.UUID
	if err := session.QueryWithContext(check, "SELECT id FROM system.batchlog LIMIT 1").Consistency(gocql.One).Scan(&pending); !errors.Is(err, gocql.ErrNotFound) {
		t.Fatalf("native restore CAS unexpectedly left queued scoped writes: %v", err)
	}
}
