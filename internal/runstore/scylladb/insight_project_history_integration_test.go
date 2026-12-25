// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/insightstore"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionInsightProjectHistoryVerifiesRosterAndEverySource(t *testing.T) {
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	for _, lineage := range []struct {
		name    string
		version int
		imports bool
	}{{name: "ordinary", version: 33}, {name: "issue-import", version: 34, imports: true}} {
		t.Run(lineage.name, func(t *testing.T) {
			_, session, keyspace := testScyllaCatalogWithReplication(t, replication)
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			base := installBusinessReportProjectCatalogPredecessor(t, ctx, session, keyspace, lineage.imports)
			for _, apply := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
				ApplyBusinessReportProjectCatalog, ApplyBusinessReportIssueCatalog,
				ApplyInsightSourcesCatalog, ApplyInsightExecutionWriteCatalog,
			} {
				next, err := apply(ctx, session, keyspace)
				assertScyllaCatalogInstalled(t, next, base.Version+1, err)
				base = next
			}
			old := openInsightWriteFixture(t, ctx, session, keyspace)
			owner, err := old.sources.accounts.RefreshIdentity(domain.User{LoginName: "project-insight-owner"})
			if err != nil {
				t.Fatal(err)
			}
			outsider, err := old.sources.accounts.RefreshIdentity(domain.User{LoginName: "project-insight-outsider"})
			if err != nil {
				t.Fatal(err)
			}
			if err := old.sources.accounts.SetUserPlatformRole(owner.ID, domain.PlatformRoleAdmin); err != nil {
				t.Fatal(err)
			}
			actor := projectstore.BusinessReportActor{UserID: owner.ID, LoginName: owner.LoginName}
			other := projectstore.BusinessReportActor{UserID: outsider.ID, LoginName: outsider.LoginName}
			const project, legacy, empty, newProject = "insight-proven", "insight-legacy", "insight-empty", "insight-new"
			putProject := func(w *InsightExecutionWriter, id string) {
				t.Helper()
				if err := w.sources.projects.PutProject(domain.Project{ID: id, Name: id, OwnerID: owner.ID}); err != nil {
					t.Fatal(err)
				}
			}
			for _, id := range []string{project, legacy, empty} {
				putProject(old, id)
			}
			now := time.Now().UTC().Truncate(time.Millisecond)
			hash := func(id string) string { return insightPayloadDigest([]byte("project Insight fixture: " + id)) }
			source := func(project, id string) domain.InsightSource {
				return domain.InsightSource{ID: id, ProjectID: project, Name: id, CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
			}
			create := func(w *InsightExecutionWriter, project, id string) {
				t.Helper()
				if err := w.sources.CreateInsightSource(source(project, id), hash(id)); err != nil {
					t.Fatal(err)
				}
			}
			commit := func(w *InsightExecutionWriter, id, record string, replay bool) {
				t.Helper()
				value := domain.InsightExecution{ID: record, ExternalExecutionID: "external-" + record,
					Type: "workflow_execution", Workflow: domain.InsightWorkflow{ID: "workflow", Name: "Project Insight"},
					StartedAt: now.Add(-time.Minute), FinishedAt: now, Status: "succeeded",
					Usage: []domain.InsightUsage{{Provider: "fixture", Model: "test", InputTokens: 3, CostStatus: "unknown"}}}
				if duplicate, err := w.CommitInsightExecution(ctx, id, hash(id), value); err != nil || duplicate != replay {
					t.Fatalf("commit %s/%s replay=%t: %v", id, record, duplicate, err)
				}
			}
			create(old, legacy, "legacy-observations")
			commit(old, "legacy-observations", "original", false)

			historyCatalog, err := ApplyInsightSourceHistoryCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, historyCatalog, base.Version+1, err)
			predecessor := openInsightWriteFixture(t, ctx, session, keyspace)
			create(predecessor, project, "revoked")
			commit(predecessor, "revoked", "original", false)
			if err := predecessor.sources.RevokeInsightSource("revoked", now); err != nil {
				t.Fatal(err)
			}
			removeHint := "DELETE FROM " + predecessor.sources.byProject + " WHERE project_id=? AND source_id=? IF EXISTS"
			applyInsightRosterFixtureCAS(t, ctx, session, removeHint, project, "revoked")
			scopes, err := OpenBusinessReportScopesRepo(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := NewInsightProjectHistoryRepo(predecessor, scopes); !errors.Is(err, errInsightProjectHistoryUnavailable) {
				t.Fatalf("predecessor exposed project history: %v", err)
			}

			db, plan, _, err := catalogConfiguration(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			plan, err = extendInsightProjectHistoryCatalogPlan(plan)
			if err != nil {
				t.Fatal(err)
			}
			step := plan[len(plan)-1]
			prepared, err := db.prepare(ctx, step)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
				t.Fatal(err)
			}
			index := newInsightProjectSourceIndex(session, keyspace)
			if err := index.initializeProject(ctx, project); err != nil {
				t.Fatal(err)
			}
			if err := index.sourceBucket(project, "revoked").prepareCandidate(ctx, "revoked"); err != nil {
				t.Fatal(err)
			}
			hashTable := predecessor.sources.hashes
			hashOwner := "UPDATE " + hashTable + " SET source_id=? WHERE token_hash=? IF source_id=?"
			applyInsightRosterFixtureCAS(t, ctx, session, hashOwner, "legacy-observations", hash("revoked"), "revoked")
			if _, err := ApplyInsightProjectHistoryCatalog(ctx, session, keyspace); !errors.Is(err, errInsightProjectHistoryUnavailable) {
				t.Fatalf("migration accepted wrong source hash authority: %v", err)
			}
			applyInsightRosterFixtureCAS(t, ctx, session, hashOwner, "revoked", hash("revoked"), "legacy-observations")
			installed, err := ApplyInsightProjectHistoryCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, installed, lineage.version, err)
			if last := installed.History[installed.Version-1]; last.Filename != insightProjectHistoryCatalogFilename(lineage.version) {
				t.Fatalf("unexpected Insight project history release: %s", last.Filename)
			}
			if !slices.Equal(installed.History[:historyCatalog.Version], historyCatalog.History) ||
				installed.History[historyCatalog.Version].BatchID != prepared.batch || hasMySQLIssueDispatchCatalog(installed) != lineage.imports {
				t.Fatal("project history changed a predecessor or lost its prepared receipt")
			}
			replay, err := ApplyInsightSourceHistoryCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, replay, installed.Version, err)

			peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			writer := openInsightWriteFixture(t, ctx, session, keyspace)
			peerWriter := openInsightWriteFixture(t, ctx, peer, keyspace)
			peerScopes, err := OpenBusinessReportScopesRepo(ctx, peer, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			reader, err := NewInsightProjectHistoryRepo(peerWriter, peerScopes)
			if err != nil {
				t.Fatal(err)
			}
			read := func(project string) ([]insightstore.Execution, error) {
				t.Helper()
				return reader.ReadInsightProjectHistory(ctx, "all", actor, project)
			}
			putProject(writer, newProject)
			for _, id := range []string{empty, newProject} {
				if out, err := read(id); out == nil || len(out) != 0 || err != nil {
					t.Fatalf("valid empty roster %s: count=%d err=%v", id, len(out), err)
				}
			}
			if out, err := read(legacy); out != nil || !errors.Is(err, errInsightProjectHistoryUnavailable) {
				t.Fatalf("unproved predecessor history appeared as complete: count=%d err=%v", len(out), err)
			}
			if out, err := reader.ReadInsightProjectHistory(ctx, "all", other, project); out != nil || !errors.Is(err, errBusinessReportDenied) {
				t.Fatalf("unauthorized reader saw another project: count=%d err=%v", len(out), err)
			}

			create(writer, project, "current")
			create(peerWriter, project, "current")
			commit(writer, "current", "original", false)
			commit(peerWriter, "current", "original", true)
			out, err := read(project)
			if err != nil || len(out) != 2 || out[0].SourceID != "current" || out[1].SourceID != "revoked" ||
				out[0].ID == out[1].ID || out[0].Value.ExternalExecutionID != out[1].Value.ExternalExecutionID {
				t.Fatalf("project history lost a revoked or source-specific identity: %+v err=%v", out, err)
			}

			capture := func() []insightSourceRecord {
				t.Helper()
				budget := insightHistoryBudget{remainingRows: insightSourceHistoryMaxRows, remainingBytes: insightSourceHistoryMaxBytes}
				heads, err := reader.collectSourceHeads(ctx, project, &budget)
				if err != nil {
					t.Fatal(err)
				}
				return heads
			}
			rejectChanged := func(before []insightSourceRecord) {
				t.Helper()
				if err := reader.revalidateSources(ctx, project, before); !errors.Is(err, errInsightProjectHistoryUnavailable) {
					t.Fatalf("the second evidence bracket accepted changed project history: %v", err)
				}
			}
			limited := insightHistoryBudget{remainingRows: 1, remainingBytes: insightSourceHistoryMaxBytes}
			if heads, err := reader.collectSourceHeads(ctx, project, &limited); heads != nil || !errors.Is(err, errInsightProjectHistoryUnavailable) {
				t.Fatalf("combined source history escaped the project row budget: %d heads, err=%v", len(heads), err)
			}
			beforeIntake := capture()
			commit(writer, "current", "late-intake", false)
			rejectChanged(beforeIntake)
			beforeRevocation := capture()
			if err := writer.sources.RevokeInsightSource("current", now.Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			rejectChanged(beforeRevocation)
			beforeNewSource := capture()
			pending := source(project, "pending")
			payload, err := json.Marshal(pending)
			if err != nil {
				t.Fatal(err)
			}
			row, err := writer.sources.reserveInsightSource(ctx, pending, payload, hash(pending.ID))
			if err != nil {
				t.Fatal(err)
			}
			if err := writer.sources.reserveInsightSourceHash(ctx, row); err != nil {
				t.Fatal(err)
			}
			if err := writer.sources.roster.sourceBucket(project, pending.ID).prepareCandidate(ctx, pending.ID); err != nil {
				t.Fatal(err)
			}
			rejectChanged(beforeNewSource)
			beforePublish := capture()
			create(writer, project, pending.ID)
			rejectChanged(beforePublish)
			if out, err := read(project); err != nil || len(out) != 3 {
				t.Fatalf("settled project history: count=%d err=%v", len(out), err)
			}

			remove := "DELETE FROM " + index.table + " WHERE scope=? AND entry_kind=? AND source_id=? IF EXISTS"
			applyInsightRosterFixtureCAS(t, ctx, session, remove, index.bucket(empty, 0).key, businessReportProjectLedger, businessReportProjectCountKey)
			if out, err := read(empty); out != nil || !errors.Is(err, errInsightProjectHistoryUnavailable) {
				t.Fatalf("missing empty-bucket witness yielded a complete history: count=%d err=%v", len(out), err)
			}
			missingSource := source(empty, "cannot-publish")
			bucket := insightProjectSourceBucket(missingSource.ID)
			if bucket != 0 {
				applyInsightRosterFixtureCAS(t, ctx, session, remove, index.bucket(empty, bucket).key, businessReportProjectLedger, businessReportProjectCountKey)
			}
			if err := writer.sources.CreateInsightSource(missingSource, hash(missingSource.ID)); !errors.Is(err, errInsightProjectHistoryUnavailable) {
				t.Fatalf("source creation accepted a missing project bucket: %v", err)
			}
			if _, err := writer.sources.InsightSource(missingSource.ID); !errors.Is(err, insightstore.ErrNotFound) {
				t.Fatalf("source became visible before its roster witness: %v", err)
			}
			applyInsightRosterFixtureCAS(t, ctx, session, remove, index.sourceBucket(project, "revoked").key, businessReportProjectCandidate, "revoked")
			if out, err := read(project); out != nil || !errors.Is(err, errInsightProjectHistoryUnavailable) {
				t.Fatalf("whole-source omission returned partial facts: count=%d err=%v", len(out), err)
			}
			if out, err := reader.history.ReadInsightSourceHistory(ctx, "all", actor, project, "current"); len(out) != 2 || err != nil {
				t.Fatalf("the independently proved source history stopped working: count=%d err=%v", len(out), err)
			}
		})
	}
}

func applyInsightRosterFixtureCAS(t *testing.T, ctx context.Context, session *gocql.Session, cql string, args ...any) {
	t.Helper()
	if applied, err := assignmentCAS(session, ctx, cql, args...); !applied || err != nil {
		t.Fatalf("fixture CAS: applied=%t error=%v", applied, err)
	}
}
