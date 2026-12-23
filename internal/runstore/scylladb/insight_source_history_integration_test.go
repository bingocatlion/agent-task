// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionInsightSourceHistoryProvesScopedSequenceCoverage(t *testing.T) {
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	for _, lineage := range []struct {
		name    string
		imports bool
		paged   bool
	}{{name: "ordinary", paged: true}, {name: "issue-import", imports: true}} {
		t.Run(lineage.name, func(t *testing.T) {
			_, session, keyspace := testScyllaCatalogWithReplication(t, replication)
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			base := installBusinessReportProjectCatalogPredecessor(t, ctx, session, keyspace, lineage.imports)
			projectCatalog, err := ApplyBusinessReportProjectCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, projectCatalog, base.Version+1, err)
			issueCatalog, err := ApplyBusinessReportIssueCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, issueCatalog, projectCatalog.Version+1, err)
			sourceCatalog, err := ApplyInsightSourcesCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, sourceCatalog, issueCatalog.Version+1, err)
			writerCatalog, err := ApplyInsightExecutionWriteCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, writerCatalog, sourceCatalog.Version+1, err)
			oldWriter := openInsightWriteFixture(t, ctx, session, keyspace)
			owner, err := oldWriter.sources.accounts.RefreshIdentity(domain.User{LoginName: "insight-history-owner"})
			if err != nil {
				t.Fatal(err)
			}
			if err := oldWriter.sources.accounts.SetUserPlatformRole(owner.ID, domain.PlatformRoleAdmin); err != nil {
				t.Fatal(err)
			}
			const project, foreign = "insight-history-project", "insight-history-foreign"
			for _, id := range []string{project, foreign} {
				if err := oldWriter.sources.projects.PutProject(domain.Project{ID: id, OwnerID: owner.ID, Name: id}); err != nil {
					t.Fatal(err)
				}
			}
			viewer := projectstore.BusinessReportActor{UserID: owner.ID, LoginName: owner.LoginName}
			now := time.Now().UTC().Truncate(time.Millisecond)
			const legacyID, dormantID, freshID = "src-history-legacy", "src-history-dormant", "src-history-current"
			hash := func(id string) string {
				return fmt.Sprintf("%x", sha256.Sum256([]byte("disposable history fixture: "+id)))
			}
			createSource := func(w *InsightExecutionWriter, id string, created, expiry time.Time) {
				t.Helper()
				err := w.sources.CreateInsightSource(domain.InsightSource{ID: id, ProjectID: project, Name: id,
					UserMappings: map[string]int64{"known": owner.ID}, CreatedAt: created, ExpiresAt: expiry}, hash(id))
				if err != nil {
					t.Fatal(err)
				}
			}
			createSource(oldWriter, legacyID, now, now.Add(time.Hour))
			createSource(oldWriter, dormantID, now.Add(-2*time.Hour), now.Add(-time.Hour))
			observation := func(n int) domain.InsightExecution {
				return domain.InsightExecution{ID: fmt.Sprintf("record-%d", n), ExternalExecutionID: fmt.Sprintf("remote-%d", n),
					Type: "workflow_execution", Workflow: domain.InsightWorkflow{ID: "fixture", Name: "History"},
					ExternalUserID: "known", StartedAt: now.Add(-time.Minute), FinishedAt: now, Status: "succeeded",
					Usage: []domain.InsightUsage{{Provider: "model-provider", Model: "fixture", InputTokens: int64(n), CostStatus: "unknown"}}}
			}
			commit := func(w *InsightExecutionWriter, source string, n int, replay bool) {
				t.Helper()
				duplicate, err := w.CommitInsightExecution(ctx, source, hash(source), observation(n))
				if err != nil || duplicate != replay {
					t.Fatalf("observation %d write: replay=%t error=%v", n, duplicate, err)
				}
			}
			commit(oldWriter, legacyID, 1, false)
			scopes, err := OpenBusinessReportScopesRepo(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := NewInsightSourceHistoryRepo(oldWriter, scopes); !errors.Is(err, errInsightSourceHistoryUnavailable) {
				t.Fatalf("legacy release offered complete scoped history: %v", err)
			}

			db, plan, _, err := catalogConfiguration(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			plan, err = extendInsightSourceHistoryCatalogPlan(plan)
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
			if err := oldWriter.sources.seedHistory(ctx, dormantID); err != nil {
				t.Fatal(err)
			}
			installed, err := ApplyInsightSourceHistoryCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, installed, writerCatalog.Version+1, err)
			if !slices.Equal(installed.History[:writerCatalog.Version], writerCatalog.History) ||
				installed.History[writerCatalog.Version].BatchID != prepared.batch || hasMySQLIssueDispatchCatalog(installed) != lineage.imports {
				t.Fatal("history capability rewrote prerequisite history or replaced the prepared receipt")
			}
			replayed, err := ApplyInsightExecutionWriteCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, replayed, installed.Version, err)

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
			reader, err := NewInsightSourceHistoryRepo(peerWriter, peerScopes)
			if err != nil {
				t.Fatal(err)
			}
			read := func(target, sourceID string) ([]insightstore.Execution, error) {
				return reader.ReadInsightSourceHistory(ctx, "all", viewer, target, sourceID)
			}
			if out, err := read(project, dormantID); err != nil || out == nil || len(out) != 0 {
				t.Fatalf("audited dormant, expired source did not prove zero: rows=%d err=%v", len(out), err)
			}
			if out, err := read(project, legacyID); !errors.Is(err, errInsightSourceHistoryUnavailable) || out != nil {
				t.Fatalf("legacy observations unexpectedly offered complete evidence: rows=%d err=%v", len(out), err)
			}
			commit(writer, legacyID, 1, true)
			commit(writer, legacyID, 2, false)
			if out, err := read(project, legacyID); !errors.Is(err, errInsightSourceHistoryUnavailable) || out != nil {
				t.Fatalf("post-upgrade append fabricated complete legacy evidence: rows=%d err=%v", len(out), err)
			}

			createSource(writer, freshID, now, now.Add(time.Hour))
			if out, err := read(project, freshID); err != nil || out == nil || len(out) != 0 {
				t.Fatalf("newly published source lacked a real empty witness: rows=%d err=%v", len(out), err)
			}
			if out, err := read(foreign, freshID); !errors.Is(err, insightstore.ErrNotFound) || out != nil {
				t.Fatalf("wrong project could read the source: rows=%d err=%v", len(out), err)
			}
			n := 3
			if lineage.paged {
				n = insightSourceHistoryPageSize + 1
			}
			type writeResult struct {
				replay bool
				err    error
			}
			start := make(chan writeResult, 2)
			for _, worker := range []*InsightExecutionWriter{writer, peerWriter} {
				go func() {
					replay, err := worker.CommitInsightExecution(ctx, freshID, hash(freshID), observation(1))
					start <- writeResult{replay: replay, err: err}
				}()
			}
			firstWrite, secondWrite := <-start, <-start
			if firstWrite.err != nil || secondWrite.err != nil || firstWrite.replay == secondWrite.replay {
				t.Fatalf("competing writes did not allocate one sequence: %+v %+v", firstWrite, secondWrite)
			}
			for i := 2; i <= n; i++ {
				commit(writer, freshID, i, false)
			}
			commit(peerWriter, freshID, n, true)
			if err := writer.sources.RevokeInsightSource(freshID, time.Now().UTC()); err != nil {
				t.Fatal(err)
			}
			out, err := read(project, freshID)
			if err != nil || len(out) != n {
				t.Fatalf("complete revoked history unavailable: rows=%d err=%v", len(out), err)
			}
			for index, fact := range out {
				expected := observation(index + 1)
				if fact.ID != insightHistoricalExecutionID(freshID, expected.ID) || fact.Value.ExternalExecutionID != expected.ExternalExecutionID ||
					fact.SourceID != freshID || fact.ProjectID != project || fact.UserID != owner.ID ||
					fact.Value.Usage[0].InputTokens != expected.Usage[0].InputTokens {
					t.Fatalf("wrong history sequence or execution identity at row %d", index)
				}
			}

			head, err := reader.readScopedSourceHead(ctx, project, freshID)
			if err != nil {
				t.Fatal(err)
			}
			first := observation(1)
			op, err := writer.readReceipt(ctx, head, insightExecutionRecordID, first.ID)
			if err != nil || op == (gocql.UUID{}) {
				t.Fatalf("fixture receipt unavailable: %v", err)
			}
			extra := "INSERT INTO " + writer.sources.authority +
				" (source_id,entry_kind,entry_id,project_id,operation_id) VALUES (?,?,?,?,?) IF NOT EXISTS"
			if applied, err := assignmentCAS(session, ctx, extra, freshID, insightExecutionRecordID, "orphan-receipt", project, op); err != nil || !applied {
				t.Fatalf("could not create orphaned fixture receipt: %t %v", applied, err)
			}
			if out, err := read(project, freshID); !errors.Is(err, errInsightSourceHistoryUnavailable) || out != nil {
				t.Fatalf("orphaned receipt escaped completeness verification: rows=%d err=%v", len(out), err)
			}
			remove := "DELETE FROM " + writer.sources.authority + " WHERE source_id=? AND entry_kind=? AND entry_id=? IF operation_id=?"
			if applied, err := assignmentCAS(session, ctx, remove, freshID, insightExecutionRecordID, "orphan-receipt", op); err != nil || !applied {
				t.Fatalf("could not remove orphaned fixture receipt: %t %v", applied, err)
			}
			change := "UPDATE " + writer.sources.authority + " SET payload=? WHERE source_id=? AND entry_kind=? AND entry_id=? IF operation_id=?"
			if applied, err := assignmentCAS(session, ctx, change, []byte("invalid digest"), freshID, insightExecutionRemoteID, first.ExternalExecutionID, op); err != nil || !applied {
				t.Fatalf("could not corrupt fixture receipt: %t %v", applied, err)
			}
			if out, err := read(project, freshID); !errors.Is(err, errInsightSourceHistoryUnavailable) || out != nil {
				t.Fatalf("changed receipt yielded an incomplete history: rows=%d err=%v", len(out), err)
			}

			if applied, err := assignmentCAS(session, ctx, remove, freshID, insightExecutionFact, op.String(), op); err != nil || !applied {
				t.Fatalf("could not remove the fixture observation: %t %v", applied, err)
			}
			if out, err := read(project, freshID); !errors.Is(err, errInsightSourceHistoryUnavailable) || out != nil {
				t.Fatalf("missing fact yielded partial rows against the source count: rows=%d err=%v", len(out), err)
			}
		})
	}
}
