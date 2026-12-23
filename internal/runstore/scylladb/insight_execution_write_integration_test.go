// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/insightstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionInsightWriteFencesBothIDsAndSourceAccess(t *testing.T) {
	for _, lineage := range []struct {
		name        string
		withImports bool
	}{{name: "ordinary"}, {name: "issue-import", withImports: true}} {
		t.Run(lineage.name, func(t *testing.T) {
			replication := 1
			if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
				replication = 3
			}
			setup, session, keyspace := testScyllaCatalogWithReplication(t, replication)
			base := installBusinessReportProjectCatalogPredecessor(t, setup, session, keyspace, lineage.withImports)
			projectCatalog, err := ApplyBusinessReportProjectCatalog(setup, session, keyspace)
			assertScyllaCatalogInstalled(t, projectCatalog, base.Version+1, err)
			issueCatalog, err := ApplyBusinessReportIssueCatalog(setup, session, keyspace)
			assertScyllaCatalogInstalled(t, issueCatalog, projectCatalog.Version+1, err)
			sourceCatalog, err := ApplyInsightSourcesCatalog(setup, session, keyspace)
			assertScyllaCatalogInstalled(t, sourceCatalog, issueCatalog.Version+1, err)
			legacy := insightSourceFixture(t, setup, session, keyspace)
			if _, err := OpenInsightExecutionWriter(setup, session, keyspace, legacy); !errors.Is(err, errInsightExecutionWriteUnavailable) {
				t.Fatalf("source-only release offered an execution writer: %v", err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			owner, err := legacy.accounts.RefreshIdentity(domain.User{LoginName: "insight-execution-owner"})
			if err != nil {
				t.Fatal(err)
			}
			const project = "insight-execution-project"
			if err := legacy.projects.PutProject(domain.Project{ID: project, OwnerID: owner.ID, Name: project}); err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC().Truncate(time.Millisecond)
			const sourceID = "src-insight-execution"
			hash := fmt.Sprintf("%x", sha256.Sum256([]byte("disposable Insight execution fixture")))
			source := domain.InsightSource{ID: sourceID, ProjectID: project, Name: "Old Insight source",
				UserMappings: map[string]int64{"mapped": owner.ID}, CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
			if err := legacy.CreateInsightSource(source, hash); err != nil {
				t.Fatal(err)
			}

			db, plan, _, err := catalogConfiguration(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			plan, err = extendInsightExecutionWriteCatalogPlan(plan)
			if err != nil {
				t.Fatal(err)
			}
			step := plan[len(plan)-1]
			prepared, err := db.prepare(ctx, step)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.ensureColumnAddition(ctx, plan, step.Version, step.additions[0]); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenInsightExecutionWriter(ctx, session, keyspace, legacy); !errors.Is(err, errInsightExecutionWriteUnavailable) {
				t.Fatalf("prepared release offered an execution writer: %v", err)
			}
			installed, err := ApplyInsightExecutionWriteCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, installed, sourceCatalog.Version+1, err)
			if !slices.Equal(installed.History[:sourceCatalog.Version], sourceCatalog.History) ||
				installed.History[sourceCatalog.Version].BatchID != prepared.batch || hasMySQLIssueDispatchCatalog(installed) != lineage.withImports {
				t.Fatal("execution capability rewrote prerequisite history")
			}
			replay, err := ApplyInsightSourcesCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, replay, installed.Version, err)

			peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			first := openInsightWriteFixture(t, ctx, session, keyspace)
			second := openInsightWriteFixture(t, ctx, peer, keyspace)
			value := domain.InsightExecution{ID: "original-record", ExternalExecutionID: "external-workflow-run", Type: "workflow_execution",
				Workflow: domain.InsightWorkflow{ID: "daily-check", Name: "Daily check"}, ExternalUserID: "mapped", Status: "succeeded",
				StartedAt: now.Add(-time.Minute), FinishedAt: now, Usage: []domain.InsightUsage{{Provider: "fixture", Model: "test", InputTokens: 3, CostStatus: "unknown"}}}
			checkInsightWrites(t, ctx, first, second, source, hash, owner.ID, value)
		})
	}
}

func openInsightWriteFixture(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string) *InsightExecutionWriter {
	t.Helper()
	sources := insightSourceFixture(t, ctx, session, keyspace)
	writer, err := OpenInsightExecutionWriter(ctx, session, keyspace, sources)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := any(writer).(insightstore.Store); ok {
		t.Fatal("write capability must not claim project-wide execution reads")
	}
	return writer
}

func checkInsightWrites(t *testing.T, ctx context.Context, first, second *InsightExecutionWriter, source domain.InsightSource,
	hash string, owner int64, value domain.InsightExecution,
) {
	t.Helper()
	id := source.ID
	commit := func(candidate domain.InsightExecution, digest string, want error) {
		t.Helper()
		if duplicate, err := second.CommitInsightExecution(ctx, id, digest, candidate); duplicate || !errors.Is(err, want) {
			t.Fatalf("unexpected execution write result: duplicate=%t err=%v", duplicate, err)
		}
	}
	unmapped := value
	unmapped.ExternalUserID = "unmapped"
	commit(unmapped, hash, insightstore.ErrNotFound)
	commit(value, fmt.Sprintf("%x", sha256.Sum256([]byte("wrong disposable fixture"))), insightstore.ErrNotFound)

	type writeResult struct {
		duplicate bool
		err       error
	}
	results := make(chan writeResult, 2)
	for _, writer := range []*InsightExecutionWriter{first, second} {
		go func() {
			duplicate, err := writer.CommitInsightExecution(ctx, id, hash, value)
			results <- writeResult{duplicate, err}
		}()
	}
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.duplicate == b.duplicate {
		t.Fatalf("concurrent exact retries did not produce one commit and one replay: %+v %+v", a, b)
	}
	collision := value
	collision.ID = "another-record"
	commit(collision, hash, insightstore.ErrConflict)
	collision = value
	collision.ExternalExecutionID = "another-external-execution"
	commit(collision, hash, insightstore.ErrConflict)
	collision = value
	collision.Status = "failed"
	commit(collision, hash, insightstore.ErrConflict)

	head, clock, err := second.activeSource(ctx, id, hash)
	if err != nil || clock.intakeExpiryMS == nil {
		t.Fatalf("pre-existing source obtained no audited intake guard: %v", err)
	}
	op, err := second.readReceipt(ctx, head, insightExecutionRecordID, value.ID)
	if err != nil || op == (gocql.UUID{}) {
		t.Fatalf("original record receipt unavailable: %v", err)
	}
	fact, err := second.readExecutionFact(ctx, head, op)
	if err != nil || fact.userID != owner || fact.value.ExternalExecutionID != value.ExternalExecutionID || fact.value.Usage[0].InputTokens != 3 {
		t.Fatalf("immutable fact did not preserve execution identity and usage: %v", err)
	}

	// A partially lost receipt may never be repaired by replay or counted as
	// an exact duplicate. The sibling fact and original receipt are immutable.
	query := "DELETE FROM " + first.sources.authority + " WHERE source_id=? AND entry_kind=? AND entry_id=? IF operation_id=?"
	if applied, err := assignmentCAS(first.sources.session, ctx, query, id, insightExecutionRemoteID, value.ExternalExecutionID, op); err != nil || !applied {
		t.Fatalf("could not remove the exact fixture receipt: %t %v", applied, err)
	}
	commit(value, hash, errInsightExecutionWriteUnavailable)

	if err := first.sources.RevokeInsightSource(id, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	commit(value, hash, insightstore.ErrNotFound)
	stale := value
	stale.ID, stale.ExternalExecutionID = "post-revoke-record", "post-revoke-execution"
	payload, err := json.Marshal(stale)
	if err != nil {
		t.Fatal(err)
	}
	rejected, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := second.writeExecution(ctx, head, insightExecutionWrite{value: stale, payload: payload, userID: owner}, rejected); err != nil || applied {
		t.Fatalf("old source authorization passed the conditional write: %t %v", applied, err)
	}
	if op, err := second.readReceipt(ctx, head, insightExecutionRecordID, stale.ID); err != nil || op != (gocql.UUID{}) {
		t.Fatalf("failed conditional batch left a record receipt: %v", err)
	}

	expired := source
	expired.ID = "src-expired-insight-execution"
	expired.CreatedAt, expired.ExpiresAt = source.CreatedAt.Add(-2*time.Hour), source.CreatedAt.Add(-time.Hour)
	expiredHash := fmt.Sprintf("%x", sha256.Sum256([]byte("expired disposable fixture")))
	if err := first.sources.CreateInsightSource(expired, expiredHash); err != nil {
		t.Fatal(err)
	}
	expiredHead, err := first.sources.readSource(ctx, expired.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.prepareIntakeExpiry(ctx, expiredHead); err != nil {
		t.Fatal(err)
	}
	if applied, err := second.writeExecution(ctx, expiredHead, insightExecutionWrite{value: stale, payload: payload, userID: owner}, rejected); err != nil || applied {
		t.Fatalf("server-time expiry did not fence an otherwise current source: %t %v", applied, err)
	}
	if _, err := second.CommitInsightExecution(ctx, expired.ID, expiredHash, stale); !errors.Is(err, insightstore.ErrNotFound) {
		t.Fatalf("expired source did not fail authorization: %v", err)
	}
}
