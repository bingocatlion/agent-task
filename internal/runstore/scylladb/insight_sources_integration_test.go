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
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/insightstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionInsightSourceRegistryPreservesCatalogLineages(t *testing.T) {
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
			projects, err := ApplyBusinessReportProjectCatalog(setup, session, keyspace)
			assertScyllaCatalogInstalled(t, projects, base.Version+1, err)
			issues, err := ApplyBusinessReportIssueCatalog(setup, session, keyspace)
			assertScyllaCatalogInstalled(t, issues, projects.Version+1, err)
			legacy := openBusinessReportIssueFixture(t, setup, session, keyspace)
			if _, err := OpenInsightSourcesRepo(setup, session, keyspace, legacy.projects, legacy.accounts); !errors.Is(err, errInsightSourceUnavailable) {
				t.Fatalf("an unaudited catalog offered credentials: %v", err)
			}

			db, plan, _, err := catalogConfiguration(setup, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			plan, err = extendInsightSourcesCatalogPlan(plan)
			if err != nil {
				t.Fatal(err)
			}
			step := plan[len(plan)-1]
			prepared, err := db.prepare(setup, step)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.ensureTable(setup, step.tables[0], step.statements[0]); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenInsightSourcesRepo(setup, session, keyspace, legacy.projects, legacy.accounts); !errors.Is(err, errInsightSourceUnavailable) {
				t.Fatalf("a partially installed catalog offered credentials: %v", err)
			}
			installed, err := ApplyInsightSourcesCatalog(setup, session, keyspace)
			assertScyllaCatalogInstalled(t, installed, issues.Version+1, err)
			if !slices.Equal(installed.History[:issues.Version], issues.History) ||
				installed.History[issues.Version].BatchID != prepared.batch || hasMySQLIssueDispatchCatalog(installed) != lineage.withImports {
				t.Fatal("Insight source upgrade modified its predecessor or lost its prepared receipt")
			}
			replay, err := ApplyBusinessReportIssueCatalog(setup, session, keyspace)
			assertScyllaCatalogInstalled(t, replay, installed.Version, err)
			if !slices.Equal(installed.History, replay.History) {
				t.Fatal("replaying an older catalog upgrade modified its successor")
			}

			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			left := insightSourceFixture(t, ctx, session, keyspace)
			right := insightSourceFixture(t, ctx, peer, keyspace)
			checkScyllaInsightSourceRegistry(t, ctx, left, right)
		})
	}
}

func insightSourceFixture(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string) *InsightSourcesRepo {
	t.Helper()
	issueRepo := openBusinessReportIssueFixture(t, ctx, session, keyspace)
	if issueRepo.reportCatalog == nil || issueRepo.projects.reportIssues == nil {
		t.Fatal("the Insight successor disabled its predecessor's Issue coverage")
	}
	repo, err := OpenInsightSourcesRepo(ctx, session, keyspace, issueRepo.projects, issueRepo.accounts)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := any(repo).(insightstore.Store); ok {
		t.Fatal("the source registry must not be usable as an execution store")
	}
	return repo
}

func checkScyllaInsightSourceRegistry(t *testing.T, ctx context.Context, writer, reader *InsightSourcesRepo) {
	t.Helper()
	owner, err := writer.accounts.RefreshIdentity(domain.User{LoginName: "insight-source-owner"})
	if err != nil {
		t.Fatal(err)
	}
	outsider, err := writer.accounts.RefreshIdentity(domain.User{LoginName: "insight-source-outsider"})
	if err != nil {
		t.Fatal(err)
	}
	const project, foreign = "insight-source-project", "insight-source-foreign"
	for _, id := range []string{project, foreign} {
		if err := writer.projects.PutProject(domain.Project{ID: id, OwnerID: owner.ID, Name: id}); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	source := domain.InsightSource{ID: "src-insight-fixture", ProjectID: project, Name: "Insight source",
		CreatedAt: now, ExpiresAt: now.Add(time.Hour), UserMappings: map[string]int64{"user": owner.ID}, TokenPrefix: "afi_fixture"}
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte("disposable fixture token")))
	expectInactive := func(digest string, at time.Time) {
		t.Helper()
		if value, err := reader.ActiveInsightSource(digest, at); !errors.Is(err, insightstore.ErrNotFound) || value.ID != "" {
			t.Fatalf("inactive source lookup returned a source: %v", err)
		}
	}
	unmapped := source
	unmapped.UserMappings = map[string]int64{"outside": outsider.ID}
	if err := writer.CreateInsightSource(unmapped, hash); !errors.Is(err, errInsightSourceInvalid) {
		t.Fatalf("nonmember mapping was accepted: %v", err)
	}

	// Simulate interruption after digest and project candidate staging. Only
	// the exact creation can finish publication and the pending source grants
	// no access even though both discovery indexes are already visible.
	payload, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := writer.reserveInsightSource(ctx, source, payload, hash)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.reserveInsightSourceHash(ctx, reservation); err != nil {
		t.Fatal(err)
	}
	if err := writer.prepareInsightSourceProject(ctx, project, source.ID); err != nil {
		t.Fatal(err)
	}
	expectInactive(hash, now)
	if list, err := reader.InsightSources(project); err != nil || len(list) != 0 {
		t.Fatalf("staged source entered the management list: %d %v", len(list), err)
	}
	if value, err := reader.InsightSource(source.ID); !errors.Is(err, insightstore.ErrNotFound) || value.ID != "" {
		t.Fatalf("staged source entered point lookup: %v", err)
	}
	if err := reader.CreateInsightSource(source, hash); err != nil {
		t.Fatal(err)
	}
	active, err := writer.ActiveInsightSource(hash, now)
	if err != nil || active.ID != source.ID || active.UserMappings["user"] != owner.ID || active.TokenPrefix != source.TokenPrefix {
		t.Fatalf("valid source unavailable from second session: %v", err)
	}
	expectInactive(hash, source.ExpiresAt)
	expectInactive("raw-unhashed-input", now)

	collision := source
	collision.ID, collision.ProjectID = "src-insight-collision", foreign
	if err := writer.CreateInsightSource(collision, strings.ToUpper(hash)); !errors.Is(err, insightstore.ErrConflict) {
		t.Fatalf("same digest in a different project was accepted: %v", err)
	}
	otherHash := fmt.Sprintf("%x", sha256.Sum256([]byte("disposable second fixture token")))
	if err := writer.CreateInsightSource(source, otherHash); !errors.Is(err, insightstore.ErrConflict) {
		t.Fatalf("same source ID with a different digest was accepted: %v", err)
	}
	if err := reader.CreateInsightSource(collision, otherHash); err != nil {
		t.Fatalf("known hash conflict left an ID reservation: %v", err)
	}
	if list, err := reader.InsightSources(foreign); err != nil || len(list) != 1 || list[0].ID != collision.ID {
		t.Fatalf("project listing mixed credential scopes: %d %v", len(list), err)
	}
	firstRevocation := now.Add(time.Minute)
	if err := writer.RevokeInsightSource(source.ID, firstRevocation); err != nil {
		t.Fatal(err)
	}
	if err := reader.RevokeInsightSource(source.ID, firstRevocation.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	expectInactive(hash, now)
	historical, err := reader.InsightSource(source.ID)
	if err != nil || historical.RevokedAt == nil || !historical.RevokedAt.Equal(firstRevocation) {
		t.Fatalf("source history did not preserve initial revocation: %v", err)
	}
	if err := reader.CreateInsightSource(source, hash); !errors.Is(err, insightstore.ErrConflict) {
		t.Fatalf("original creation replay could overwrite revocation: %v", err)
	}

	// An index row alone must never disclose a source owned by a different
	// project. Simulate corruption in the second project's candidate list.
	if err := writer.prepareInsightSourceProject(ctx, foreign, source.ID); err != nil {
		t.Fatal(err)
	}
	if list, err := reader.InsightSources(foreign); !errors.Is(err, errInsightSourceUnavailable) || list != nil {
		t.Fatalf("cross-project discovery returned partial or foreign source metadata: %d %v", len(list), err)
	}
}
