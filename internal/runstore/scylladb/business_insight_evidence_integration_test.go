// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBusinessInsightEvidenceUsesOneAuthorizedWindow(t *testing.T) {
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	_, session, keyspace := testScyllaCatalogWithReplication(t, replication)
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	base := installBusinessReportProjectCatalogPredecessor(t, ctx, session, keyspace, false)
	for _, apply := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
		ApplyBusinessReportProjectCatalog, ApplyBusinessReportIssueCatalog, ApplyInsightSourcesCatalog,
		ApplyInsightExecutionWriteCatalog, ApplyInsightSourceHistoryCatalog, ApplyInsightProjectHistoryCatalog,
	} {
		next, err := apply(ctx, session, keyspace)
		assertScyllaCatalogInstalled(t, next, base.Version+1, err)
		base = next
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	writer := openInsightWriteFixture(t, ctx, session, keyspace)
	reader := openInsightWriteFixture(t, ctx, peer, keyspace)
	selected, err := OpenBusinessReportScopesRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	history, err := NewInsightProjectHistoryRepo(reader, selected)
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := NewBusinessInsightEvidenceRepo(history)
	if err != nil {
		t.Fatal(err)
	}
	assignment, err := OpenBusinessDomainAssignmentsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	actor := func(name string) projectstore.BusinessReportActor {
		t.Helper()
		user, err := writer.sources.accounts.RefreshIdentity(domain.User{LoginName: name})
		if err != nil {
			t.Fatal(err)
		}
		return projectstore.BusinessReportActor{UserID: user.ID, LoginName: user.LoginName}
	}
	owner, viewer := actor("insight-report-owner"), actor("insight-report-viewer")
	const domainID, empty = "insight-assigned", "insight-empty"
	for _, id := range []string{domainID, empty} {
		if err := assignment.domains.PutBusinessDomain(domain.BusinessDomain{ID: id, Name: id, Active: true, ViewerIDs: []int64{viewer.UserID}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	const first, second, foreign = "insight-a", "insight-b", "insight-foreign"
	for i, id := range []string{first, second, foreign} {
		project := domain.Project{ID: id, Name: id, OwnerID: owner.UserID}
		if err := writer.sources.projects.PutProject(project); err != nil {
			t.Fatal(err)
		}
		if id == foreign {
			continue
		}
		op := fmt.Sprintf("b0510000-0000-4000-8000-%012d", i+1)
		if _, err := assignment.SetProjectBusinessDomain(ctx, BusinessDomainAssignmentRequest{
			ProjectID: id, TargetID: domainID, ActorID: owner.UserID, OwnerOnly: true, OperationID: op,
		}); err != nil {
			t.Fatal(err)
		}
	}
	timestamp := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	hash := func(id string) string { return insightPayloadDigest([]byte("fixture report source " + id)) }
	create := func(projectID, id string) {
		t.Helper()
		if err := writer.sources.CreateInsightSource(domain.InsightSource{ID: id, ProjectID: projectID, Name: id,
			CreatedAt: timestamp, ExpiresAt: timestamp.Add(time.Hour), UserMappings: map[string]int64{"owner": owner.UserID}}, hash(id)); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(source, id string, finished time.Time, replay bool) {
		t.Helper()
		value := domain.InsightExecution{ID: id, ExternalExecutionID: "external-" + id, Type: "workflow_execution",
			ExternalUserID: "owner", Workflow: domain.InsightWorkflow{ID: "fixture", Name: "Report Insight"},
			StartedAt: finished.Add(-time.Minute), FinishedAt: finished, Status: "succeeded",
			Usage: []domain.InsightUsage{{Provider: "fixture", Model: "test", InputTokens: 3, CostStatus: "unknown"}}}
		if duplicate, err := writer.CommitInsightExecution(ctx, source, hash(source), value); err != nil || duplicate != replay {
			t.Fatalf("unexpected observation write: duplicate=%t err=%v", duplicate, err)
		}
	}
	create(first, "source-a")
	create(second, "source-b")
	create(foreign, "source-foreign")
	from := timestamp.Add(-2 * time.Second)
	to := timestamp.Add(-time.Second)
	commit("source-a", "too-early", from.Add(-time.Millisecond), false)
	commit("source-a", "shared", from, false)
	commit("source-a", "shared", from, true)
	commit("source-b", "shared", to, false)
	commit("source-b", "too-late", to.Add(time.Millisecond), false)
	commit("source-foreign", "shared", from, false)
	if err := writer.sources.RevokeInsightSource("source-a", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	filter := domain.AnalyticsFilter{From: from, To: to, Grain: "day", TimeZone: "Asia/Shanghai"}
	selectedRows, err := evidence.ReadBusinessInsightEvidence(ctx, domainID, filter, viewer)
	if err != nil || len(selectedRows.External) != 2 || !slices.Equal(selectedRows.Filter.ProjectIDs, []string{first, second}) {
		t.Fatalf("wrong Insight project/window selection: rows=%d projects=%v err=%v", len(selectedRows.External), selectedRows.Filter.ProjectIDs, err)
	}
	left, right := selectedRows.External[0], selectedRows.External[1]
	if left.SourceID != "source-a" || right.SourceID != "source-b" || left.ID == right.ID ||
		left.UserID != owner.UserID || right.UserID != owner.UserID || left.Value.ExternalExecutionID != right.Value.ExternalExecutionID ||
		!left.Value.FinishedAt.Equal(from) || !right.Value.FinishedAt.Equal(to) {
		t.Fatal("inclusive receipt boundaries, source identity, or historical attribution were lost")
	}
	if out, err := evidence.ReadBusinessInsightEvidence(ctx, empty, filter, viewer); err != nil || out.External == nil || len(out.External) != 0 || out.Filter.ProjectIDs == nil {
		t.Fatalf("authorized empty Insight scope was not explicitly proven: %v", err)
	}
	if out, err := evidence.ReadBusinessInsightEvidence(ctx, domainID, filter, owner); !errors.Is(err, errBusinessReportDenied) || out.External != nil {
		t.Fatalf("project ownership bypassed the current business domain role: %v", err)
	}
	injected := filter
	injected.ProjectIDs = []string{foreign}
	if out, err := evidence.ReadBusinessInsightEvidence(ctx, domainID, injected, viewer); err == nil || out.External != nil {
		t.Fatal("a caller supplied its own business report projects")
	}

	scope, err := selected.readScope(ctx, domainID, viewer)
	if err != nil {
		t.Fatal(err)
	}
	limited := insightHistoryBudget{remainingRows: 3, remainingBytes: insightSourceHistoryMaxBytes}
	limitedWitnesses, err := evidence.captureProjectSources(ctx, scope.scope, &limited)
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := evidence.readWindow(ctx, limitedWitnesses, filter, &limited); !errors.Is(err, errBusinessInsightUnavailable) || rows != nil {
		t.Fatalf("project histories exceeded the shared receipt limit without failing closed: %v", err)
	}
	budget := insightHistoryBudget{remainingRows: insightSourceHistoryMaxRows, remainingBytes: insightSourceHistoryMaxBytes}
	witnesses, err := evidence.captureProjectSources(ctx, scope.scope, &budget)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := evidence.readWindow(ctx, witnesses, filter, &budget); err != nil {
		t.Fatal(err)
	}
	commit("source-b", "late-accepted", to, false)
	if err := evidence.revalidateProjectSources(ctx, witnesses); !errors.Is(err, errBusinessInsightUnavailable) {
		t.Fatalf("a change to the second project escaped the shared report bracket: %v", err)
	}

	// A receipt outside the requested interval still belongs to the same
	// authoritative history. Its loss cannot be hidden by filtering first.
	receipt := "UPDATE " + writer.sources.authority + " SET payload=? WHERE source_id=? AND entry_kind=? AND entry_id=? IF EXISTS"
	applyInsightRosterFixtureCAS(t, ctx, session, receipt, []byte("invalid-digest"), "source-b", insightExecutionRecordID, "too-late")
	if out, err := evidence.ReadBusinessInsightEvidence(ctx, domainID, filter, viewer); !errors.Is(err, errBusinessInsightUnavailable) || out.External != nil {
		t.Fatalf("out-of-window corruption returned partial Insight evidence: %v", err)
	}
}
