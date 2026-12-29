package tracker

import (
	"fmt"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

func TestTAPDSyncAndDeduplicationRespectProjectBindings(t *testing.T) {
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const first, second, workspace = "tracker-project-a", "tracker-project-b", "10000000"
	for _, id := range []string{first, second} {
		if err := store.PutProject(domain.Project{ID: id, Name: id, TAPDWorkspaceID: workspace}); err != nil {
			t.Fatal(err)
		}
	}
	svc := NewService()
	record := tapdStory{ID: "1001", Name: "Project A title", Status: "new"}
	original, err := svc.upsertTAPDRecord(store, first, workspace, record, "requirement", 0, false)
	if err != nil {
		t.Fatal(err)
	}
	incorrect := record
	incorrect.Name = "Title from a different project"
	for _, manual := range []bool{false, true} {
		_, err := svc.upsertTAPDRecord(store, second, workspace, incorrect, "requirement", 0, manual)
		if failure, ok := apperr.As(err); !ok || failure.Kind != apperr.Conflict {
			t.Fatalf("cross-project refresh (manual=%t) returned %v, want conflict", manual, err)
		}
	}
	if stored, ok := store.Issue(original.ID); !ok || stored.ProjectID != first || stored.Title != record.Name {
		t.Fatalf("another project changed the original work item: %+v", stored)
	}

	// Old imports can already contain two local records with the same external
	// ID. Only a duplicate inside the same project may be pruned.
	localCopy := original
	localCopy.CreatedAt = original.CreatedAt.Add(time.Hour)
	localCopy.ID = "tracker-duplicate-a"
	foreignCopy := localCopy
	foreignCopy.ID, foreignCopy.ProjectID, foreignCopy.Title = "tracker-legacy-b", second, "Keep project B history"
	for _, issue := range []domain.Issue{localCopy, foreignCopy} {
		if err := store.PutIssue(issue); err != nil {
			t.Fatal(err)
		}
	}
	pruneDuplicateExternalIssues(store)
	if _, found := store.Issue(localCopy.ID); found {
		t.Fatal("same-project duplicate remained")
	}
	if persisted, found := store.Issue(foreignCopy.ID); !found || persisted.ProjectID != second || persisted.Title != foreignCopy.Title {
		t.Fatalf("cleanup removed or changed another project's history: %+v", persisted)
	}
	record.Name = "Refreshed in project A"
	refreshed, err := svc.upsertTAPDRecord(store, first, workspace, record, "requirement", 0, false)
	if err != nil || refreshed.ID != original.ID || refreshed.Title != record.Name {
		t.Fatalf("original binding no longer refreshes: %+v %v", refreshed, err)
	}
}

func TestTAPDReconciliationKeepsProjectAndWorkspaceBoundaries(t *testing.T) {
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const active, second, unconfigured = "tapd-active", "tapd-second", "tapd-unconfigured"
	const activeWorkspace, secondWorkspace, previousWorkspace = "41000000", "42000000", "43000000"
	for _, project := range []domain.Project{
		{ID: active, Name: active, TAPDWorkspaceID: activeWorkspace, TAPDIterationID: "active-iteration"},
		{ID: second, Name: second, TAPDWorkspaceID: secondWorkspace, TAPDIterationID: "second-iteration"},
		{ID: unconfigured, Name: unconfigured},
	} {
		if err := store.PutProject(project); err != nil {
			t.Fatal(err)
		}
	}

	svc := NewService()
	gateway := mockTAPDTaskGateway(t, func(tool string, args map[string]any) string {
		if tool == "stories_get" && args["workspace_id"] == activeWorkspace {
			return `{"count":1,"data":[{"id":"1001","name":"Current active story","status":"new"}]}`
		}
		return `{"count":0,"data":[]}`
	})
	t.Cleanup(gateway.Close)
	svc.Configure(domain.SyncConfig{TAPDMCPURL: gateway.URL})

	for _, item := range []struct {
		id, project, workspace, externalID string
	}{
		{"unconfigured-history", unconfigured, previousWorkspace, "1002"},
		{"previous-workspace-history", active, previousWorkspace, "1003"},
		{"active-stale", active, activeWorkspace, "1004"},
		{"second-stale-with-shared-remote-id", second, secondWorkspace, "1001"},
	} {
		issue := domain.Issue{ID: item.id, ProjectID: item.project, Source: "tapd", Kind: "requirement", Title: item.id,
			ExternalRef: &domain.ExternalRef{Source: "tapd", ExternalType: "requirement", ExternalID: item.externalID,
				ExternalURL: fmt.Sprintf("https://www.tapd.cn/%s/prong/stories/view/%s", item.workspace, item.externalID)}}
		if err := store.PutIssue(issue); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.PullAll(store); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"unconfigured-history", "previous-workspace-history"} {
		if _, exists := store.Issue(id); !exists {
			t.Fatalf("reconciliation removed unqueried record %s", id)
		}
	}
	for _, id := range []string{"active-stale", "second-stale-with-shared-remote-id"} {
		if _, exists := store.Issue(id); exists {
			t.Fatalf("reconciliation retained stale record %s", id)
		}
	}
	if issue, ok := store.Issue("tapd-1001"); !ok || issue.ProjectID != active || issue.Title != "Current active story" {
		t.Fatalf("active pool did not import its own current story: %+v", issue)
	}
}

func TestTAPDRepeatedSyncPreservesLocalStatus(t *testing.T) {
	for _, kind := range []string{"requirement", "bug", "task"} {
		t.Run(kind, func(t *testing.T) {
			store, err := repo.OpenTest()
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			svc := NewService()
			record := tapdStory{ID: "1001", Name: "original", Status: "new"}
			created, err := svc.upsertTAPDRecord(store, "platform", "10000000", record, kind, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			wantInitial := "backlog"
			if kind == "bug" {
				wantInitial = "todo"
			}
			if created.Status != wantInitial {
				t.Fatalf("initial status=%q, want %q", created.Status, wantInitial)
			}
			created.Status = "todo"
			created.AutomationState = "eligible"
			created.AppendOperation(domain.IssueOperation{Action: "update", Detail: "状态 待规划 → 待处理"})
			if err := store.PutIssue(created); err != nil {
				t.Fatal(err)
			}
			for _, remote := range []string{"new", "planned", "open", "done", "closed", "new"} {
				record.Status = remote
				record.Name = "refreshed-" + remote
				got, err := svc.upsertTAPDRecord(store, "platform", "10000000", record, kind, 0, false)
				if err != nil {
					t.Fatal(err)
				}
				if got.Status != "todo" || got.AutomationState != "eligible" || got.CloseSource != "" {
					t.Fatalf("remote %q changed local lifecycle: %+v", remote, got)
				}
				if got.Title != record.Name || got.ExternalRef.ExternalState != remote || len(got.Operations) != 1 {
					t.Fatalf("metadata or local audit trail lost: %+v", got)
				}
			}
		})
	}
}

func TestGongfengRepeatedSyncPreservesLocalStatus(t *testing.T) {
	// The MCP transport fixture returns the same payload for both state queries;
	// pullGongfengIssues deduplicates by IID just as it does for real pages.
	for _, remote := range []string{"opened", "closed"} {
		t.Run(remote, func(t *testing.T) {
			payload := fmt.Sprintf(`{"data":[{"id":10,"iid":7,"title":"refreshed","state":%q}]}`, remote)
			gateway := mockTAPDMultiGateway(t, payload, "", nil, nil)
			defer gateway.Close()
			store, err := repo.OpenTest()
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			issue := domain.Issue{
				ID: "gf-sync-7", ProjectID: "platform", RepositoryID: "repo-sync", Source: "gongfeng", Status: "backlog", AutomationState: "eligible",
				DeliveryState: "merged", DeliveryMRState: "closed",
				ExternalRef: &domain.ExternalRef{Source: "gongfeng", ExternalIID: 7, ExternalState: "opened"},
			}
			if err := store.PutIssue(issue); err != nil {
				t.Fatal(err)
			}
			svc := NewService()
			svc.Configure(domain.SyncConfig{GongfengMCPURL: gateway.URL})
			project, ok := store.Project("platform")
			if !ok {
				t.Fatal("platform fixture is missing")
			}
			// This gateway serves Gongfeng records only. Do not query the
			// default test project's TAPD pool against another provider.
			project.TAPDWorkspaceID, project.TAPDIterationID = "", ""
			if err := store.PutProject(project); err != nil {
				t.Fatal(err)
			}
			if err := store.PutRepository(domain.Repository{ID: "repo-sync", ProjectID: "platform", Provider: "gongfeng", GongfengProjectID: "test/repo"}); err != nil {
				t.Fatal(err)
			}
			if err := svc.PullAll(store); err != nil {
				t.Fatal(err)
			}
			got, _ := store.Issue(issue.ID)
			if got.Status != "backlog" || got.AutomationState != "eligible" || got.Title != "refreshed" || got.ExternalRef.ExternalState != remote {
				t.Fatalf("sync must preserve local status and refresh tracker metadata: %+v", got)
			}
		})
	}
}
