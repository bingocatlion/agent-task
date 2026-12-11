package hub_test

import (
	"mantis.local/mantis/hub"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMVPStageImportAndClaim(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	one := hub.MVPStage{ID: "mvp-1", Name: "Core"}
	two := hub.MVPStage{ID: "mvp-2", Name: "Teams"}
	in := hub.ImportInput{Project: "demo", Change: "roadmap", RequestID: "import-roadmap", MVPStage: &one, Entries: []hub.ImportEntry{
		{Key: "2.1", Title: "First", Fingerprint: strings.Repeat("a", 64)},
		{Key: "2.2", Title: "Already checked", Done: true, Fingerprint: strings.Repeat("b", 64)}}}
	rows, err := f.store.Import(ctx, owner, in)
	requireNoError(t, err)
	if len(rows) != 2 || rows[0].MVPStage == nil || *rows[0].MVPStage != one {
		t.Fatal(rows)
	}
	cmd := hub.StageAssignment{Project: "demo", Task: rows[0].ID, Stage: two}
	f.request(t, http.MethodPost, "/mvp-stage", f.token, cmd, 403, nil)
	f.request(t, http.MethodPost, "/mvp-stage", dispatchOwner, cmd, 200, nil)
	in.RequestID = "second-import"
	in.MVPStage = nil
	rows, err = f.store.Import(ctx, owner, in)
	requireNoError(t, err)
	if *rows[0].MVPStage != two || *rows[1].MVPStage != one {
		t.Fatal(rows)
	}
	server := httptest.NewServer(f.server)
	defer server.Close()
	client := connect(t, server.URL, f.token)
	claim := exercise[*hub.Claim](t, client, "claim_task", map[string]string{"project": "demo", "task_id": rows[0].ID})
	if claim.MVPStage == nil || *claim.MVPStage != two {
		t.Fatal("MCP claim missing override")
	}
	groups := exercise[[]hub.StageProgress](t, client, "list_mvp_stages", map[string]string{"project": "demo"})
	if len(groups) != 3 {
		t.Fatal(groups)
	}
	for _, g := range groups {
		if g.Stage == nil {
			continue
		}
		if *g.Stage == one && (g.Total != 1 || g.Reviewed != 0) {
			t.Fatal("imported checkbox is not a Hub review", g)
		}
		if *g.Stage == two && (g.Total != 1 || g.Doing != 1) {
			t.Fatal("claim missing in progress", g)
		}
	}
	worker, err := f.store.Authenticate(ctx, f.token, dispatchOwner)
	requireNoError(t, err)
	_, err = f.store.Handoff(ctx, worker, hub.HandoffInput{LeaseInput: hub.LeaseInput{Project: "demo", TaskID: claim.ID, ClaimToken: claim.Token}, ToStatus: "review", Note: "done", RequestID: "stage-handoff"})
	requireNoError(t, err)
	rev := 1
	_, err = f.store.Review(ctx, owner, hub.ReviewInput{Project: "demo", TaskID: claim.ID, Verdict: "approve", ExpectedRevision: &rev, RequestID: "stage-review"})
	requireNoError(t, err)
	groups = exercise[[]hub.StageProgress](t, client, "list_mvp_stages", map[string]string{"project": "demo"})
	for _, g := range groups {
		if g.Stage != nil && *g.Stage == two && (g.Reviewed != 1 || g.Synced != 0) {
			t.Fatal("approved independently of writeback", g)
		}
	}
	pending, err := f.store.Pending(ctx, owner, "demo", "roadmap")
	requireNoError(t, err)
	count, err := f.store.Acknowledge(ctx, owner, hub.SyncInput{Project: "demo", Change: "roadmap", Tasks: pending})
	requireNoError(t, err)
	if count != 1 {
		t.Fatal("expected one new writeback", count)
	}
	groups = exercise[[]hub.StageProgress](t, client, "list_mvp_stages", map[string]string{"project": "demo"})
	for _, g := range groups {
		if g.Stage != nil && *g.Stage == two && (g.Reviewed != 1 || g.Synced != 1) {
			t.Fatal("confirmed writeback not reflected", g)
		}
	}
	f.request(t, http.MethodPost, "/mvp-stage", dispatchOwner, hub.StageAssignment{Project: "demo", Task: claim.ID, Inherit: true}, 200, nil)
	detail, err := f.store.GetTask(ctx, owner, "demo", claim.ID)
	requireNoError(t, err)
	if detail.MVPStage == nil || *detail.MVPStage != one {
		t.Fatal("did not restore inheritance")
	}
	in.RequestID = "import-roadmap"
	in.MVPStage = &two
	if _, err = f.store.Import(ctx, owner, in); err == nil {
		t.Fatal("same request ID changed import stage")
	}
}
