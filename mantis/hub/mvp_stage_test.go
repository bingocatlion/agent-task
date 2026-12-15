package hub_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/openspecfile"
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

func TestDesktopWebDeliveryChecklistStageAndReceiptOnReimport(t *testing.T) {
	const name = "deliver-mantis-execution-desktop-web"
	source := filepath.Join("..", "..", "openspec", "changes", name, "tasks.md")
	raw, err := os.ReadFile(source)
	requireNoError(t, err)
	items, err := openspecfile.Parse(raw, false)
	requireNoError(t, err)
	const exercisedKey = "2.3"
	for _, item := range items {
		if item.Entry.Key == exercisedKey {
			raw[item.Marker] = ' '
		}
	}
	path := filepath.Join(t.TempDir(), "tasks.md")
	requireNoError(t, os.WriteFile(path, raw, 0600))
	entries := func() []hub.ImportEntry {
		t.Helper()
		data, err := os.ReadFile(path)
		requireNoError(t, err)
		items, err := openspecfile.Parse(data, false)
		requireNoError(t, err)
		out := make([]hub.ImportEntry, 0, len(items))
		for _, item := range items {
			out = append(out, item.Entry)
		}
		return out
	}
	stage := func(key string) hub.MVPStage {
		switch section, _, _ := strings.Cut(key, "."); {
		case section == "1":
			return hub.MVPStage{ID: "mvp-0", Name: "部署基线"}
		case section == "2" || key == "6.1":
			return hub.MVPStage{ID: "mvp-1", Name: "本地桌面"}
		case section == "3" || section == "4" || (section == "6" && key != "6.6"):
			return hub.MVPStage{ID: "mvp-2", Name: "团队双入口"}
		case section == "5":
			return hub.MVPStage{ID: "mvp-3", Name: "全量 SDK"}
		case section == "7" || key == "6.6":
			return hub.MVPStage{ID: "mvp-4", Name: "发布与恢复"}
		default:
			t.Fatalf("unmapped OpenSpec task %s", key)
			return hub.MVPStage{}
		}
	}

	f := newDispatchFixture(t)
	owner, err := f.store.Authenticate(t.Context(), dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	worker, err := f.store.Authenticate(t.Context(), f.token, dispatchOwner)
	requireNoError(t, err)
	base := stage("1.1")
	input := hub.ImportInput{Project: "demo", Change: name, MVPStage: &base,
		RequestID: "delivery-plan-import", Entries: entries()}
	rows, err := f.store.Import(t.Context(), owner, input)
	requireNoError(t, err)
	stableIDs := make(map[string]string, len(rows))
	for _, row := range rows {
		want := stage(row.SpecKey)
		stableIDs[row.SpecKey] = row.ID
		if want != base {
			_, err = f.store.SetMVPStage(t.Context(), owner, hub.StageAssignment{Project: "demo", Task: row.ID, Stage: want})
			requireNoError(t, err)
		}
	}
	claim, err := f.store.ClaimTask(t.Context(), worker, hub.ClaimTaskInput{Project: "demo", TaskID: stableIDs[exercisedKey]})
	requireNoError(t, err)
	if claim.MVPStage == nil || *claim.MVPStage != stage(exercisedKey) {
		t.Fatal("claim lost its explicit delivery stage")
	}
	handoff, err := f.store.Handoff(t.Context(), worker, hub.HandoffInput{LeaseInput: hub.LeaseInput{
		Project: "demo", TaskID: claim.ID, ClaimToken: claim.Token,
	}, ToStatus: "review", Note: "verified", RequestID: "delivery-plan-submit"})
	requireNoError(t, err)
	review := hub.ReviewInput{Project: "demo", TaskID: claim.ID, Verdict: "approve",
		ExpectedRevision: &handoff.Task.SubmissionRevision, RequestID: "delivery-plan-review"}
	_, err = f.store.Review(t.Context(), owner, review)
	requireNoError(t, err)
	pending, err := f.store.Pending(t.Context(), owner, "demo", name)
	requireNoError(t, err)
	written, err := openspecfile.Writeback(path, pending)
	requireNoError(t, err)
	if written != 1 {
		t.Fatalf("wrote %d checklist items for one approved task", written)
	}
	_, err = f.store.Acknowledge(t.Context(), owner, hub.SyncInput{Project: "demo", Change: name, Tasks: pending})
	requireNoError(t, err)

	input.RequestID, input.Entries = "delivery-plan-reimport", entries()
	rows, err = f.store.Import(t.Context(), owner, input)
	requireNoError(t, err)
	if len(rows) != len(stableIDs) {
		t.Fatal("reimport changed the task count")
	}
	for _, row := range rows {
		if row.ID != stableIDs[row.SpecKey] || row.MVPStage == nil || *row.MVPStage != stage(row.SpecKey) {
			t.Fatalf("reimport changed the identity or stage of %s", row.SpecKey)
		}
	}
	detail, err := f.store.GetTask(t.Context(), owner, "demo", claim.ID)
	requireNoError(t, err)
	if !detail.ReviewedDone || detail.Status != "done" || detail.SpecSyncStatus != "synced" {
		t.Fatalf("reimport lost approval or writeback receipt: %+v", detail)
	}
	_, err = f.store.Review(t.Context(), owner, review)
	requireNoError(t, err)
}
