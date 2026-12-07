package hub_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

func TestMCPSession_ResumeReportsChangedEffectiveRules(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	worker := connect(t, server.URL, f.token)
	var task hub.Task
	f.request(t, "POST", "/tasks/create", dispatchOwner, hub.CreateTaskInput{Project: "demo", RequestID: "session-rules-task",
		TaskDraft: hub.TaskDraft{Title: "Review project rules"}}, http.StatusOK, &task)
	publish := func(body string) {
		t.Helper()
		f.request(t, "POST", "/rules", dispatchOwner, hub.RuleInput{Slug: "review", Body: body}, http.StatusOK, nil)
	}
	publish("Use the first checklist.")
	f.request(t, "POST", "/rules/bind", dispatchOwner, hub.RuleBinding{Project: "demo", Slug: "review"}, http.StatusOK, nil)
	type ruleStatus struct {
		Target string `json:"target"`
		Digest string `json:"rules_digest"`
		State  string `json:"state"`
	}
	resume := func(known string) (ruleStatus, string) {
		t.Helper()
		params := map[string]string{"task": task.ID, "target": "claude"}
		if known != "" {
			params["known_rules_digest"] = known
		}
		prompt, err := worker.GetPrompt(ctx, &mcp.GetPromptParams{Name: "hub-resume", Arguments: params})
		requireNoError(t, err)
		if len(prompt.Messages) != 2 {
			t.Fatalf("unexpected session prompt: %+v", prompt.Messages)
		}
		var data struct {
			RuleStatus ruleStatus `json:"rule_status"`
		}
		requireNoError(t, json.Unmarshal([]byte(prompt.Messages[1].Content.(*mcp.EmbeddedResource).Resource.Text), &data))
		return data.RuleStatus, prompt.Messages[0].Content.(*mcp.TextContent).Text
	}
	first, _ := resume("")
	if first.Target != "claude" || first.Digest == "" || first.State != "unverified" {
		t.Fatalf("initial session did not expose its rule baseline: %+v", first)
	}
	publish("Use the revised checklist.")
	changed, message := resume(first.Digest)
	if changed.State != "out_of_date" || changed.Digest == first.Digest || !strings.Contains(message, "Rules changed") {
		t.Fatalf("same MCP session did not report updated rules: %+v %s", changed, message)
	}
	current, message := resume(changed.Digest)
	if current.State != "current" || current.Digest != changed.Digest || strings.Contains(message, "Rules changed") {
		t.Fatalf("updated baseline did not clear the warning: %+v %s", current, message)
	}
	rules, err := call[hub.EffectiveRules](ctx, worker, "get_rules", hub.RuleQuery{Project: "demo", TaskID: task.ID, Target: "claude"})
	requireNoError(t, err)
	if rules.Digest != current.Digest || !strings.Contains(rules.Content, "revised checklist") {
		t.Fatal("resume baseline did not match the task rules the Agent can reload")
	}
}

func TestMCPSession_ClaimAndHeartbeatReportRuleChangesWithoutBreakingLease(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	worker := connect(t, server.URL, f.token)
	var task hub.Task
	f.request(t, "POST", "/tasks/create", dispatchOwner, hub.CreateTaskInput{Project: "demo", RequestID: "heartbeat-rules-task",
		TaskDraft: hub.TaskDraft{Title: "Continue with current rules", Priority: 1}}, http.StatusOK, &task)
	f.request(t, "POST", "/rules", dispatchOwner, hub.RuleInput{Slug: "heartbeat-rules", Body: "First checklist."}, http.StatusOK, nil)
	f.request(t, "POST", "/rules/bind", dispatchOwner, hub.RuleBinding{Project: "demo", Slug: "heartbeat-rules"}, http.StatusOK, nil)
	claimInput := map[string]string{"project": "demo", "change": task.Change, "request_id": "heartbeat-rules-claim", "rules_target": "cursor"}
	claim, err := call[map[string]any](ctx, worker, "next_task", claimInput)
	requireNoError(t, err)
	previous, ok := claim["rules_digest"].(string)
	if !ok || previous == "" || claim["rules_target"] != "cursor" || claim["id"] != task.ID {
		t.Fatalf("next_task did not return the rules digest for Cursor")
	}
	f.request(t, "POST", "/rules", dispatchOwner, hub.RuleInput{Slug: "heartbeat-rules", Body: "Updated checklist."}, http.StatusOK, nil)
	beatInput := map[string]any{"project": "demo", "task_id": claim["id"], "claim_token": claim["claim_token"],
		"lease_generation": claim["lease_generation"], "rules_target": "cursor", "known_rules_digest": previous}
	beat, err := call[map[string]any](ctx, worker, "heartbeat", beatInput)
	requireNoError(t, err)
	if beat["rules_changed"] != true || beat["rules_digest"] == previous || beat["status"] != "doing" {
		t.Fatal("heartbeat did not report the updated rules and preserve the lease")
	}
	claimInput["known_rules_digest"] = previous
	replay, err := call[map[string]any](ctx, worker, "next_task", claimInput)
	requireNoError(t, err)
	if replay["claim_token"] != claim["claim_token"] || replay["rules_changed"] != true || replay["rules_digest"] != beat["rules_digest"] {
		t.Fatal("rechecking rules on a claim replay altered the lease or used an old digest")
	}
	beatInput["known_rules_digest"] = beat["rules_digest"]
	var current map[string]any
	f.request(t, "POST", "/tasks/heartbeat", f.token, beatInput, http.StatusOK, &current)
	if current["rules_changed"] != false || current["rules_digest"] != beat["rules_digest"] {
		t.Fatalf("updated digest did not clear the rule notification")
	}
	beatInput["request_id"] = "keyed-heartbeat"
	keyed, err := call[map[string]any](ctx, worker, "heartbeat", beatInput)
	requireNoError(t, err)
	delete(beatInput, "request_id")
	f.request(t, "PUT", "/rule-overrides", dispatchOwner, map[string]any{"project": "demo", "logical_path": "broken.md",
		"expected_version": 0, "body": "Use {{ missing_value }} before continuing."}, http.StatusOK, nil)
	now := time.UnixMilli(f.now.Add(time.Minute.Milliseconds())).UTC()
	broken, err := call[map[string]any](ctx, worker, "heartbeat", beatInput)
	requireNoError(t, err)
	problem, ok := broken["rules_error"].(map[string]any)
	if !ok || problem["code"] != "RULE_TEMPLATE" || broken["status"] != "doing" ||
		broken["lease_until"] != now.Add(hub.DefaultLease).Format(time.RFC3339Nano) {
		t.Fatal("the heartbeat lost the lease or silently ignored a rule template error")
	}
	beatInput["request_id"] = "keyed-heartbeat"
	replayedHeartbeat, err := call[map[string]any](ctx, worker, "heartbeat", beatInput)
	requireNoError(t, err)
	replayedProblem, ok := replayedHeartbeat["rules_error"].(map[string]any)
	if !ok || replayedProblem["code"] != "RULE_TEMPLATE" || replayedHeartbeat["lease_until"] != keyed["lease_until"] {
		t.Fatal("the keyed heartbeat did not keep its lease receipt while reading current rule status")
	}
}

func TestMCPSession_PromptsResourcesAndSnapshotHistory(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	reader, err := f.store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "MCP context reader", Scope: "read"})
	requireNoError(t, err)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	client, worker, manager := connect(t, server.URL, reader.Token), connect(t, server.URL, f.token), connect(t, server.URL, dispatchOwner)
	if result := client.InitializeResult(); !strings.Contains(result.Instructions, "hub-start") ||
		result.Capabilities.Prompts == nil || result.Capabilities.Resources == nil {
		t.Fatal("initialize omitted session instructions or context capabilities")
	}
	other, err := call[hub.Project](ctx, manager, "create_project", hub.Project{ID: "other"})
	requireNoError(t, err)
	if other.ID != "other" {
		t.Fatal("project registration did not use the existing Hub service")
	}
	_, err = call[hub.Project](ctx, client, "create_project", hub.Project{ID: "forbidden"})
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("read credential could create a project: %v", err)
	}
	previewInput := hub.PlanBundleInput{
		Project: "demo", Change: "mcp-guide", Goal: "Document the refund workflow", RequestID: "mcp-preview-once",
		Files: map[string]string{"tasks.md": "# Checklist\n- [ ] 1.1 Review the guide\n", "design.md": "# Verified design\n"},
	}
	preview, err := call[hub.PlanImportPreview](ctx, manager, "preview_openspec", previewInput)
	requireNoError(t, err)
	_, err = call[hub.PlanImportResult](ctx, manager, "apply_openspec", hub.ApplyPlanBundleInput{
		Project: "demo", Change: "mcp-guide", ImportID: preview.ImportID, ManifestSHA256: preview.ManifestSHA256,
		ExpectedPlanVersion: &preview.ExpectedPlanVersion,
	})
	requireNoError(t, err)
	wrongVersion := preview.ExpectedPlanVersion + 1
	_, err = call[hub.PlanImportResult](ctx, manager, "apply_openspec", hub.ApplyPlanBundleInput{
		Project: "demo", Change: "mcp-guide", ImportID: preview.ImportID, ManifestSHA256: preview.ManifestSHA256,
		ExpectedPlanVersion: &wrongVersion,
	})
	if hub.PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("MCP accepted changed publication replay: %v", err)
	}
	pending, err := call[[]hub.PlanImportConflict](ctx, manager, "list_openspec_import_conflicts", hub.PlanImportHistoryInput{
		Project: "demo", Change: "mcp-guide",
	})
	if err != nil || len(pending) != 0 {
		t.Fatalf("MCP replay entered the OpenSpec review queue: %+v (%v)", pending, err)
	}
	replayed, err := call[hub.PlanImportPreview](ctx, manager, "preview_openspec", previewInput)
	requireNoError(t, err)
	if replayed.ImportID != preview.ImportID || replayed.ManifestSHA256 != preview.ManifestSHA256 || replayed.ExpectedPlanVersion != 0 {
		t.Fatalf("MCP did not return the original preview: %+v", replayed)
	}
	_, err = call[hub.PlanImportPreview](ctx, client, "preview_openspec", previewInput)
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("a read credential replayed a restricted preview: %v", err)
	}
	previewInput.Goal = "Different plan goal"
	_, err = call[hub.PlanImportPreview](ctx, manager, "preview_openspec", previewInput)
	if hub.PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("MCP accepted a changed bundle with the original request ID: %v", err)
	}
	changes, err := call[[]hub.Plan](ctx, client, "list_changes", map[string]string{"project": "demo"})
	requireNoError(t, err)
	if !slices.ContainsFunc(changes, func(plan hub.Plan) bool { return plan.Change == "mcp-guide" }) {
		t.Fatal("scoped change discovery did not include the applied preview")
	}
	coordinates := map[string]string{"project": "demo", "change": "mcp-guide"}
	plan, err := call[hub.Plan](ctx, client, "get_change", coordinates)
	requireNoError(t, err)
	if plan.Goal != "Document the refund workflow" || plan.TaskCount != 1 {
		t.Fatalf("wrong scoped change projection: %+v", plan)
	}
	doc, err := call[hub.Document](ctx, client, "get_document", hub.DocumentRef{
		DocumentScope: hub.DocumentScope{Project: "demo", Change: plan.Change}, Name: "design.md",
	})
	requireNoError(t, err)
	if doc.Version != 1 || string(doc.Content) != "# Verified design\n" {
		t.Fatal("planned source document was not visible at the published version")
	}
	_, err = call[[]hub.PendingTask](ctx, client, "spec_sync_pending", coordinates)
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("a read credential could read restricted writeback coordinates: %v", err)
	}
	for project, content := range map[string]string{"demo": "Follow the committed checklist.", "other": "private rules should remain isolated"} {
		slug := project + "-rules"
		_, err = call[hub.Rule](ctx, manager, "publish_rule", hub.RuleInput{Slug: slug, Body: content})
		requireNoError(t, err)
		_, err = call[hub.RuleBinding](ctx, manager, "bind_rule", hub.RuleBinding{Project: project, Slug: slug})
		requireNoError(t, err)
	}
	var prompts []string
	for prompt, err := range client.Prompts(ctx, nil) {
		requireNoError(t, err)
		prompts = append(prompts, prompt.Name)
	}
	if !slices.Contains(prompts, "hub-start") || !slices.Contains(prompts, "hub-resume") {
		t.Fatalf("discoverable prompts = %v", prompts)
	}
	var resources []string
	for resource, err := range client.Resources(ctx, nil) {
		requireNoError(t, err)
		resources = append(resources, resource.URI)
	}
	if !slices.Contains(resources, "hub://guide/session") {
		t.Fatalf("missing static start guide: %v", resources)
	}
	var templates []string
	for template, err := range client.ResourceTemplates(ctx, nil) {
		requireNoError(t, err)
		templates = append(templates, template.URITemplate)
	}
	if !slices.Contains(templates, "hub://project/{project}/rules/{target}") ||
		!slices.Contains(templates, "hub://project/{project}/tasks/{task}/resume") {
		t.Fatalf("missing resource templates: %v", templates)
	}
	start, err := client.GetPrompt(ctx, &mcp.GetPromptParams{Name: "hub-start", Arguments: map[string]string{"target": "cursor"}})
	requireNoError(t, err)
	text, err := json.Marshal(start)
	requireNoError(t, err)
	if !strings.Contains(string(text), "hub://project/demo/rules/cursor") || !strings.Contains(string(text), "demo-rules@1") ||
		strings.Contains(string(text), "next_task") {
		t.Fatalf("unexpected read-only start context: %s", text)
	}
	_, err = client.GetPrompt(ctx, &mcp.GetPromptParams{Name: "hub-start", Arguments: map[string]string{"project": "other"}})
	if err == nil {
		t.Fatal("read credential resolved another project's start prompt")
	}
	rules, err := client.ReadResource(ctx, &mcp.ReadResourceParams{URI: "hub://project/demo/rules/cursor"})
	requireNoError(t, err)
	if len(rules.Contents) != 1 || !strings.Contains(rules.Contents[0].Text, "Follow the committed checklist.") ||
		!strings.Contains(rules.Contents[0].Text, "alwaysApply: true") {
		t.Fatalf("wrong resolved rules: %+v", rules.Contents)
	}
	for _, uri := range []string{"hub://project/other/rules/cursor", "hub://project/demo/rules/cursor?project=other",
		"hub://project/demo/rules/%252e%252e"} {
		if _, err := client.ReadResource(ctx, &mcp.ReadResourceParams{URI: uri}); err == nil {
			t.Fatalf("unexpected successful resource read: %s", uri)
		}
	}

	task, err := call[hub.Task](ctx, worker, "create_task", hub.CreateTaskInput{
		Project: "demo", RequestID: "mcp-session-task", TaskDraft: hub.TaskDraft{Title: "Context fixture"},
	})
	requireNoError(t, err)
	lease, err := call[hub.Claim](ctx, worker, "claim_task", hub.ClaimTaskInput{Project: "demo", TaskID: task.ID, RequestID: "mcp-session-claim"})
	requireNoError(t, err)
	for _, branch := range []string{"feature/previous", "feature/current"} {
		_, err = call[hub.TaskDetail](ctx, worker, "save_snapshot", hub.SnapshotInput{LeaseInput: hub.LeaseInput{
			Project: "demo", TaskID: task.ID, ClaimToken: lease.Token,
		}, Snapshot: hub.Snapshot{NextStep: "Run focused tests", Branch: branch, Summary: "fixture body with " + lease.Token}})
		requireNoError(t, err)
	}
	var snapshot struct {
		Version  int          `json:"version"`
		Snapshot hub.Snapshot `json:"snapshot"`
	}
	snapshot, err = call[struct {
		Version  int          `json:"version"`
		Snapshot hub.Snapshot `json:"snapshot"`
	}](ctx, client, "get_latest_snapshot", map[string]any{"project": "demo", "task_id": task.ID})
	requireNoError(t, err)
	if snapshot.Version != 2 || snapshot.Snapshot.Branch != "feature/current" ||
		!strings.Contains(snapshot.Snapshot.Summary, "[REDACTED]") || strings.Contains(snapshot.Snapshot.Summary, lease.Token) {
		t.Fatal("latest snapshot was missing or still contained the lease credential")
	}
	page, err := call[map[string]any](ctx, client, "list_snapshots", map[string]any{"project": "demo", "task_id": task.ID, "limit": 1})
	requireNoError(t, err)
	rawPage, err := json.Marshal(page)
	requireNoError(t, err)
	if !strings.Contains(string(rawPage), "feature/current") || !strings.Contains(string(rawPage), `"next_before_version":2`) ||
		strings.Contains(string(rawPage), "fixture body") {
		t.Fatalf("snapshot page must contain bounded metadata and paging coordinates: %s", rawPage)
	}
	prior, err := call[hub.TaskSnapshotPage](ctx, client, "list_snapshots", map[string]any{"project": "demo", "task_id": task.ID, "before_version": 2})
	requireNoError(t, err)
	if len(prior.Items) != 1 || prior.Items[0].Version != 1 || prior.Items[0].Branch != "feature/previous" || prior.NextBeforeVersion != 0 {
		t.Fatalf("snapshot paging did not preserve earlier version: %+v", prior)
	}
	uri := "hub://project/demo/tasks/" + task.ID + "/resume"
	contextResult, err := client.ReadResource(ctx, &mcp.ReadResourceParams{URI: uri})
	requireNoError(t, err)
	if len(contextResult.Contents) != 1 || !strings.Contains(contextResult.Contents[0].Text, "feature/current") ||
		strings.Contains(contextResult.Contents[0].Text, lease.Token) {
		t.Fatal("resume resource did not return authorized checkpoint data")
	}
	resume, err := worker.GetPrompt(ctx, &mcp.GetPromptParams{Name: "hub-resume", Arguments: map[string]string{"task": task.ID}})
	requireNoError(t, err)
	raw, err := json.Marshal(resume)
	requireNoError(t, err)
	if !strings.Contains(string(raw), "prepare_resume") || !strings.Contains(string(raw), "feature/current") ||
		strings.Contains(string(raw), lease.Token) {
		t.Fatal("resume did not supply the authorized task context without credentials")
	}
	requireNoError(t, f.store.RevokeAgent(ctx, owner, reader.ID))
	if _, err := client.ReadResource(ctx, &mcp.ReadResourceParams{URI: uri}); err == nil {
		t.Fatal("cached resource still readable after revocation")
	}
}
