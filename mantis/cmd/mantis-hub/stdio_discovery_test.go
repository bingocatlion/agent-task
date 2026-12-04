package main

import (
	"database/sql"
	"encoding/json"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

// TestStdioProxy_RefreshesToolDiscovery follows role changes without restarting
// the actual stdin/stdout session. The child runs the CLI's stdio entrypoint.
func TestStdioProxy_RefreshesToolDiscovery(t *testing.T) {
	if address := os.Getenv("MANTIS_STDIO_FIXTURE_ADDRESS"); address != "" {
		if err := stdioProxy(t.Context(), []string{"-url", address}); err != nil {
			t.Fatal(err)
		}
		os.Exit(0)
	}

	ctx := t.Context()
	const ownerKey = "synthetic-stdio-fixture-owner-local-only"
	path := filepath.Join(t.TempDir(), "hub.db")
	store, err := hub.Open(path, hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner, err := store.Authenticate(ctx, ownerKey, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	agent, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "CLI Agent"})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewHandler(store, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()

	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStdioProxy_RefreshesToolDiscovery$")
	cmd.Env = append(os.Environ(), "MANTIS_STDIO_FIXTURE_ADDRESS="+server.URL, "MANTIS_TOKEN="+agent.Token)
	cmd.Stderr = os.Stderr
	client := mcp.NewClient(&mcp.Implementation{Name: "stdio-fixture", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := session.Close(); err != nil {
			t.Error(err)
		}
	}()

	hasWriteTool := func() bool {
		t.Helper()
		for tool, err := range session.Tools(ctx, nil) {
			if err != nil {
				t.Fatal(err)
			}
			if tool.Name == "next_task" {
				return true
			}
		}
		return false
	}
	if !hasWriteTool() {
		t.Fatal("initial Agent scope did not expose next_task")
	}
	initialized := session.InitializeResult()
	if initialized.Capabilities.Prompts == nil || initialized.Capabilities.Resources == nil ||
		!strings.Contains(initialized.Instructions, "hub-start") {
		t.Fatal("stdio did not advertise the Hub's context capabilities")
	}
	prompts, err := session.ListPrompts(ctx, nil)
	if err != nil || len(prompts.Prompts) != 2 {
		t.Fatalf("stdio did not forward prompt discovery: %v", err)
	}
	if resources, err := session.ListResources(ctx, nil); err != nil || len(resources.Resources) == 0 {
		t.Fatalf("stdio did not forward resource discovery: %v", err)
	}
	if templates, err := session.ListResourceTemplates(ctx, nil); err != nil || len(templates.ResourceTemplates) != 2 {
		t.Fatalf("stdio did not forward resource templates: %v", err)
	}
	if _, err := session.ReadResource(ctx, &mcp.ReadResourceParams{URI: "hub://project/demo/rules/codex"}); err != nil {
		t.Fatalf("stdio could not read the authorized rules: %v", err)
	}
	task, err := store.CreateTask(ctx, owner, hub.CreateTaskInput{Project: "demo", RequestID: "stdio-rules-task",
		TaskDraft: hub.TaskDraft{Title: "Resume with current rules"}})
	if err != nil {
		t.Fatal(err)
	}
	previous, err := store.Rules(ctx, owner, hub.RuleQuery{Project: "demo", Target: "codex", TaskID: task.ID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.PublishRule(ctx, owner, hub.RuleInput{Slug: "stdio-rules", Body: "Use the current project rules."}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BindRule(ctx, owner, hub.RuleBinding{Project: "demo", Slug: "stdio-rules"}); err != nil {
		t.Fatal(err)
	}
	updated, err := session.GetPrompt(ctx, &mcp.GetPromptParams{Name: "hub-resume", Arguments: map[string]string{
		"task": task.ID, "target": "codex", "known_rules_digest": previous.Digest,
	}})
	if err != nil {
		t.Fatal(err)
	}
	var resume struct {
		RuleStatus struct{ State string } `json:"rule_status"`
	}
	if len(updated.Messages) != 2 {
		t.Fatalf("stdio returned unexpected resume messages: %+v", updated.Messages)
	}
	details, ok := updated.Messages[1].Content.(*mcp.EmbeddedResource)
	if !ok || details.Resource == nil {
		t.Fatalf("stdio omitted the structured resume context: %+v", updated.Messages[1])
	}
	if err := json.Unmarshal([]byte(details.Resource.Text), &resume); err != nil || resume.RuleStatus.State != "out_of_date" {
		t.Fatalf("stdio did not forward the task rule change: %s (%v)", details.Resource.Text, err)
	}

	// Scope is edited directly only in the test's isolated SQLite database.
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	setScope := func(scope string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, "UPDATE agents SET scope=? WHERE id=?", scope, agent.ID); err != nil {
			t.Fatal(err)
		}
	}
	setScope("read")
	if hasWriteTool() {
		t.Fatal("stdio exposed stale next_task after the scope was reduced")
	}
	prompt, err := session.GetPrompt(ctx, &mcp.GetPromptParams{Name: "hub-start"})
	if err != nil || len(prompt.Messages) == 0 {
		t.Fatalf("stdio did not forward hub-start: %v", err)
	}
	msg, ok := prompt.Messages[0].Content.(*mcp.TextContent)
	if !ok || strings.Contains(msg.Text, "next_task") {
		t.Fatal("stdio prompt used stale Worker permission")
	}
	if _, err := session.ReadResource(ctx, &mcp.ReadResourceParams{URI: "hub://project/elsewhere/rules/codex"}); err == nil {
		t.Fatal("stdio proxy allowed a cross-project resource read")
	}
	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "next_task", Arguments: hub.ClaimInput{Project: "demo"}})
	if err != nil || !result.IsError {
		t.Fatalf("cached write tool should return a tool fault, got %v", err)
	}
	setScope("write")
	if !hasWriteTool() {
		t.Fatal("stdio did not refresh an expanded scope in the existing connection")
	}
}
