package hub_test

import (
	"encoding/json"
	"net/http/httptest"
	"slices"
	"sort"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

// TestMCPDiscovery_UsesAuthenticatedScope checks the wire contract for each
// caller and a direct invocation of a tool that a client may have cached.
func TestMCPDiscovery_UsesAuthenticatedScope(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	reader, err := f.store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Observer", Scope: "read"})
	requireNoError(t, err)
	admin, err := f.store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Admin Agent", Scope: "admin"})
	requireNoError(t, err)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)

	for _, tc := range []struct {
		name, bearer string
		want, hidden []string
	}{
		{"reader", reader.Token, []string{"whoami", "get_document", "list_tasks"}, []string{"next_task", "claim_task", "handoff", "put_document", "memory_put", "review_task"}},
		{"worker", f.token, []string{"whoami", "next_task", "claim_task", "handoff", "memory_put"}, []string{"review_task"}},
		{"admin-agent", admin.Token, []string{"whoami", "claim_task", "put_document"}, []string{"review_task"}},
		{"owner", dispatchOwner, []string{"whoami", "review_task", "put_document", "memory_put"}, []string{"next_task", "claim_task", "save_snapshot", "handoff"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := connect(t, server.URL, tc.bearer)
			names := make(map[string]bool)
			for tool, err := range client.Tools(t.Context(), &mcp.ListToolsParams{}) {
				requireNoError(t, err)
				names[tool.Name] = true
			}
			for _, name := range tc.want {
				if !names[name] {
					t.Errorf("authorized tool %s missing", name)
				}
			}
			for _, name := range tc.hidden {
				if names[name] {
					t.Errorf("unauthorized tool %s visible", name)
				}
			}
		})
	}
	client := connect(t, server.URL, reader.Token)
	_, err = call[*hub.Claim](ctx, client, "next_task", hub.ClaimInput{Project: "demo"})
	if code := hub.PublicFault(err).Code; code != "FORBIDDEN" {
		t.Fatalf("cached invocation returned %s, want FORBIDDEN", code)
	}
	requireNoError(t, f.store.RevokeAgent(ctx, owner, reader.ID))
	if _, err := client.ListTools(ctx, nil); err == nil {
		t.Fatal("revoked credential was allowed to refresh tools/list")
	}
}

func TestMCPEnrollmentReplaysWithoutAnAgentName(t *testing.T) {
	f := newDispatchFixture(t)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	client := connect(t, server.URL, dispatchOwner)
	ctx := t.Context()
	for _, tool := range []string{"admin_create_enrollment", "admin_create_approval_enrollment"} {
		input := map[string]string{"project": "demo", "scope": "read", "request_id": tool}
		issued, err := call[hub.EnrollCode](ctx, client, tool, input)
		requireNoError(t, err)
		// Older direct MCP clients supplied a name before the code was redeemed.
		input["name"] = "Legacy client"
		replayed, err := call[hub.EnrollCode](ctx, client, tool, input)
		requireNoError(t, err)
		if issued.Code == "" || issued.Code != replayed.Code || !issued.Expires.Equal(replayed.Expires) {
			t.Fatal("MCP did not return the original unused invitation")
		}
	}
}

// TestMCPToolFault_UsesAnObjectWhenProjectAccessIsDenied verifies the error
// envelope accepted by clients that strictly validate structuredContent.
func TestMCPToolFault_UsesAnObjectWhenProjectAccessIsDenied(t *testing.T) {
	// given
	f := newDispatchFixture(t)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	client := connect(t, server.URL, f.token)

	// when
	result, err := client.CallTool(t.Context(), &mcp.CallToolParams{
		Name: "get_task", Arguments: map[string]string{"project": "other", "task_id": "fixture"},
	})
	requireNoError(t, err)

	// then
	if !result.IsError {
		t.Fatal("cross-project tool did not report an error")
	}
	data, err := json.Marshal(result.StructuredContent)
	requireNoError(t, err)
	var fault hub.Fault
	requireNoError(t, json.Unmarshal(data, &fault))
	if fault.Code != "FORBIDDEN" || fault.Message == "" {
		t.Fatalf("structured fault = %s, expected a FORBIDDEN object", data)
	}
	if len(result.Content) != 1 {
		t.Fatalf("expected one legacy text block, got %#v", result.Content)
	}
	block, ok := result.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("legacy fault content is %T, want text", result.Content[0])
	}
	var legacy hub.Fault
	requireNoError(t, json.Unmarshal([]byte(block.Text), &legacy))
	if legacy != fault {
		t.Fatalf("legacy error text = %+v, expected %+v", legacy, fault)
	}
}

// TestHubCapabilities_MatchesMCPDiscovery exercises the authenticated REST
// contract clients use to discover the installed Hub API and transport support.
func TestHubCapabilities_MatchesMCPDiscovery(t *testing.T) {
	f := newDispatchFixture(t)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	var got struct {
		APIVersion    string   `json:"api_version"`
		MCPPath       string   `json:"mcp_path"`
		MCPTransports []string `json:"mcp_transports"`
		MCPTools      []string `json:"mcp_tools"`
	}
	f.request(t, "GET", "/capabilities", f.token, nil, 200, &got)
	if got.APIVersion != "v1" || got.MCPPath != "/mcp" ||
		!slices.Equal(got.MCPTransports, []string{"streamable-http", "stdio"}) {
		t.Fatal("response did not identify the installed API and supported transports")
	}
	var tools []string
	client := connect(t, server.URL, f.token)
	for tool, err := range client.Tools(t.Context(), nil) {
		requireNoError(t, err)
		tools = append(tools, tool.Name)
	}
	sort.Strings(tools)
	if !slices.Equal(got.MCPTools, tools) {
		t.Fatalf("REST discovery %v differs from MCP %v", got.MCPTools, tools)
	}
	f.request(t, "GET", "/capabilities", "", nil, 401, nil)
}
