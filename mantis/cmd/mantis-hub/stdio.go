package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

const (
	stdioIdleLimit         = 60 * time.Minute
	stdioHeartbeatInterval = 10 * time.Minute
)

type bearerTransport struct{ token string }
type stdioReceiptResponseKey struct{}

func (t bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+t.token)
	if window, ok := req.Context().Value(stdioWindowBearerKey{}).(string); ok {
		req.Header.Set(hub.MCPWindowAuthorizationHeader, "Bearer "+window)
	}
	response, err := http.DefaultTransport.RoundTrip(req)
	if err != nil || req.Context().Value(stdioReceiptResponseKey{}) == nil || response.StatusCode != http.StatusOK {
		return response, err
	}
	mediaType, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if mediaType != "application/json" {
		return response, nil
	}
	// A read error handed to the MCP decoder would close the shared session.
	// Surface an incomplete keyed response as a retryable transport error.
	wireBody := response.Body
	defer wireBody.Close()
	body, err := io.ReadAll(wireBody)
	if err != nil {
		return nil, err
	}
	if !json.Valid(body) {
		return nil, errors.New("invalid MCP response for a keyed command")
	}
	response.Body = io.NopCloser(bytes.NewReader(body))
	return response, nil
}

type proxyLeases struct {
	mu     sync.Mutex
	active time.Time
	leases map[string]proxyLease
}

type proxyLease struct {
	hub.LeaseInput
	attempt int
}

func (p *proxyLeases) record(name string, arguments []byte, result *mcp.CallToolResult) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.active = time.Now()
	if result.IsError {
		return
	}
	data, err := json.Marshal(result.StructuredContent)
	if err != nil {
		return
	}
	switch name {
	case "next_task", "claim_task", "resume_task":
		var value struct {
			Data *hub.Claim `json:"data"`
		}
		if json.Unmarshal(data, &value) == nil && value.Data != nil {
			p.remember(value.Data)
		}
	case "release_task":
		p.forget(arguments)
	case "handoff":
		p.forget(arguments)
		var value struct {
			Data hub.HandoffResult `json:"data"`
		}
		if json.Unmarshal(data, &value) == nil && value.Data.Next != nil {
			p.remember(value.Data.Next)
		}
	}
}

// forget removes only the returned lease generation. Replayed release or
// handoff results cannot remove a newer lease on the same task.
func (p *proxyLeases) forget(arguments []byte) {
	var input hub.LeaseInput
	if json.Unmarshal(arguments, &input) != nil || input.ClaimToken == "" {
		return
	}
	if current, ok := p.leases[input.TaskID]; ok && current.ClaimToken == input.ClaimToken {
		delete(p.leases, input.TaskID)
	}
}

func (p *proxyLeases) remember(claim *hub.Claim) {
	if current, ok := p.leases[claim.ID]; ok &&
		(claim.Attempt < current.attempt || (claim.Attempt == current.attempt && claim.LeaseGeneration <= current.LeaseGeneration)) {
		return
	}
	p.leases[claim.ID] = proxyLease{
		LeaseInput: hub.LeaseInput{Project: claim.Project, TaskID: claim.ID, ClaimToken: claim.Token, LeaseGeneration: claim.LeaseGeneration},
		attempt:    claim.Attempt,
	}
}
func (p *proxyLeases) renew(ctx context.Context, heartbeat func(context.Context, hub.LeaseInput) error) {
	p.mu.Lock()
	if time.Since(p.active) >= stdioIdleLimit {
		p.mu.Unlock()
		return
	}
	leases := make([]hub.LeaseInput, 0, len(p.leases))
	for _, lease := range p.leases {
		leases = append(leases, lease.LeaseInput)
	}
	p.mu.Unlock()
	for _, lease := range leases {
		if err := heartbeat(ctx, lease); err != nil {
			var f *hub.Fault
			if errors.As(err, &f) && (f.Code == "LEASE_LOST" || f.Code == "UNAUTHORIZED") {
				p.mu.Lock()
				if p.leases[lease.TaskID].ClaimToken == lease.ClaimToken {
					delete(p.leases, lease.TaskID)
				}
				p.mu.Unlock()
			}
			slog.Debug("stdio task renewal failed", "task", lease.TaskID)
		}
	}
}

// renewPeriodically stops when the proxy session closes. Tool activity controls
// whether each scheduled tick actually sends a heartbeat.
func (p *proxyLeases) renewPeriodically(ctx context.Context, interval time.Duration, heartbeat func(context.Context, hub.LeaseInput) error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.renew(ctx, heartbeat)
		}
	}
}

func stdioProxy(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("stdio", flag.ContinueOnError)
	base := flags.String("url", "http://"+defaultAddr, "Hub URL")
	session := flags.String("session", os.Getenv("MANTIS_SESSION_ID"), "Host-generated random grouping key shared by instances of one conversation")
	source := flags.String("source", "console", "Instance origin")
	definition := flags.String("definition", "", "Platform role definition")
	accountFile := flags.String("account-token-file", "", "Read the scoped account credential from a mounted file")
	account := flags.Bool("account", false, "Register an isolated session with MANTIS_ACCOUNT_TOKEN")
	heartbeat := flags.Duration("heartbeat", stdioHeartbeatInterval, "Automatic heartbeat interval")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *heartbeat <= 0 {
		return errors.New("heartbeat interval must be positive")
	}
	token := os.Getenv("MANTIS_TOKEN")
	if *account {
		access := os.Getenv("MANTIS_ACCOUNT_TOKEN")
		if *accountFile != "" {
			b, e := os.ReadFile(*accountFile)
			if e != nil {
				return e
			}
			access = strings.TrimSpace(string(b))
		}
		if access == "" {
			return errors.New("set MANTIS_ACCOUNT_TOKEN for session registration")
		}
		client, err := newClient(*base, access)
		if err != nil {
			return err
		}
		var issued hub.IssuedAgent
		err = client.postWithReceipt(ctx, "/console/sessions", consoleRegistration{Nonce: rand.Text(), Session: *session, Source: *source, Definition: *definition}, &issued)
		if err != nil {
			return err
		}
		token = issued.Token
	}
	if token == "" {
		return errors.New("set MANTIS_TOKEN and a positive -heartbeat interval")
	}
	c, err := newClient(*base, token)
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	httpClient := &http.Client{Transport: bearerTransport{token}, CheckRedirect: cliHTTP.CheckRedirect, Timeout: 20 * time.Second}
	remote, err := mcp.NewClient(&mcp.Implementation{Name: "mantis-stdio", Version: "0.1.0"}, nil).Connect(ctx,
		&mcp.StreamableClientTransport{Endpoint: c.base + "/mcp", HTTPClient: httpClient, DisableStandaloneSSE: true, MaxRetries: -1}, nil)
	if err != nil {
		return err
	}
	defer remote.Close()
	if *account {
		lifecycle := func(callCtx context.Context, name string) error {
			reply, err := remote.CallTool(callCtx, &mcp.CallToolParams{Name: name, Arguments: map[string]any{}})
			if err != nil {
				return err
			}
			return stdioToolError(reply)
		}
		defer func() {
			end, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = lifecycle(end, "exit_instance")
		}()
		if err := lifecycle(ctx, "instance_heartbeat"); err != nil {
			return err
		}
		live, finish := context.WithCancel(ctx)
		defer finish()
		go func() {
			ticker := time.NewTicker(min(15*time.Second, *heartbeat))
			defer ticker.Stop()
			for {
				select {
				case <-live.Done():
					return
				case <-ticker.C:
					_ = lifecycle(live, "instance_heartbeat")
				}
			}
		}()
	}
	state := &proxyLeases{active: time.Now(), leases: make(map[string]proxyLease)}
	server := newStdioProxyServer(remote, state)
	renewCtx, stopRenewing := context.WithCancel(ctx)
	defer stopRenewing()
	go func() {
		defer stopRenewing()
		_ = remote.Wait()
	}()
	go state.renewPeriodically(renewCtx, *heartbeat, func(ctx context.Context, lease hub.LeaseInput) error {
		return renewMCPLease(ctx, remote, lease)
	})
	err = server.Run(ctx, stdioWindowTransport{&mcp.StdioTransport{}})
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func newStdioProxyServer(remote *mcp.ClientSession, state *proxyLeases) *mcp.Server {
	initialized := remote.InitializeResult()
	capabilities := &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}
	windows := hub.SupportsMCPWindows(initialized.Capabilities.Experimental[hub.MCPWindowMeta])
	if windows {
		capabilities.Experimental = map[string]any{hub.MCPWindowMeta: hub.MCPWindowCapability()}
	}
	if initialized.Capabilities.Prompts != nil {
		capabilities.Prompts = &mcp.PromptCapabilities{}
	}
	if initialized.Capabilities.Resources != nil {
		capabilities.Resources = &mcp.ResourceCapabilities{}
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "mantis-hub-stdio", Version: "0.1.0"}, &mcp.ServerOptions{
		Instructions: initialized.Instructions,
		Capabilities: capabilities,
	})
	server.AddReceivingMiddleware(forwardStdioRequests(remote, state, windows))
	return server
}

func renewMCPLease(ctx context.Context, remote *mcp.ClientSession, lease hub.LeaseInput) error {
	// Each scheduled renewal has a new request ID. Retries reuse its lease and key.
	params := &mcp.CallToolParams{Name: "heartbeat", Arguments: hub.HeartbeatInput{
		LeaseInput: lease, RequestID: "stdio-heartbeat-" + rand.Text(),
	}}
	reply, err := callStdioToolWithReceipt(ctx, remote, params)
	if err != nil {
		return err
	}
	return stdioToolError(reply)
}

func callStdioToolWithReceipt(ctx context.Context, remote *mcp.ClientSession, params *mcp.CallToolParams) (*mcp.CallToolResult, error) {
	ctx = context.WithValue(ctx, stdioReceiptResponseKey{}, struct{}{})
	for attempt := 0; ; attempt++ {
		reply, err := remote.CallTool(ctx, params)
		if err == nil && reply == nil {
			err = errors.New("Hub returned no MCP tool result")
		}
		if attempt != 0 || ctx.Err() != nil {
			return reply, err
		}
		if err == nil {
			var fault *hub.Fault
			if !errors.As(stdioToolError(reply), &fault) || fault.Code != "COMMIT_UNKNOWN" {
				return reply, nil
			}
		} else {
			var protocolErr *jsonrpc.Error
			if errors.As(err, &protocolErr) {
				switch protocolErr.Code {
				case jsonrpc.CodeParseError, jsonrpc.CodeInvalidRequest, jsonrpc.CodeMethodNotFound, jsonrpc.CodeInvalidParams:
					return nil, err
				}
			}
		}
	}
}

func stdioToolError(reply *mcp.CallToolResult) error {
	if !reply.IsError {
		return nil
	}
	for _, content := range reply.Content {
		if entry, ok := content.(*mcp.TextContent); ok {
			var fault hub.Fault
			if json.Unmarshal([]byte(entry.Text), &fault) == nil && fault.Code != "" {
				return &fault
			}
		}
	}
	return errors.New("Hub rejected the MCP tool request")
}

// Only forward automatic replays for commands whose Hub receipt contract
// accepts the supplied request ID.
func hasStdioToolReceipt(name string, arguments json.RawMessage) bool {
	var keys struct {
		RequestID       string `json:"request_id"`
		ReviewRequestID string `json:"review_request_id"`
	}
	switch name {
	case "claim_task", "next_task", "heartbeat", "add_note", "save_snapshot", "prepare_resume", "handoff", "release_task",
		"create_task", "create_tasks", "update_task", "add_dependency", "remove_dependency", "reorder_task",
		"whoami", "create_project", "create_reviewer", "link_repo", "sync_repo_branches",
		"import_openspec_checklist", "preview_openspec", "start_openspec_stage", "review_openspec_import_conflict",
		"put_document", "memory_put", "memory_delete", "memory_file_put", "memory_file_pin", "memory_file_sync",
		"memory_file_conflict_resolve", "prune_memory_files", "prune_project_knowledge", "rebuild_memory_search",
		"publish_rule", "bind_rule", "create_rule_set", "put_rule_file", "release_rule_set", "bind_rule_set", "unbind_rule_set",
		"put_project_rule_override", "admin_put_rule_grant", "set_project_rule_variables", "report_rule_sync",
		"admin_create_agent", "admin_revoke_agent", "admin_rotate_agent", "admin_create_enrollment",
		"admin_create_approval_enrollment", "admin_decide_registration", "admin_rotate_credential", "admin_renew_credential",
		"admin_issue_credential", "admin_revoke_credential", "admin_put_project_grant", "admin_revoke_project_grant":
		return json.Unmarshal(arguments, &keys) == nil && strings.TrimSpace(keys.RequestID) != ""
	case "apply_openspec":
		// Publication is recorded against the immutable preview and its proof.
		var input hub.ApplyPlanBundleInput
		return json.Unmarshal(arguments, &input) == nil && input.ImportID != "" &&
			input.ManifestSHA256 != "" && input.ExpectedPlanVersion != nil
	case "put_openspec_stage_file", "preview_openspec_stage":
		// The stage binds the original manifest, file paths and content digests.
		var input hub.PutPlanStageFileInput
		return json.Unmarshal(arguments, &input) == nil && input.StageID != "" &&
			(name == "preview_openspec_stage" || input.Path != "")
	case "mark_spec_synced":
		var input hub.SyncInput
		return json.Unmarshal(arguments, &input) == nil && input.ConfirmationID != "" && input.FileSHA256 != ""
	case "resume_task":
		// The existing recovery ticket is the stable exchange key.
		var input hub.ResumeTaskInput
		return json.Unmarshal(arguments, &input) == nil && strings.TrimSpace(input.RecoveryToken) != ""
	case "review_task":
		return json.Unmarshal(arguments, &keys) == nil && strings.TrimSpace(keys.ReviewRequestID) != ""
	case "review_tasks":
		// Batch review has an independent receipt for each item.
		var input hub.BatchReviewInput
		if json.Unmarshal(arguments, &input) != nil || len(input.Items) == 0 {
			return false
		}
		for _, item := range input.Items {
			if item.Revision <= 0 || strings.TrimSpace(item.Request) == "" {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// forwardStdioRequests delegates discovery and authorization to the Hub on each
// request while preserving local tracking of successful lease operations.
func forwardStdioRequests(remote *mcp.ClientSession, state *proxyLeases, windows bool) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			ctx, window, err := stdioWindowRequest(ctx, req, windows)
			if err != nil {
				return nil, err
			}
			switch method {
			case "prompts/list":
				return remote.ListPrompts(ctx, req.(*mcp.ListPromptsRequest).Params)
			case "prompts/get":
				return remote.GetPrompt(ctx, req.(*mcp.GetPromptRequest).Params)
			case "resources/list":
				return remote.ListResources(ctx, req.(*mcp.ListResourcesRequest).Params)
			case "resources/templates/list":
				return remote.ListResourceTemplates(ctx, req.(*mcp.ListResourceTemplatesRequest).Params)
			case "resources/read":
				return remote.ReadResource(ctx, req.(*mcp.ReadResourceRequest).Params)
			case "tools/list":
				return remote.ListTools(ctx, req.(*mcp.ListToolsRequest).Params)
			case "tools/call":
				in := req.(*mcp.CallToolRequest).Params
				params := &mcp.CallToolParams{Name: in.Name, Arguments: in.Arguments}
				if window {
					params.Meta = mcp.Meta{hub.MCPWindowMeta: true}
				}
				var result *mcp.CallToolResult
				var err error
				if hasStdioToolReceipt(in.Name, in.Arguments) {
					result, err = callStdioToolWithReceipt(ctx, remote, params)
				} else {
					result, err = remote.CallTool(ctx, params)
				}
				if err != nil {
					return nil, err
				}
				if result == nil {
					return nil, errors.New("Hub returned no MCP tool result")
				}
				// Shared-window hosts renew their own leases. The root's proxy
				// must never remember a window lease or renew it as the root.
				if !window {
					state.record(in.Name, in.Arguments, result)
				}
				return result, nil
			default:
				if window {
					return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "This MCP method does not accept a window credential."}
				}
				return next(ctx, method, req)
			}
		}
	}
}
