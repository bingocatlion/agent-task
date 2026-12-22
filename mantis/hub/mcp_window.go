// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub/storage/sqlite"
)

// MCPWindowMeta advertises support in initialize and marks a single request as
// requiring window authorization. The HTTP request carries true here, never a token.
const MCPWindowMeta = "io.mantis.hub/window"

const mcpWindowCapabilityVersion = "1"

// MCPWindowCapability describes the version advertised during MCP initialization.
func MCPWindowCapability() map[string]any {
	return map[string]any{"version": mcpWindowCapabilityVersion}
}

// SupportsMCPWindows accepts the current object and the original upstream Hub
// boolean so a new stdio proxy can still forward window requests to an old Hub.
func SupportsMCPWindows(capability any) bool {
	if legacy, ok := capability.(bool); ok {
		return legacy
	}
	fields, ok := capability.(map[string]any)
	return ok && fields["version"] == mcpWindowCapabilityVersion
}

// MCPWindowAuthorizationHeader carries a window's project-scoped instance bearer.
// Standard Authorization continues to carry the root console instance bearer.
const MCPWindowAuthorizationHeader = "X-Mantis-Window-Authorization"

// MCPWindowRequestMark returns the window metadata without dereferencing
// optional parameters. The SDK returns a typed nil when params is omitted.
func MCPWindowRequestMark(req mcp.Request) (any, bool) {
	params := req.GetParams()
	value := reflect.ValueOf(params)
	if !value.IsValid() || (value.Kind() == reflect.Pointer && value.IsNil()) {
		return nil, false
	}
	mark, present := params.GetMeta()[MCPWindowMeta]
	return mark, present
}

type mcpWindowParent struct {
	id     string
	digest string
}

type mcpWindowResolver func(context.Context, Actor, string) (Actor, error)

// IsMCPWindowMethod describes the work methods that may select a window.
func IsMCPWindowMethod(method string) bool {
	switch method {
	case "tools/list", "tools/call", "prompts/list", "prompts/get", "resources/list", "resources/templates/list", "resources/read":
		return true
	default:
		return false
	}
}

func invalidMCPWindow() error {
	return fault("FORBIDDEN", "No authorized window is available for this MCP request.")
}

func (s *Store) resolveMCPWindow(ctx context.Context, root Actor, token string) (Actor, error) {
	if root.Owner || root.Reviewer || root.credentialPolicy != "" || root.credentialHash == "" {
		return Actor{}, invalidMCPWindow()
	}
	window, err := s.authenticateAgent(ctx, token, hash(token))
	if err != nil {
		if code := PublicFault(err).Code; code == "UNAUTHORIZED" || code == "FORBIDDEN" {
			return Actor{}, invalidMCPWindow()
		}
		return Actor{}, err
	}
	if window.ID == root.ID || window.Project != root.Project || window.Scope != root.Scope ||
		window.Reviewer || window.credentialPolicy != "" {
		return Actor{}, invalidMCPWindow()
	}
	window.accessChannel = root.accessChannel
	window.mcpWindow = &mcpWindowParent{id: root.ID, digest: root.credentialHash}
	return authorizedRead(ctx, s, window, func(*sql.Tx) (Actor, error) {
		return window, nil
	})
}

func checkMCPWindow(ctx context.Context, tx *sql.Tx, actor Actor, now int64) error {
	root := actor.mcpWindow
	err := sqlite.CheckLiveWindowPair(ctx, tx, actor.Project, root.id, root.digest, actor.ID, actor.credentialHash, now)
	if errors.Is(err, sql.ErrNoRows) {
		return invalidMCPWindow()
	}
	return err
}

func (r *mcpRegistry) mcpWindowContext(ctx context.Context, method string, req mcp.Request) (context.Context, func(), error) {
	mark, hasMark := MCPWindowRequestMark(req)
	var headers []string
	if extra := req.GetExtra(); extra != nil {
		headers = extra.Header.Values(MCPWindowAuthorizationHeader)
	}
	if !hasMark && len(headers) == 0 {
		return ctx, nil, nil
	}
	required, validMark := mark.(bool)
	if !validMark || !required || len(headers) != 1 {
		return ctx, nil, invalidMCPWindow()
	}
	if !IsMCPWindowMethod(method) {
		return ctx, nil, invalidMCPWindow()
	}
	if r.resolveWindow == nil {
		return ctx, nil, fault("STORAGE_UNAVAILABLE", "Shared MCP windows are unavailable on this Hub.")
	}
	kind, proof, ok := strings.Cut(headers[0], " ")
	if !ok || !strings.EqualFold(kind, "Bearer") || !validOwnerKey(proof) {
		return ctx, nil, invalidMCPWindow()
	}
	window, err := r.resolveWindow(ctx, getActor(ctx), proof)
	if err != nil {
		return ctx, nil, err
	}
	ctx = context.WithValue(ctx, actorContext{}, window)
	if admission, ok := ctx.Value(requestAdmissionKey{}).(requestAdmission); ok {
		permits, retryAfter := admission.enterToken(proof)
		if retryAfter > 0 {
			return ctx, nil, fault("RATE_LIMITED", "Hub request quota exceeded. Retry later.")
		}
		return ctx, func() { admission.guard.leave(admission.class, permits...) }, nil
	}
	return ctx, nil, nil
}
