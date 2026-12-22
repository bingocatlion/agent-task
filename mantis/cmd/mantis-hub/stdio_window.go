// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

// Strip the host's credential at the local transport boundary, before SDK
// method decoding, tool validation, or forwarding can include its parameters.
type stdioWindowTransport struct{ mcp.Transport }
type stdioWindowConnection struct{ mcp.Connection }

func (t stdioWindowTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.Transport.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return stdioWindowConnection{conn}, nil
}

func (c stdioWindowConnection) Read(ctx context.Context) (jsonrpc.Message, error) {
	message, err := c.Connection.Read(ctx)
	if err == nil {
		if request, ok := message.(*jsonrpc.Request); ok {
			err = takeStdioWindowProof(request)
		}
	}
	return message, err
}

func takeStdioWindowProof(request *jsonrpc.Request) error {
	var params map[string]json.RawMessage
	if json.Unmarshal(request.Params, &params) != nil || params["_meta"] == nil {
		return nil
	}
	var meta map[string]json.RawMessage
	validMeta := json.Unmarshal(params["_meta"], &meta) == nil
	raw, present := meta[hub.MCPWindowMeta]
	if validMeta && !present {
		return nil
	}
	if !hub.IsMCPWindowMethod(request.Method) || !request.IsCall() {
		// The SDK handles cancellation before invoking method middleware.
		// Prevent a marked control message from acting on the shared connection.
		request.Method = "io.mantis.hub/unsupported-window-method"
	}
	if meta == nil {
		meta = make(map[string]json.RawMessage)
	}
	meta[hub.MCPWindowMeta] = json.RawMessage("false")
	var proof string
	if validMeta && json.Unmarshal(raw, &proof) == nil && len(proof) >= 32 && len(proof) <= 512 &&
		strings.IndexFunc(proof, func(r rune) bool { return r < '!' || r > '~' }) < 0 {
		request.Extra = &mcp.RequestExtra{Header: http.Header{hub.MCPWindowAuthorizationHeader: {"Bearer " + proof}}}
		meta[hub.MCPWindowMeta] = json.RawMessage("true")
	}
	encoded, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	params["_meta"] = encoded
	request.Params, err = json.Marshal(params)
	return err
}

// The proxy does not retain a window bearer. Its context belongs to one MCP
// request, including retries of the same command.
type stdioWindowBearerKey struct{}

func stdioWindowRequest(ctx context.Context, req mcp.Request, supported bool) (context.Context, bool, error) {
	mark, present := hub.MCPWindowRequestMark(req)
	if !present {
		return ctx, false, nil
	}
	if !supported {
		return ctx, false, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "The Hub does not support shared MCP windows."}
	}
	selected, _ := mark.(bool)
	if extra := req.GetExtra(); selected && extra != nil {
		header := extra.Header.Get(hub.MCPWindowAuthorizationHeader)
		if proof, ok := strings.CutPrefix(header, "Bearer "); ok {
			return context.WithValue(ctx, stdioWindowBearerKey{}, proof), true, nil
		}
	}
	return ctx, false, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "A window instance credential is required."}
}
