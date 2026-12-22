// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

const (
	mcpRequestBodyLimit = 4 << 20
	allowedCORSMethods  = "GET, HEAD, POST, PUT, DELETE"
	allowedCORSHeaders  = "Authorization, Content-Type, Last-Event-ID, Mcp-Protocol-Version, Mcp-Session-Id"
)

// Wrap protects the Hub REST and MCP routes of a tenant handler.
func (g *RequestGuard) Wrap(next http.Handler) http.Handler {
	limited := g.wrapAdmission(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodOptions && r.Header.Get("Origin") != "" && r.Header.Get("Access-Control-Request-Method") != "" {
			serveCORSPreflight(w, r)
			return
		}
		if !validateContentType(w, r) {
			return
		}
		next.ServeHTTP(w, r)
	}))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != hubMCPPath && !strings.HasPrefix(r.URL.Path, APIPrefix+"/") {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if !g.allowOrigin(w, r) {
			return
		}
		limited.ServeHTTP(w, r)
	})
}

func isProjectStream(path string) bool {
	project, ok := strings.CutPrefix(path, APIPrefix+"/projects/")
	id, okID := strings.CutSuffix(project, "/events/stream")
	return ok && okID && !strings.Contains(id, "/")
}

func isPublicEnrollment(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	switch r.URL.Path {
	case APIPrefix + "/agents/enroll", APIPrefix + "/agents/registrations", APIPrefix + "/agents/registrations/claim":
		return true
	default:
		return false
	}
}

func loopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.Unmap().IsLoopback()
}

// httpOrigin returns a canonical serialized Origin and rejects credentials,
// paths, malformed authorities, opaque origins and cleartext remote origins.
func httpOrigin(raw string) (string, bool) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil ||
		u.Path != "" || u.RawQuery != "" || u.ForceQuery || strings.Contains(raw, "#") {
		return "", false
	}
	host, port := strings.ToLower(u.Hostname()), u.Port()
	if host == "" || strings.ContainsAny(host, "*%,") || (u.Scheme == "http" && !loopbackHost(host)) {
		return "", false
	}
	authority := host
	if strings.Contains(host, ":") {
		authority = "[" + host + "]"
	}
	if port != "" {
		value, err := strconv.Atoi(port)
		if err != nil || value < 1 || value > 65535 {
			return "", false
		}
		authority += ":" + port
	}
	if !strings.EqualFold(u.Host, authority) {
		return "", false
	}
	if (u.Scheme == "https" && port == "443") || (u.Scheme == "http" && port == "80") {
		authority = strings.TrimSuffix(authority, ":"+port)
	}
	return u.Scheme + "://" + authority, true
}

func parseAllowedOrigins(entries []string) (map[string]struct{}, error) {
	out := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		origin, ok := httpOrigin(entry)
		if !ok {
			return nil, errors.New("Hub allowed origins must be HTTPS or loopback HTTP origins with no path, query or wildcard")
		}
		out[origin] = struct{}{}
	}
	return out, nil
}

func (g *RequestGuard) allowOrigin(w http.ResponseWriter, r *http.Request) bool {
	w.Header().Add("Vary", "Origin")
	values := r.Header.Values("Origin")
	if len(values) == 0 {
		return true
	}
	if len(values) != 1 {
		writeFault(w, fault("FORBIDDEN", "The request Origin is not allowed."))
		return false
	}
	origin, valid := httpOrigin(values[0])
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	same, _ := httpOrigin(scheme + "://" + r.Host)
	if _, allowed := g.origins[origin]; !valid || (!allowed && origin != same) {
		writeFault(w, fault("FORBIDDEN", "The request Origin is not allowed."))
		return false
	}
	w.Header().Set("Access-Control-Allow-Origin", values[0])
	w.Header().Set("Access-Control-Expose-Headers", "Retry-After, Mcp-Session-Id, WWW-Authenticate")
	return true
}

func serveCORSPreflight(w http.ResponseWriter, r *http.Request) {
	w.Header().Add("Vary", "Access-Control-Request-Method")
	w.Header().Add("Vary", "Access-Control-Request-Headers")
	method := r.Header.Get("Access-Control-Request-Method")
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete:
	default:
		writeFault(w, fault("FORBIDDEN", "The requested cross-origin method is not allowed."))
		return
	}
	for _, field := range r.Header.Values("Access-Control-Request-Headers") {
		for header := range strings.SplitSeq(field, ",") {
			switch strings.ToLower(strings.TrimSpace(header)) {
			case "authorization", "content-type", "last-event-id", "mcp-protocol-version", "mcp-session-id":
			default:
				writeFault(w, fault("FORBIDDEN", "A requested cross-origin header is not allowed."))
				return
			}
		}
	}
	w.Header().Set("Access-Control-Allow-Methods", allowedCORSMethods)
	w.Header().Set("Access-Control-Allow-Headers", allowedCORSHeaders)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func validateContentType(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPost && r.Method != http.MethodPut && r.Method != http.MethodDelete {
		return true
	}
	types := r.Header.Values("Content-Type")
	encodings := r.Header.Values("Content-Encoding")
	raw, encoding := r.Header.Get("Content-Type"), r.Header.Get("Content-Encoding")
	media, _, err := mime.ParseMediaType(raw)
	if len(types) > 1 || len(encodings) > 1 || (raw != "" && (err != nil || media != "application/json")) ||
		(encoding != "" && !strings.EqualFold(encoding, "identity")) {
		writeFault(w, fault("UNSUPPORTED_MEDIA_TYPE", "Hub requests must use uncompressed JSON."))
		return false
	}
	return true
}

// boundMCPBody catches oversize chunked requests before the MCP SDK reads them.
func boundMCPBody(w http.ResponseWriter, r *http.Request) bool {
	window := len(r.Header.Values(MCPWindowAuthorizationHeader)) != 0
	if r.Method != http.MethodPost {
		if window {
			writeFault(w, invalidMCPWindow())
		}
		return !window
	}
	if r.ContentLength > mcpRequestBodyLimit {
		writeFault(w, fault("TOO_LARGE", "MCP body exceeds the Hub limit."))
		return false
	}
	limited := http.MaxBytesReader(w, r.Body, mcpRequestBodyLimit)
	defer limited.Close()
	raw, err := io.ReadAll(limited)
	if err != nil {
		var exceeded *http.MaxBytesError
		if errors.As(err, &exceeded) {
			writeFault(w, fault("TOO_LARGE", "MCP body exceeds the Hub limit."))
		} else if r.Context().Err() == nil {
			writeFault(w, fault("VALIDATION", "The MCP request body could not be read."))
		}
		return false
	}
	if mcpWindowControlRequest(raw, window) {
		writeFault(w, invalidMCPWindow())
		return false
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	return true
}

// The MCP transport handles some connection controls before method middleware.
// Reject a marked control even when an upstream dropped the proof header.
func mcpWindowControlRequest(raw []byte, proof bool) bool {
	if !proof && !bytes.Contains(raw, []byte(MCPWindowMeta)) && bytes.IndexByte(raw, '\\') < 0 {
		// Without the literal marker or a JSON escape it cannot be present.
		return false
	}
	if body := bytes.TrimSpace(raw); len(body) > 0 && body[0] == '[' {
		if proof {
			return true
		}
		var batch []json.RawMessage
		if json.Unmarshal(body, &batch) != nil {
			return false
		}
		for _, item := range batch {
			if _, marked := mcpWindowRequest(item); marked {
				return true
			}
		}
		return false
	}
	request, marked := mcpWindowRequest(raw)
	return (proof || marked) && (!IsMCPWindowMethod(request.Method) ||
		len(request.ID) == 0 || bytes.Equal(request.ID, []byte("null")))
}

type mcpWindowMessage struct {
	Method string          `json:"method"`
	ID     json.RawMessage `json:"id"`
	Params json.RawMessage `json:"params"`
}

func mcpWindowRequest(raw []byte) (mcpWindowMessage, bool) {
	var request mcpWindowMessage
	_ = json.Unmarshal(raw, &request)
	var params struct {
		Meta map[string]json.RawMessage `json:"_meta"`
	}
	_ = json.Unmarshal(request.Params, &params)
	_, marked := params.Meta[MCPWindowMeta]
	return request, marked
}
