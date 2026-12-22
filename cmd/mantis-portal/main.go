// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path"
	"regexp"
	"strings"
	"time"
)

type portalConfig struct {
	Mount           string `json:"mount"`
	ExecutionSite   string `json:"execution_site"`
	TeamSession     bool   `json:"team_session"`
	ConsoleSessions bool   `json:"console_sessions,omitempty"`
	ProtocolVersion int    `json:"protocol_version"`
}

type portal struct {
	config        portalConfig
	publicOrigin  string
	hub           *httputil.ReverseProxy
	execution     *httputil.ReverseProxy
	assets        http.Handler
	index         []byte
	sessions      *teamSessions
	consoleBridge string
}

var mountSegment = regexp.MustCompile(`^[a-zA-Z0-9._~-]+$`)

func mountPath(value string) (string, error) {
	if value == "" || value == "/" {
		return "", nil
	}
	if !strings.HasPrefix(value, "/") {
		return "", errors.New("mount must start with /")
	}
	value = strings.TrimSuffix(value, "/")
	for _, segment := range strings.Split(value[1:], "/") {
		if segment == "." || segment == ".." || !mountSegment.MatchString(segment) {
			return "", errors.New("mount must contain URL path segments")
		}
	}
	return value, nil
}

func upstreamAddress(value string) (*url.URL, error) {
	parsed, err := url.Parse(value)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.Hostname() == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, errors.New("expected an HTTP(S) service address without credentials, query or fragment")
	}
	return parsed, nil
}

func newPortal(mount string, hub, execution, site *url.URL, publicOrigin string, web fs.FS) (*portal, error) {
	mount, err := mountPath(mount)
	if err != nil {
		return nil, err
	}
	index, err := fs.ReadFile(web, "index.html")
	if err != nil {
		return nil, fmt.Errorf("read portal web build: %w", err)
	}
	return &portal{
		config: portalConfig{
			Mount: mount, ExecutionSite: strings.TrimRight(site.String(), "/"), ProtocolVersion: 1,
		},
		publicOrigin: publicOrigin,
		hub:          serviceProxy(hub, mount, publicOrigin, true),
		execution:    serviceProxy(execution, mount, publicOrigin, false),
		assets:       http.FileServer(http.FS(web)),
		index:        index,
	}, nil
}

func serviceProxy(upstream *url.URL, mount, publicOrigin string, hub bool) *httputil.ReverseProxy {
	public, _ := url.Parse(publicOrigin)
	return &httputil.ReverseProxy{
		// Stream responses and downloads without waiting for an entire response.
		FlushInterval: -1,
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(upstream)
			r.SetXForwarded()
			// Application login and cookie scoping use the public HTTP host.
			r.Out.Host = r.In.Host
			if publicOrigin != "" {
				r.Out.Host = public.Host
				r.Out.Header.Set("X-Forwarded-Host", public.Host)
				r.Out.Header.Set("X-Forwarded-Proto", public.Scheme)
			}
			for _, header := range []string{"X-Forwarded-Prefix", "Staffname", "X-Staff-Name", "X-AgentFlow-Gateway-Secret"} {
				r.Out.Header.Del(header)
			}
			if mount != "" {
				r.Out.Header.Set("X-Forwarded-Prefix", mount)
			}
			if hub {
				r.Out.Header.Del("Cookie")
				r.Out.Header.Del(consoleBridgeHeader)
			}
		},
		ModifyResponse: func(r *http.Response) error {
			if hub {
				r.Header.Del("Set-Cookie")
			} else {
				cookies := r.Cookies()
				if len(cookies) != 0 {
					r.Header.Del("Set-Cookie")
					for _, cookie := range cookies {
						if strings.HasPrefix(cookie.Path, "/") {
							cookie.Path = mount + cookie.Path
						}
						if cookie.Name == executionCookie {
							cookie.Domain = ""
						}
						r.Header.Add("Set-Cookie", cookie.String())
					}
				}
			}
			if redirect := r.Header.Get("Location"); redirect != "" && mount != "" {
				if target, err := url.Parse(redirect); err == nil &&
					(target.Host == "" || (target.Scheme == upstream.Scheme && target.Host == upstream.Host)) &&
					strings.HasPrefix(target.Path, "/") {
					base := strings.TrimSuffix(upstream.Path, "/")
					if base != "" && (target.Path == base || strings.HasPrefix(target.Path, base+"/")) {
						target.Path = strings.TrimPrefix(target.Path, base)
					}
					target.Scheme, target.Host, target.Path, target.RawPath = "", "", mount+target.Path, ""
					r.Header.Set("Location", target.String())
				}
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`{"error":"Mantis upstream unavailable"}`))
		},
	}
}

func (p *portal) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	mount := p.config.Mount
	if mount != "" && r.URL.Path == mount {
		target := url.URL{Path: mount + "/", RawQuery: r.URL.RawQuery}
		http.Redirect(w, r, target.RequestURI(), http.StatusTemporaryRedirect)
		return
	}
	if !strings.HasPrefix(r.URL.Path, mount+"/") {
		http.NotFound(w, r)
		return
	}
	if mount != "" {
		// StripPrefix updates the decoded path and the escaped wire path together.
		http.StripPrefix(mount, http.HandlerFunc(p.serve)).ServeHTTP(w, r)
		return
	}
	p.serve(w, r)
}

func (p *portal) allowsWrite(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	}
	if len(r.Header.Values("Origin")) > 1 {
		return false
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		// Non-browser bearer clients can call the API without Origin.
		return r.Header.Get("Cookie") == ""
	}
	if p.publicOrigin != "" {
		return origin == p.publicOrigin
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return origin == scheme+"://"+r.Host
}

func (p *portal) serve(w http.ResponseWriter, r *http.Request) {
	urlPath := r.URL.Path
	if strings.Contains(urlPath, "\\") || (urlPath != "/" && path.Clean(urlPath) != strings.TrimSuffix(urlPath, "/")) {
		http.NotFound(w, r)
		return
	}
	if (strings.HasPrefix(urlPath, "/api/") || urlPath == "/mcp" || urlPath == "/execution/mcp") && !p.allowsWrite(r) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"Only same-origin browser writes are allowed"}`))
		return
	}
	switch {
	case p.sessions != nil && urlPath == "/api/mantis-portal/session":
		p.teamSession(w, r)
	case strings.HasPrefix(urlPath, consolePortalPrefix):
		if p.consoleBridge == "" || p.sessions == nil {
			http.NotFound(w, r)
			return
		}
		p.teamConsoleSessions(w, r)
	case p.sessions != nil && strings.HasPrefix(urlPath, teamHubPrefix):
		p.teamHub(w, r)
	case p.sessions != nil && urlPath == "/api/auth/exchange":
		// Team callbacks must pass through the portal's state verification.
		http.NotFound(w, r)
	case p.sessions != nil && urlPath == authPrefix+"start":
		p.ssoStart(w, r)
	case p.sessions != nil && urlPath == authPrefix+"callback":
		p.ssoCallback(w, r)
	case urlPath == "/api/mantis-portal":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(p.config)
	case urlPath == "/api/hub/v1" || strings.HasPrefix(urlPath, "/api/hub/v1/") || urlPath == "/mcp":
		p.hub.ServeHTTP(w, r)
	case urlPath == "/execution/mcp":
		http.StripPrefix("/execution", p.execution).ServeHTTP(w, r)
	case strings.HasPrefix(urlPath, "/api/"):
		p.execution.ServeHTTP(w, r)
	case urlPath == "/knowledge-oauth-done.html" || urlPath == "/knowledge-oauth-done.js" ||
		urlPath == "/gongfeng-oauth-done.html" || urlPath == "/gongfeng-oauth-done.js":
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		p.execution.ServeHTTP(w, r)
	case urlPath == "/vscode.html" || urlPath == "/vscode.js" || urlPath == "/vscode.css" ||
		urlPath == "/app/legacy-execution-sdk.js" || urlPath == "/favicon.svg" || urlPath == "/favicon.png" ||
		urlPath == "/favicon.ico" || urlPath == "/apple-touch-icon.png" || strings.HasPrefix(urlPath, "/vscode-web/") ||
		strings.HasPrefix(urlPath, "/extensions/agentflow-workspace/") || strings.HasPrefix(urlPath, "/execution-sdk/"):
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		p.execution.ServeHTTP(w, r)
	case urlPath == "/chatbot":
		target := url.URL{Path: p.config.Mount + "/chatbot/", RawQuery: r.URL.RawQuery}
		http.Redirect(w, r, target.RequestURI(), http.StatusTemporaryRedirect)
	case strings.HasPrefix(urlPath, "/chatbot/"):
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		p.execution.ServeHTTP(w, r)
	case urlPath == "/" || urlPath == "/index.html":
		if urlPath == "/index.html" {
			http.Redirect(w, r, p.config.Mount+"/", http.StatusTemporaryRedirect)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; object-src 'none'; base-uri 'self'; frame-ancestors 'none'")
		if r.Method == http.MethodGet {
			_, _ = w.Write(p.index)
		}
	case strings.HasPrefix(urlPath, "/assets/"):
		p.assets.ServeHTTP(w, r)
	default:
		http.NotFound(w, r)
	}
}

func run() error {
	listen := flag.String("listen", "127.0.0.1:7440", "HTTP listen address")
	mount := flag.String("mount", "/", "public URL prefix")
	public := flag.String("public-origin", "", "public HTTP(S) origin behind a TLS terminator")
	hubURL := flag.String("hub", "", "Hub service base URL")
	executionURL := flag.String("execution", "", "Execution service base URL")
	executionSite := flag.String("execution-site", "", "Execution base URL recorded in Hub bindings (defaults to -execution)")
	members := flag.String("team-members", "", "JSON file mapping execution users and projects to Hub project credentials")
	web := flag.String("web-dir", "mantis/web/dist-portal", "built portal directory")
	flag.Parse()
	hub, err := upstreamAddress(*hubURL)
	if err != nil {
		return fmt.Errorf("-hub: %w", err)
	}
	execution, err := upstreamAddress(*executionURL)
	if err != nil {
		return fmt.Errorf("-execution: %w", err)
	}
	site := execution
	if *executionSite != "" {
		site, err = upstreamAddress(*executionSite)
		if err != nil {
			return fmt.Errorf("-execution-site: %w", err)
		}
	}
	publicOrigin := ""
	if *public != "" {
		address, err := upstreamAddress(*public)
		if err != nil || (address.Path != "" && address.Path != "/") {
			return errors.New("-public-origin must be an HTTP(S) origin without a path")
		}
		publicOrigin = address.Scheme + "://" + address.Host
	}
	handler, err := newPortal(*mount, hub, execution, site, publicOrigin, os.DirFS(*web))
	if err != nil {
		return err
	}
	if *members != "" {
		handler.sessions = newTeamSessions(*members, hub, execution)
		if _, err := handler.sessions.member(executionIdentity{}); err != nil {
			return errors.New("invalid team membership configuration")
		}
		handler.config.TeamSession = true
	}
	if file := os.Getenv("MANTIS_CONSOLE_PORTAL_KEY_FILE"); file != "" {
		if handler.sessions == nil {
			return errors.New("console self-service requires the Portal team session")
		}
		if ip := net.ParseIP(hub.Hostname()); hub.Scheme != "https" && hub.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return errors.New("console self-service requires HTTPS for a non-loopback Hub")
		}
		handler.consoleBridge, err = readPortalConsoleBridge(file)
		if err != nil {
			return err
		}
		handler.config.ConsoleSessions = true
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	log.Printf("Mantis portal listening at %s%s/", listener.Addr(), handler.config.Mount)
	return (&http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}).Serve(listener)
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
