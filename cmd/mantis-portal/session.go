// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	executionCookie  = "agentflow_user"
	oauthStateCookie = "mantis_portal_state"
	teamHubPrefix    = "/api/mantis-portal/hub/"
	authPrefix       = "/api/mantis-portal/sso/"
)

type teamSessions struct {
	config         string
	hub, execution *url.URL
	client         *http.Client
}

type memberConfig struct {
	Members []teamMember `json:"members"`
}

type teamMember struct {
	UserID   int64          `json:"execution_user_id"`
	Login    string         `json:"execution_login"`
	Projects []projectGrant `json:"projects"`
}

type projectGrant struct {
	HubProject       string `json:"hub_project"`
	ExecutionProject string `json:"execution_project"`
	TokenFile        string `json:"hub_token_file"`
}

type executionIdentity struct {
	ID    int64  `json:"id"`
	Login string `json:"loginName"`
	Guest bool   `json:"isGuest"`
}

type executionSession struct {
	User         executionIdentity `json:"user"`
	LoginURL     string            `json:"loginUrl"`
	AuthRequired bool              `json:"authRequired"`
}

type hubIdentity struct {
	ID      string `json:"agent_id"`
	Project string `json:"project"`
	Owner   bool   `json:"owner"`
}

type portalProject struct {
	ID        string `json:"id"`
	UnblockOn string `json:"deps_unblock_on"`
}

type portalSession struct {
	Authenticated   bool            `json:"authenticated"`
	Login           string          `json:"login,omitempty"`
	Projects        []portalProject `json:"projects"`
	EnterpriseLogin bool            `json:"enterprise_login"`
}

func newTeamSessions(config string, hub, execution *url.URL) *teamSessions {
	return &teamSessions{config: config, hub: hub, execution: execution, client: &http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func readTeamFile(name string, limit int64, secret bool) ([]byte, error) {
	file, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit || (secret && info.Mode().Perm()&0077 != 0) {
		return nil, errors.New("invalid team configuration file")
	}
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || int64(len(data)) > limit {
		return nil, errors.New("invalid team configuration size")
	}
	return data, nil
}

func (s *teamSessions) member(user executionIdentity) (teamMember, error) {
	var members memberConfig
	data, err := readTeamFile(s.config, 1<<20, false)
	if err != nil {
		return teamMember{}, err
	}
	reader := json.NewDecoder(bytes.NewReader(data))
	reader.DisallowUnknownFields()
	if err = reader.Decode(&members); err != nil {
		return teamMember{}, err
	}
	if reader.Decode(new(any)) != io.EOF {
		return teamMember{}, errors.New("invalid team configuration")
	}
	seen := make(map[int64]bool, len(members.Members))
	var result teamMember
	for _, member := range members.Members {
		if member.UserID <= 0 || member.Login == "" || seen[member.UserID] {
			return teamMember{}, errors.New("invalid execution member mapping")
		}
		seen[member.UserID] = true
		projects := make(map[string]bool, len(member.Projects))
		for _, grant := range member.Projects {
			if !validProject(grant.HubProject) || !validProject(grant.ExecutionProject) ||
				grant.TokenFile == "" || projects[grant.HubProject] {
				return teamMember{}, errors.New("invalid team project mapping")
			}
			projects[grant.HubProject] = true
		}
		if user.ID == member.UserID && user.Login == member.Login {
			result = member
		}
	}
	return result, nil
}

func validProject(id string) bool {
	return len(id) <= 128 && id != "." && id != ".." && mountSegment.MatchString(id)
}

func (s *teamSessions) request(ctx context.Context, base *url.URL, path, method string, body []byte,
	public *url.URL, cookie *http.Cookie, bearer string, result any) (int, []*http.Cookie, error) {
	return s.requestWithConsoleBridge(ctx, base, path, method, body, public, cookie, bearer, result, "")
}

func (s *teamSessions) requestWithConsoleBridge(ctx context.Context, base *url.URL, path, method string, body []byte,
	public *url.URL, cookie *http.Cookie, bearer string, result any, bridge string) (int, []*http.Cookie, error) {
	route, err := url.ParseRequestURI(path)
	if err != nil {
		return 0, nil, err
	}
	target := base.ResolveReference(&url.URL{Path: strings.TrimRight(base.Path, "/") + route.Path, RawQuery: route.RawQuery})
	req, err := http.NewRequestWithContext(ctx, method, target.String(), bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if public != nil {
		req.Host = public.Host
		req.Header.Set("X-Forwarded-Proto", public.Scheme)
		if method == http.MethodPost {
			req.Header.Set("Origin", public.Scheme+"://"+public.Host)
		}
	}
	if cookie != nil {
		req.AddCookie(cookie)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if bridge != "" {
		req.Header.Set(consoleBridgeHeader, bridge)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	reply, err := s.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer reply.Body.Close()
	if reply.StatusCode == http.StatusOK && result != nil {
		if err = json.NewDecoder(io.LimitReader(reply.Body, 4<<20)).Decode(result); err != nil {
			return 0, nil, err
		}
	}
	return reply.StatusCode, reply.Cookies(), nil
}

func (p *portal) origin(r *http.Request) *url.URL {
	if p.publicOrigin != "" {
		u, _ := url.Parse(p.publicOrigin)
		return u
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return &url.URL{Scheme: scheme, Host: r.Host}
}

func portalJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func sessionError(w http.ResponseWriter, status int, message string) {
	portalJSON(w, status, map[string]string{"error": message})
}

func (p *portal) authorizeSession(r *http.Request) (executionSession, *http.Cookie, int) {
	var session executionSession
	cookie, _ := r.Cookie(executionCookie)
	status, _, err := p.sessions.request(r.Context(), p.sessions.execution, "/api/auth/current", http.MethodGet, nil, p.origin(r), cookie, "", &session)
	if err != nil || status != http.StatusOK {
		return session, nil, http.StatusBadGateway
	}
	if cookie == nil || session.User.ID <= 0 || session.User.Guest || !session.AuthRequired {
		return session, nil, http.StatusUnauthorized
	}
	return session, cookie, http.StatusOK
}

func (s *teamSessions) hubToken(ctx context.Context, grant projectGrant) (string, int) {
	file := grant.TokenFile
	if !filepath.IsAbs(file) {
		file = filepath.Join(filepath.Dir(s.config), file)
	}
	data, err := readTeamFile(file, 1024, true)
	if err != nil {
		return "", http.StatusServiceUnavailable
	}
	token := strings.TrimSpace(string(data))
	if len(token) < 32 || len(token) > 512 || strings.ContainsAny(token, " \t\r\n") {
		return "", http.StatusServiceUnavailable
	}
	var identity hubIdentity
	status, _, err := s.request(ctx, s.hub, "/api/hub/v1/whoami", http.MethodGet, nil, nil, nil, token, &identity)
	if err != nil {
		return "", http.StatusBadGateway
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return "", http.StatusForbidden
	}
	if status != http.StatusOK {
		return "", http.StatusBadGateway
	}
	if identity.Owner || identity.ID == "" || identity.Project != grant.HubProject {
		return "", http.StatusForbidden
	}
	return token, http.StatusOK
}

func (p *portal) teamSession(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	session, cookie, status := p.authorizeSession(r)
	login := enterpriseURL(session.LoginURL)
	result := portalSession{Projects: []portalProject{}, EnterpriseLogin: login != nil}
	if status == http.StatusUnauthorized {
		portalJSON(w, http.StatusOK, result)
		return
	}
	if status != http.StatusOK {
		sessionError(w, status, "Execution session is unavailable")
		return
	}
	member, err := p.sessions.member(session.User)
	if err != nil {
		sessionError(w, http.StatusServiceUnavailable, "Team membership is unavailable")
		return
	}
	result.Authenticated, result.Login = true, session.User.Login
	if member.UserID == 0 {
		portalJSON(w, http.StatusOK, result)
		return
	}
	var executionProjects []portalProject
	status, _, err = p.sessions.request(r.Context(), p.sessions.execution, "/api/projects", http.MethodGet, nil, p.origin(r), cookie, "", &executionProjects)
	if err != nil || status != http.StatusOK {
		sessionError(w, http.StatusBadGateway, "Execution projects are unavailable")
		return
	}
	allowed := make(map[string]bool, len(executionProjects))
	for _, project := range executionProjects {
		allowed[project.ID] = true
	}
	for _, grant := range member.Projects {
		if !allowed[grant.ExecutionProject] {
			continue
		}
		token, status := p.sessions.hubToken(r.Context(), grant)
		if status == http.StatusForbidden {
			continue
		}
		if status != http.StatusOK {
			sessionError(w, status, "Hub membership is unavailable")
			return
		}
		var projects []portalProject
		status, _, err = p.sessions.request(r.Context(), p.sessions.hub, "/api/hub/v1/projects", http.MethodGet, nil, nil, nil, token, &projects)
		if status == http.StatusForbidden || status == http.StatusUnauthorized {
			continue
		}
		if err != nil || status != http.StatusOK {
			sessionError(w, http.StatusBadGateway, "Hub projects are unavailable")
			return
		}
		for _, project := range projects {
			if project.ID == grant.HubProject {
				result.Projects = append(result.Projects, project)
				break
			}
		}
	}
	sort.Slice(result.Projects, func(i, j int) bool { return result.Projects[i].ID < result.Projects[j].ID })
	portalJSON(w, http.StatusOK, result)
}

const taskLinkPeerHeader = "X-Mantis-Peer-Authorization"
const taskLinkPeerSelector = "peer_project"

func taskLinkPeerRead(method, route, project string) bool {
	switch method {
	case http.MethodPost:
		return route == "api/hub/v1/projects/task-link-activity"
	case http.MethodGet:
		fields := strings.Split(route, "/")
		return len(fields) == 9 && fields[3] == "projects" && fields[4] == project &&
			fields[5] == "tasks" && validProject(fields[6]) && fields[7] == "links" && validProject(fields[8])
	default:
		return false
	}
}

type teamHubProjectAccess struct {
	user   executionIdentity
	cookie *http.Cookie
	member teamMember
	token  string
}

func (p *portal) requireTeamHubProject(w http.ResponseWriter, r *http.Request, project string) (teamHubProjectAccess, bool) {
	session, cookie, status := p.authorizeSession(r)
	if status != http.StatusOK {
		sessionError(w, status, "Sign in to the execution site")
		return teamHubProjectAccess{}, false
	}
	member, err := p.sessions.member(session.User)
	if err != nil {
		sessionError(w, http.StatusServiceUnavailable, "Team membership is unavailable")
		return teamHubProjectAccess{}, false
	}
	var grant projectGrant
	for _, candidate := range member.Projects {
		if candidate.HubProject == project {
			grant = candidate
			break
		}
	}
	if grant.HubProject == "" {
		sessionError(w, http.StatusForbidden, "Team project access denied")
		return teamHubProjectAccess{}, false
	}
	status, _, err = p.sessions.request(r.Context(), p.sessions.execution, "/api/projects/"+grant.ExecutionProject,
		http.MethodGet, nil, p.origin(r), cookie, "", nil)
	if err != nil || status >= 500 {
		sessionError(w, http.StatusBadGateway, "Execution project authorization is unavailable")
		return teamHubProjectAccess{}, false
	}
	if status != http.StatusOK {
		sessionError(w, http.StatusForbidden, "Team project access denied")
		return teamHubProjectAccess{}, false
	}
	token, status := p.sessions.hubToken(r.Context(), grant)
	if status != http.StatusOK {
		sessionError(w, status, "Hub project access denied")
		return teamHubProjectAccess{}, false
	}
	return teamHubProjectAccess{user: session.User, cookie: cookie, member: member, token: token}, true
}

func (p *portal) teamHub(w http.ResponseWriter, r *http.Request) {
	project, route, found := strings.Cut(strings.TrimPrefix(r.URL.Path, teamHubPrefix), "/")
	if !found || !validProject(project) || !strings.HasPrefix(route, "api/hub/v1/") {
		http.NotFound(w, r)
		return
	}
	access, ok := p.requireTeamHubProject(w, r, project)
	if !ok {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	scoped := r.Clone(r.Context())
	scoped.Header.Set("Authorization", "Bearer "+access.token)
	// Only the Portal may supply a peer credential. An unverified selector
	// has the same upstream behavior as an omitted selector.
	scoped.Header.Del(taskLinkPeerHeader)
	query := scoped.URL.Query()
	peers := query[taskLinkPeerSelector]
	if len(peers) != 0 {
		query.Del(taskLinkPeerSelector)
		scoped.URL.RawQuery = query.Encode()
	}
	if len(peers) == 1 && peers[0] != project && validProject(peers[0]) && taskLinkPeerRead(r.Method, route, project) {
		for _, peer := range access.member.Projects {
			if peer.HubProject != peers[0] {
				continue
			}
			status, _, err := p.sessions.request(r.Context(), p.sessions.execution, "/api/projects/"+peer.ExecutionProject,
				http.MethodGet, nil, p.origin(r), access.cookie, "", nil)
			if err == nil && status == http.StatusOK {
				if peerToken, status := p.sessions.hubToken(r.Context(), peer); status == http.StatusOK {
					scoped.Header.Set(taskLinkPeerHeader, "Bearer "+peerToken)
				}
			}
			break
		}
	}
	// The portal has already checked the browser origin and replaced its
	// session with a scoped service credential for the internal Hub hop.
	scoped.Header.Del("Origin")
	http.StripPrefix(teamHubPrefix+project, p.hub).ServeHTTP(w, scoped)
}

func enterpriseURL(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost"))) {
		return nil
	}
	return u
}

func (p *portal) ssoStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	state, err := randomState()
	if err != nil {
		sessionError(w, http.StatusInternalServerError, "Unable to start sign-in")
		return
	}
	origin := p.origin(r)
	destination := strings.TrimPrefix(r.URL.Query().Get("return"), "#")
	if !strings.HasPrefix(destination, "/") || strings.ContainsAny(destination, "\r\n") || len(destination) > 2048 {
		destination = ""
	}
	query := url.Values{"state": {state}, "return": {destination}}
	callback := origin.ResolveReference(&url.URL{Path: p.config.Mount + authPrefix + "callback", RawQuery: query.Encode()})
	// The existing sign-in service constructs the provider URL for the callback.
	var session executionSession
	lookup := "/api/auth/current?" + url.Values{"return_url": {callback.String()}}.Encode()
	status, _, err := p.sessions.request(r.Context(), p.sessions.execution, lookup, http.MethodGet, nil, origin, nil, "", &session)
	if err != nil || status != http.StatusOK || enterpriseURL(session.LoginURL) == nil {
		sessionError(w, http.StatusServiceUnavailable, "Enterprise sign-in unavailable")
		return
	}
	p.setStateCookie(w, origin, state, 300)
	w.Header().Set("Cache-Control", "no-store")
	http.Redirect(w, r, session.LoginURL, http.StatusFound)
}

func randomState() (string, error) {
	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(random[:]), nil
}

func (p *portal) setStateCookie(w http.ResponseWriter, origin *url.URL, state string, maxAge int) {
	http.SetCookie(w, &http.Cookie{Name: oauthStateCookie, Value: state, Path: p.config.Mount + authPrefix,
		MaxAge: maxAge, SameSite: http.SameSiteLaxMode, HttpOnly: true, Secure: origin.Scheme == "https"})
}

func (p *portal) ssoCallback(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	origin := p.origin(r)
	query := r.URL.Query()
	state, code := query.Get("state"), query.Get("code")
	cookie, _ := r.Cookie(oauthStateCookie)
	if cookie == nil || state == "" || len(code) == 0 || len(code) > 2048 ||
		subtle.ConstantTimeCompare([]byte(cookie.Value), []byte(state)) != 1 {
		sessionError(w, http.StatusBadRequest, "Invalid enterprise sign-in callback")
		return
	}
	p.setStateCookie(w, origin, "", -1)
	body, _ := json.Marshal(map[string]string{"code": code})
	var session executionSession
	status, cookies, err := p.sessions.request(r.Context(), p.sessions.execution, "/api/auth/exchange", http.MethodPost, body, origin, nil, "", &session)
	if err != nil || status != http.StatusOK || session.User.ID <= 0 || session.User.Guest || !session.AuthRequired {
		sessionError(w, http.StatusUnauthorized, "Enterprise sign-in failed")
		return
	}
	for _, cookie := range cookies {
		if cookie.Name != executionCookie || cookie.Value == "" || !cookie.HttpOnly {
			continue
		}
		cookie.Path = p.config.Mount + "/"
		cookie.Domain = ""
		http.SetCookie(w, cookie)
		target := url.URL{Path: p.config.Mount + "/"}
		if destination := query.Get("return"); strings.HasPrefix(destination, "/") && !strings.ContainsAny(destination, "\r\n") && len(destination) <= 2048 {
			if decoded, err := url.PathUnescape(destination); err == nil {
				target.Fragment, target.RawFragment = decoded, destination
			}
		}
		w.Header().Set("Cache-Control", "no-store")
		http.Redirect(w, r, target.String(), http.StatusSeeOther)
		return
	}
	sessionError(w, http.StatusUnauthorized, "Enterprise session is unavailable")
}
