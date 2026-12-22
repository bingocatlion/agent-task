// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

const consolePortalPrefix = "/api/mantis-portal/console/"
const consoleBridgeHeader = "X-Mantis-Console-Bridge"
const consoleHubRoute = "/api/hub/v1/console/portal/sessions"

type portalConsoleInput struct {
	RequestID  string `json:"request_id,omitempty"`
	Group      string `json:"session,omitempty"`
	After      string `json:"after,omitempty"`
	InstanceID string `json:"instance_id,omitempty"`
}

type portalConsoleSession struct {
	ID        string    `json:"id"`
	Project   string    `json:"project"`
	SessionID string    `json:"session_id"`
	StartedAt time.Time `json:"started_at"`
	ExpiresAt time.Time `json:"expires_at"`
	State     string    `json:"state"`
}

type portalConsoleIssue struct {
	Session portalConsoleSession `json:"session"`
	Token   string               `json:"token,omitempty"`
}

type portalConsolePage struct {
	Sessions   []portalConsoleSession `json:"sessions"`
	NextCursor string                 `json:"next_cursor,omitempty"`
}

func readPortalConsoleBridge(file string) (string, error) {
	data, err := readTeamFile(file, 1024, true)
	key := strings.TrimSpace(string(data))
	if err != nil || len(key) < 32 || len(key) > 512 || strings.IndexFunc(key, func(r rune) bool { return r < '!' || r > '~' }) >= 0 {
		return "", errors.New("invalid Portal console bridge key file")
	}
	return key, nil
}

func (p *portal) teamConsoleSessions(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	project, operation, found := strings.Cut(strings.TrimPrefix(r.URL.Path, consolePortalPrefix), "/")
	if !found || !validProject(project) || (operation != "sessions" && operation != "sessions/list" && operation != "sessions/revoke") {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	access, ok := p.requireTeamHubProject(w, r, project)
	if !ok {
		return
	}
	var input portalConsoleInput
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil || decoder.Decode(new(any)) != io.EOF {
		sessionError(w, http.StatusBadRequest, "Invalid console request.")
		return
	}
	var result any
	switch operation {
	case "sessions":
		if input.RequestID == "" || input.After != "" || input.InstanceID != "" {
			sessionError(w, http.StatusBadRequest, "Supply an issuance request ID and an optional session group.")
			return
		}
		result = new(portalConsoleIssue)
	case "sessions/list":
		if input.RequestID != "" || input.Group != "" || input.InstanceID != "" {
			sessionError(w, http.StatusBadRequest, "Supply an optional pagination cursor.")
			return
		}
		result = new(portalConsolePage)
	case "sessions/revoke":
		if input.InstanceID == "" || input.RequestID != "" || input.Group != "" || input.After != "" {
			sessionError(w, http.StatusBadRequest, "Supply the console instance ID.")
			return
		}
		result = new(portalConsoleSession)
	}
	// The browser cannot supply either the account coordinate or the bridge
	// credential. Both are attached after checking the existing project grant.
	body, err := json.Marshal(struct {
		portalConsoleInput
		Project   string `json:"project"`
		AccountID int64  `json:"execution_user_id"`
	}{input, project, access.user.ID})
	if err != nil {
		sessionError(w, http.StatusInternalServerError, "Console request is unavailable.")
		return
	}
	status, _, err := p.sessions.requestWithConsoleBridge(r.Context(), p.sessions.hub,
		consoleHubRoute+strings.TrimPrefix(operation, "sessions"), http.MethodPost, body, nil, nil, access.token, result, p.consoleBridge)
	if err != nil || status >= 500 {
		sessionError(w, http.StatusBadGateway, "Console sessions are unavailable.")
		return
	}
	switch status {
	case http.StatusOK:
		portalJSON(w, status, result)
	case http.StatusBadRequest, http.StatusConflict, http.StatusNotFound:
		sessionError(w, status, "The console request could not be completed.")
	case http.StatusUnauthorized, http.StatusForbidden:
		sessionError(w, http.StatusForbidden, "Console session access denied.")
	default:
		sessionError(w, http.StatusBadGateway, "Console sessions are unavailable.")
	}
}
