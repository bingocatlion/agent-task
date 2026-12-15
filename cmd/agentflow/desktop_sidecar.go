// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"fmt"
	"net"
	"os"
	"strconv"

	"agentflow/internal/domain"
	"agentflow/internal/httpapi"
	"agentflow/internal/repo"
)

func validateDesktopSidecar(db executionDatabase, address, role, cert, key string) error {
	if db.driver != "sqlite" || role != "all" || cert != "" || key != "" {
		return fmt.Errorf("desktop sidecar requires SQLite, the all role, and plain loopback HTTP")
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil || host != "127.0.0.1" {
		return fmt.Errorf("desktop sidecar requires -addr 127.0.0.1:<port>")
	}
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil || strconv.FormatUint(number, 10) != port {
		return fmt.Errorf("desktop sidecar port must be between 0 and 65535")
	}
	return nil
}

func forceDesktopEnvironment() {
	// A desktop child must be authenticated and stop within the parent
	// process's shutdown window. Team settings must not weaken either.
	_ = os.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	_ = os.Setenv("AGENTFLOW_DRAIN_TIMEOUT", "2s")
	_ = os.Unsetenv("AGENTFLOW_TRUST_IDENTITY_HEADERS")
}

// The service login is reserved to the desktop and cannot be entered in the
// normal password registration flow. Its durable ID identifies dispatches
// after a restart. The bearer secret is never written to the execution database.
func desktopDispatchOptions(store *repo.Store) (*httpapi.DesktopDispatchOptions, error) {
	token := os.Getenv("MANTIS_DESKTOP_DISPATCH_TOKEN")
	if token == "" {
		return nil, nil
	}
	if len(token) != 64 {
		return nil, fmt.Errorf("invalid desktop dispatch credential")
	}
	for _, byte := range []byte(token) {
		if (byte < '0' || byte > '9') && (byte < 'a' || byte > 'f') {
			return nil, fmt.Errorf("invalid desktop dispatch credential")
		}
	}
	const login = "mantis@desktop.internal"
	user, found := store.UserByLoginName(login)
	if !found {
		if err := store.PutUser(domain.User{LoginName: login, ChineseName: "Mantis Hub"}); err != nil {
			return nil, fmt.Errorf("provision desktop dispatch identity: %w", err)
		}
		user, found = store.UserByLoginName(login)
	}
	if !found || user.ID <= 0 || domain.IsPlatformAdmin(user) {
		return nil, fmt.Errorf("desktop dispatch identity must exist without platform administration")
	}
	return &httpapi.DesktopDispatchOptions{UserID: user.ID, Token: token}, nil
}
