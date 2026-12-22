// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"crypto/subtle"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

const managedConsoleRoute = APIPrefix + "/console/portal/sessions"
const managedConsoleBridgeHeader = "X-Mantis-Console-Bridge"

// WithManagedConsolePortal enables the SQLite account broker on explicit
// installation configuration. Its bridge proof cannot authenticate Hub work.
func WithManagedConsolePortal(ctx context.Context, store *Store, ownerKey, keyFile string, next http.Handler) (http.Handler, error) {
	key, err := readManagedConsoleBridge(keyFile)
	if err != nil {
		return nil, err
	}
	if key == ownerKey {
		return nil, errors.New("the Portal console bridge credential must be separate from the Hub owner credential")
	}
	available, err := sqlite.ManagedConsoleAvailable(ctx, store.db)
	if err != nil {
		return nil, err
	}
	if !available {
		return nil, errors.New("Portal console self-service requires SQLite migration 066")
	}
	var knownCredential bool
	if err := store.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM agent_credentials WHERE token_hash=?)", hash(key)).Scan(&knownCredential); err != nil {
		return nil, err
	}
	if knownCredential {
		return nil, errors.New("the Portal console bridge credential must be separate from existing Hub credentials")
	}
	return managedConsoleRoutes(key, next, store, func(ctx context.Context, bearer string) (Actor, error) {
		return store.Authenticate(ctx, bearer, ownerKey)
	}), nil
}

type managedConsoleActions interface {
	issueManagedConsoleSession(context.Context, Actor, managedConsoleIssueInput) (managedConsoleIssue, error)
	listManagedConsoleSessions(context.Context, Actor, managedConsoleListInput) (managedConsolePage, error)
	revokeManagedConsoleSession(context.Context, Actor, managedConsoleRevokeInput) (storage.ManagedConsoleSession, error)
}

func managedConsoleRoutes(key string, next http.Handler, actions managedConsoleActions, authenticate func(context.Context, string) (Actor, error)) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", next)
	protect := func(handler http.Handler) http.Handler {
		authenticated := withHubActor(accessREST, handler, authenticate)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			values := r.Header.Values(managedConsoleBridgeHeader)
			if len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte(key)) != 1 {
				writeFault(w, fault("UNAUTHORIZED", "An authenticated Portal bridge is required."))
				return
			}
			request := r.Clone(r.Context())
			request.Header.Del(managedConsoleBridgeHeader)
			authenticated.ServeHTTP(w, request)
		})
	}
	mux.Handle("POST "+managedConsoleRoute, protect(limitedAction(4<<10, actions.issueManagedConsoleSession)))
	mux.Handle("POST "+managedConsoleRoute+"/list", protect(limitedAction(4<<10, actions.listManagedConsoleSessions)))
	mux.Handle("POST "+managedConsoleRoute+"/revoke", protect(limitedAction(4<<10, actions.revokeManagedConsoleSession)))
	return mux
}

func readManagedConsoleBridge(path string) (string, error) {
	invalid := errors.New("invalid Portal console bridge key file")
	file, err := os.Open(path)
	if err != nil {
		return "", invalid
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 1024 {
		return "", invalid
	}
	data, err := io.ReadAll(io.LimitReader(file, 1025))
	if err != nil || len(data) > 1024 {
		return "", invalid
	}
	key := strings.TrimSpace(string(data))
	if !validOwnerKey(key) || strings.IndexFunc(key, func(r rune) bool { return r < '!' || r > '~' }) >= 0 {
		return "", invalid
	}
	return key, nil
}
