// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"regexp"

	"mantis.local/mantis/hub"
)

type consoleAccount struct {
	User    string `json:"user_id"`
	Project string `json:"project"`
	Digest  string `json:"token_sha256"`
}
type consoleRegistration struct {
	Session    string `json:"session,omitempty"`
	Source     string `json:"source,omitempty"`
	Definition string `json:"definition,omitempty"`
	Nonce      string `json:"nonce"`
}

var consoleKey = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,48}$`)
var consoleNonce = regexp.MustCompile(`^[a-zA-Z0-9_-]{26,80}$`)

// The standalone installation supplies its own trusted account-to-project mapping.
// Only session credentials reach the task API. The bootstrap token cannot claim a lease.
type consoleSessionRegistrar func(context.Context, hub.AgentInput, hub.InstanceRegistration) (hub.IssuedAgent, error)

func consoleRegistrationHandler(store *hub.Store, ownerKey, file string, next http.Handler) (http.Handler, error) {
	return withConsoleRegistration(file, next, func(ctx context.Context, in hub.AgentInput, session hub.InstanceRegistration) (hub.IssuedAgent, error) {
		actor, err := store.Authenticate(ctx, ownerKey, ownerKey)
		if err != nil {
			return hub.IssuedAgent{}, err
		}
		return store.RegisterInstance(ctx, actor, in, session)
	})
}

func withConsoleRegistration(file string, next http.Handler, register consoleSessionRegistrar) (http.Handler, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var accounts []consoleAccount
	if err = json.Unmarshal(data, &accounts); err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, a := range accounts {
		digest, e := hex.DecodeString(a.Digest)
		if !consoleKey.MatchString(a.User) || !consoleKey.MatchString(a.Project) || e != nil || len(digest) != 32 || hex.EncodeToString(digest) != a.Digest || seen[a.Digest] {
			return nil, errors.New("invalid or duplicate console account mapping")
		}
		seen[a.Digest] = true
	}
	mux := http.NewServeMux()
	mux.Handle("/", next)
	mux.HandleFunc("POST "+hub.APIPrefix+"/console/sessions", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		var raw string
		if header := r.Header.Get("Authorization"); len(header) > 7 && header[:7] == "Bearer " {
			raw = header[7:]
		}
		sum := sha256.Sum256([]byte(raw))
		digest := hex.EncodeToString(sum[:])
		var account *consoleAccount
		for i := range accounts {
			if subtle.ConstantTimeCompare([]byte(accounts[i].Digest), []byte(digest)) == 1 {
				account = &accounts[i]
			}
		}
		if account == nil || len(raw) < 32 {
			http.Error(w, "invalid account credential", 401)
			return
		}
		var in consoleRegistration
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&in) != nil || !consoleNonce.MatchString(in.Nonce) {
			http.Error(w, "invalid session nonce", 400)
			return
		}
		// Never expose the replay proof in a visible session name.
		id := sha256.Sum256([]byte(account.User + "\x00" + account.Project + "\x00" + in.Nonce))
		if in.Session == "" {
			in.Session = in.Nonce
		}
		if in.Source == "" {
			in.Source = "console"
		}
		if !consoleNonce.MatchString(in.Session) || (in.Source != "console" && in.Source != "platform") || len(in.Definition) > 128 {
			http.Error(w, "invalid session context", 400)
			return
		}
		session := sha256.Sum256([]byte(account.User + "\x00" + account.Project + "\x00" + in.Session))
		registration := hub.InstanceRegistration{OwnerUserID: account.User, SessionID: "s_" + hex.EncodeToString(session[:16]), Source: in.Source, DefinitionID: in.Definition}
		// Bind the immutable session context into the creation receipt fingerprint.
		labelHash := sha256.Sum256([]byte(in.Nonce + "\x00" + registration.SessionID + "\x00" + in.Source + "\x00" + in.Definition))
		issued, e := register(r.Context(), hub.AgentInput{Project: account.Project, Name: in.Source + "/" + account.User + "/" + hex.EncodeToString(labelHash[:8]), Scope: "write", RequestID: "console-" + hex.EncodeToString(id[:])}, registration)
		if e != nil {
			http.Error(w, "session registration unavailable", 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(issued)
	})
	return mux, nil
}
