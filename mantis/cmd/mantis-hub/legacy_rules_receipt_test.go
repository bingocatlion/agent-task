// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"mantis.local/mantis/hub"
)

func TestLegacyRuleCLI_ReplaysCommittedPublicationAndBinding(t *testing.T) {
	t.Run("disconnected response", func(t *testing.T) { testLegacyRuleCLIReplay(t, false) })
	t.Run("invalid acknowledgement", func(t *testing.T) { testLegacyRuleCLIReplay(t, true) })
}

func testLegacyRuleCLIReplay(t *testing.T, invalidAcknowledgment bool) {
	t.Helper()
	ctx := t.Context()
	database := filepath.Join(t.TempDir(), "hub.sqlite")
	writer, err := hub.Open(database, hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	if err := writer.Init(ctx); err != nil {
		t.Fatal(err)
	}
	peer, err := hub.Open(database, hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	const token = "synthetic-owner-token-for-legacy-rule-receipts"
	t.Setenv("MANTIS_TOKEN", token)
	owner, err := peer.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewHandler(writer, token)
	if err != nil {
		t.Fatal(err)
	}
	peerHandler, err := hub.NewHandler(peer, token)
	if err != nil {
		t.Fatal(err)
	}
	type attempt struct {
		input, result string
	}
	var mu sync.Mutex
	attempts := map[string][]attempt{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		input, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(input))
		rec := httptest.NewRecorder()
		prior := attempts[r.URL.Path]
		if len(prior) == 0 {
			handler.ServeHTTP(rec, r)
		} else {
			peerHandler.ServeHTTP(rec, r)
		}
		attempts[r.URL.Path] = append(prior, attempt{string(input), rec.Body.String()})
		if len(prior) != 0 || rec.Code != http.StatusOK {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(rec.Code)
			_, _ = w.Write(rec.Body.Bytes())
			return
		}
		switch r.URL.Path {
		case hub.APIPrefix + "/rules":
			_, err = peer.PublishRule(ctx, owner, hub.RuleInput{Slug: "review", Body: "A newer rule"})
		case hub.APIPrefix + "/rules/bind":
			newer := 2
			_, err = peer.BindRule(ctx, owner, hub.RuleBinding{Project: "demo", Slug: "review", Version: &newer})
		default:
			t.Errorf("unexpected request path %s", r.URL.Path)
		}
		if err != nil {
			t.Error(err)
		}
		if invalidAcknowledgment {
			var acknowledgment map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &acknowledgment); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if r.URL.Path == hub.APIPrefix+"/rules" {
				acknowledgment["body"] = "Another rule body"
			} else {
				acknowledgment["version"] = 2
			}
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(acknowledgment); err != nil {
				t.Error(err)
			}
			return
		}
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	file := filepath.Join(t.TempDir(), "rule.md")
	if err := os.WriteFile(file, []byte("The original literal rule"), 0600); err != nil {
		t.Fatal(err)
	}
	publishArgs := []string{"-url", server.URL, "-id", "review", "-file", file, "-rule-request-id", "original-publish"}
	if err := run(ctx, append([]string{"rules-publish"}, publishArgs...)); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, []string{"rules-bind", "-url", server.URL, "-project", "demo", "-id", "review", "-version", "1"}); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	published, bound := attempts[hub.APIPrefix+"/rules"], attempts[hub.APIPrefix+"/rules/bind"]
	mu.Unlock()
	if len(published) != 2 || published[0] != published[1] || len(bound) != 2 || bound[0] != bound[1] {
		t.Fatalf("the CLI did not recover identical keyed results: publish %d attempts, bind %d attempts", len(published), len(bound))
	}
	var publication hub.Rule
	var binding hub.RuleBinding
	if err := json.Unmarshal([]byte(published[1].result), &publication); err != nil || publication.Version != 1 {
		t.Fatalf("original publication was not recovered: %v, %d", err, publication.Version)
	}
	if err := json.Unmarshal([]byte(bound[1].result), &binding); err != nil || binding.Version == nil || *binding.Version != 1 {
		t.Fatalf("original binding was not recovered: %v", err)
	}
	if err := json.Unmarshal([]byte(bound[1].input), &binding); err != nil || !strings.HasPrefix(binding.RequestID, "rule-") {
		t.Fatalf("binding did not get an invocation-scoped request ID: %v", err)
	}
	if err := os.WriteFile(file, []byte("A conflicting body"), 0600); err != nil {
		t.Fatal(err)
	}
	var fault *hub.Fault
	if err := run(ctx, append([]string{"rules-publish"}, publishArgs...)); !errors.As(err, &fault) || fault.Code != "CONFLICT" {
		t.Fatalf("changed payload with the original key did not conflict: %v", err)
	}
	effective, err := peer.Rules(ctx, owner, hub.RuleQuery{Project: "demo", Target: "codex"})
	if err != nil || len(effective.Rules) != 1 || effective.Rules[0].Version != 2 {
		t.Fatalf("receipt replays changed the effective rule: %+v (%v)", effective.Rules, err)
	}
	if err := run(ctx, []string{"rules-bind", "-url", server.URL, "-project", "demo", "-id", "review", "-priority", "5"}); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.PublishRule(ctx, owner, hub.RuleInput{Slug: "review", Body: "Follow this new rule"}); err != nil {
		t.Fatal(err)
	}
	effective, err = peer.Rules(ctx, owner, hub.RuleQuery{Project: "demo", Target: "codex"})
	if err != nil || len(effective.Rules) != 1 || effective.Rules[0].Version != 3 {
		t.Fatalf("unpinned binding did not follow the next revision: %+v (%v)", effective.Rules, err)
	}
	if err := os.WriteFile(file, []byte{'r', 0xff, 0xfe}, 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, []string{"rules-publish", "-url", server.URL, "-id", "review", "-file", file}); err != nil {
		t.Fatalf("the CLI did not accept the same UTF-8 replacement as JSON encoding: %v", err)
	}
	effective, err = peer.Rules(ctx, owner, hub.RuleQuery{Project: "demo", Target: "codex"})
	if err != nil || len(effective.Rules) != 1 || effective.Rules[0].Body != "r\ufffd\ufffd" {
		t.Fatalf("the rule body differed from the JSON wire representation: %v", err)
	}
}
