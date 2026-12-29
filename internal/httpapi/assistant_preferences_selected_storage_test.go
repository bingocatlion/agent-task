// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestAssistantPreferencesUseSelectedAccountStorage(t *testing.T) {
	testAssistantPreferencesUseSelectedAccountStorage(t, cvAStore(t))
}

func TestMySQLAssistantPreferencesUseSelectedAccountStorage(t *testing.T) {
	t.Setenv("AGENTFLOW_TEST_MYSQL_DSN", os.Getenv("MANTIS_TEST_MYSQL_ASSISTANT_PREFERENCES_DSN"))
	testAssistantPreferencesUseSelectedAccountStorage(t, openSelectedMySQLFixture(t))
}

func TestPostgresAssistantPreferencesUseSelectedAccountStorage(t *testing.T) {
	t.Setenv("MANTIS_EXECUTION_TEST_POSTGRES_CATALOG_DSN", os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_ASSISTANT_PREFERENCES_DSN"))
	testAssistantPreferencesUseSelectedAccountStorage(t, openSelectedPostgresFixture(t))
}

func testAssistantPreferencesUseSelectedAccountStorage(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "assistant-preferences-selected-storage-test")
	t.Setenv(approvalEgressAllowCIDRsEnv, "127.0.0.1/32,::1/128")
	primary := cvAStore(t)

	var primaryCalls, selectedCalls atomic.Int32
	provider := func(calls *atomic.Int32, key, model string) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if r.Method != http.MethodGet || r.URL.Path != "/v1/models" ||
				r.Header.Get("Authorization") != "Bearer "+key {
				http.Error(w, "unexpected fixture request", http.StatusForbidden)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"id": model}}})
		}))
		t.Cleanup(s.Close)
		return s
	}
	primaryProvider := provider(&primaryCalls, "primary-fixture-key", "primary-fixture-model")
	selectedProvider := provider(&selectedCalls, "selected-fixture-key", "selected-fixture-model")

	const userID = 47
	user := domain.User{ID: userID, LoginName: "selected-preference-owner"}
	if err := primary.PutUser(domain.User{ID: userID, LoginName: "primary-preference-owner"}); err != nil {
		t.Fatal(err)
	}
	if err := selected.PutUser(user); err != nil {
		t.Fatal(err)
	}
	seed := func(s *repo.Store, origin, key, model, instructions string) {
		t.Helper()
		if _, err := s.PutAssistantPreferences(userID, domain.AssistantPreferences{
			Instructions:       instructions,
			ApprovalReviewMode: domain.ApprovalReviewModeAPI,
			ApprovalReviewAPI: &domain.ApprovalReviewAPIConfig{
				Protocol: runtime.AgentCLIProtocolChat, BaseURL: origin + "/v1", APIKey: key, Model: model,
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	seed(primary, primaryProvider.URL, "primary-fixture-key", "primary-fixture-model", "other account instructions")
	seed(selected, selectedProvider.URL, "selected-fixture-key", "selected-fixture-model", "selected account instructions")

	newRouter := func(accounts accountstore.Store) http.Handler {
		t.Helper()
		router, background := NewWithNotificationsAndBackground(t.Context(), primary,
			engine.New(primary, runtime.NewManager(t.TempDir())), tracker.NewService(), "", "", notification.New(primary),
			BackgroundOptions{ExecutionStorage: ExecutionHTTPStorage{Accounts: accounts}})
		t.Cleanup(background.Stop)
		return router
	}
	router := newRouter(selected.UsersRepo)
	handler := &assistantHandlers{deps: &deps{repo: primary, accountStore: selected.UsersRepo}}
	if prefs := handler.approvalReviewPreferences(userID); prefs.ApprovalReviewAPI == nil ||
		prefs.ApprovalReviewAPI.APIKey != "selected-fixture-key" {
		t.Error("runtime approval did not use the selected account")
	}
	const preferences = "/api/assistant/preferences"
	const probe = "/api/assistant/approval-review/probe"

	got := requestJSONAuthed[domain.AssistantPreferences](t, router, user, http.MethodGet, preferences, nil, http.StatusOK)
	if got.Instructions != "selected account instructions" || got.ApprovalReviewAPI == nil ||
		got.ApprovalReviewAPI.Model != "selected-fixture-model" || got.ApprovalReviewAPI.APIKey != "" ||
		!got.ApprovalReviewAPI.APIKeyConfigured {
		t.Error("the preferences response did not use the selected account or redact its key")
	}
	result := requestJSONAuthed[cliModelProbeResult](t, router, user, http.MethodPost, probe,
		map[string]string{"protocol": runtime.AgentCLIProtocolChat}, http.StatusOK)
	if result.Error != "" || len(result.Models) != 1 || result.Models[0].ID != "selected-fixture-model" ||
		primaryCalls.Load() != 0 || selectedCalls.Load() != 1 {
		t.Errorf("the model probe did not use the selected provider: primary calls %d, selected calls %d", primaryCalls.Load(), selectedCalls.Load())
	}

	requestJSONAuthed[domain.AssistantPreferences](t, router, user, http.MethodPut, preferences,
		domain.AssistantPreferences{Instructions: "updated selected preference",
			ApprovalReviewMode: domain.ApprovalReviewModeAPI,
			ApprovalReviewAPI: &domain.ApprovalReviewAPIConfig{
				Protocol: runtime.AgentCLIProtocolChat, BaseURL: selectedProvider.URL + "/v1", Model: "selected-fixture-model",
			}}, http.StatusOK)
	if stored := selected.AssistantPreferences(userID); stored.Instructions != "updated selected preference" ||
		stored.ApprovalReviewAPI == nil || stored.ApprovalReviewAPI.APIKey != "selected-fixture-key" {
		t.Error("saving masked preferences did not preserve the selected account's existing key")
	}
	if stored := primary.AssistantPreferences(userID); stored.Instructions != "other account instructions" ||
		stored.ApprovalReviewAPI == nil || stored.ApprovalReviewAPI.APIKey != "primary-fixture-key" {
		t.Error("saving selected preferences modified the other account")
	}

	// A selected accounts adapter that does not provide preference storage must
	// never disclose or use a different backend's preferences.
	adapterWithoutPreferences := struct{ accountstore.Store }{Store: selected.UsersRepo}
	withoutPreferences := newRouter(adapterWithoutPreferences)
	requestJSONAuthed[map[string]any](t, withoutPreferences, user, http.MethodGet, preferences, nil, http.StatusServiceUnavailable)
	requestJSONAuthed[cliModelProbeResult](t, withoutPreferences, user, http.MethodPost, probe,
		map[string]string{"protocol": runtime.AgentCLIProtocolChat}, http.StatusServiceUnavailable)
	if primaryCalls.Load() != 0 || selectedCalls.Load() != 1 {
		t.Error("a missing preference capability made an outbound provider call")
	}
}
