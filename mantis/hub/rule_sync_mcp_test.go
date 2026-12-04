// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

func TestRuleSyncReceipt_TracksTheInstalledManifestAndRejectsStaleReports(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	worker := connect(t, server.URL, f.token)
	f.request(t, "POST", "/rules", dispatchOwner, hub.RuleInput{Slug: "setup", Body: "Review the initial project rules."}, http.StatusOK, nil)
	f.request(t, "POST", "/rules/bind", dispatchOwner, hub.RuleBinding{Project: "demo", Slug: "setup"}, http.StatusOK, nil)
	scope := map[string]any{"project": "demo", "machine": "build-laptop", "workspace_id": strings.Repeat("a", 64), "target": "codex"}
	read := func() map[string]any {
		t.Helper()
		status, err := call[map[string]any](ctx, worker, "get_rule_sync_status", scope)
		requireNoError(t, err)
		return status
	}
	initial := read()
	if initial["state"] != "unreported" || initial["current_digest"] == "" {
		t.Fatalf("workspace without receipts has unexpected status: %+v", initial)
	}
	report := map[string]any{}
	for name, value := range scope {
		report[name] = value
	}
	report["manifest_digest"], report["expected_revision"], report["request_id"] = initial["current_digest"], 0, "install-first"
	first, err := call[map[string]any](ctx, worker, "report_rule_sync", report)
	requireNoError(t, err)
	replayed, err := call[map[string]any](ctx, worker, "report_rule_sync", report)
	requireNoError(t, err)
	if first["revision"] != float64(1) || !reflect.DeepEqual(first, replayed) || read()["state"] != "current" {
		t.Fatalf("synchronization was not durably recorded once: %+v %+v", first, replayed)
	}
	f.request(t, "POST", "/rules", dispatchOwner, hub.RuleInput{Slug: "setup", Body: "Review the updated project rules."}, http.StatusOK, nil)
	stale := read()
	if stale["state"] != "out_of_date" || stale["current_digest"] == initial["current_digest"] ||
		!reflect.DeepEqual(stale["receipt"], first) {
		t.Fatalf("rule publication did not mark the old receipt out of date: %+v", stale)
	}
	report["expected_revision"], report["request_id"] = 1, "install-stale"
	_, err = call[map[string]any](ctx, worker, "report_rule_sync", report)
	if hub.PublicFault(err).Code != "VERSION_CONFLICT" {
		t.Fatalf("stale file set was accepted as current: %v", err)
	}
	report["manifest_digest"], report["request_id"] = stale["current_digest"], "install-second"
	second, err := call[map[string]any](ctx, worker, "report_rule_sync", report)
	requireNoError(t, err)
	if second["revision"] != float64(2) || read()["state"] != "current" {
		t.Fatalf("new manifest did not supersede the old receipt: %+v", second)
	}
	otherWorkspace := map[string]any{"project": "demo", "machine": "build-laptop", "workspace_id": strings.Repeat("b", 64), "target": "codex"}
	other, err := call[map[string]any](ctx, worker, "get_rule_sync_status", otherWorkspace)
	requireNoError(t, err)
	if other["state"] != "unreported" {
		t.Fatalf("a different checkout inherited a receipt: %+v", other)
	}
	report["expected_revision"] = 2
	_, err = call[map[string]any](ctx, worker, "report_rule_sync", report)
	if hub.PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("receipt ID accepted different parameters: %v", err)
	}
	report["manifest_digest"], report["expected_revision"], report["request_id"] = initial["current_digest"], 0, "install-first"
	historical, err := call[map[string]any](ctx, worker, "report_rule_sync", report)
	requireNoError(t, err)
	if !reflect.DeepEqual(historical, first) || !reflect.DeepEqual(read()["receipt"], second) {
		t.Fatal("replaying a historical receipt changed the current workspace")
	}
	var readOnly hub.IssuedAgent
	f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "demo", Name: "Reader", Scope: "read"}, http.StatusOK, &readOnly)
	reader := connect(t, server.URL, readOnly.Token)
	status, err := call[map[string]any](ctx, reader, "get_rule_sync_status", scope)
	requireNoError(t, err)
	if status["state"] != "unreported" || status["can_report"] != false {
		t.Fatalf("reader could inspect a different Agent's confirmation: %+v", status)
	}
	_, err = call[map[string]any](ctx, reader, "report_rule_sync", report)
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("read credential submitted a sync receipt: %v", err)
	}
	project := map[string]string{"project": "demo"}
	mine, err := call[[]map[string]any](ctx, worker, "list_rule_sync_receipts", project)
	requireNoError(t, err)
	hidden, err := call[[]map[string]any](ctx, reader, "list_rule_sync_receipts", project)
	requireNoError(t, err)
	if len(mine) != 1 || !reflect.DeepEqual(mine[0], second) || len(hidden) != 0 {
		t.Fatalf("workspace list did not respect principal visibility: %+v %+v", mine, hidden)
	}
	_, err = call[map[string]any](ctx, worker, "get_rule_sync_status", map[string]any{
		"project": "another-project", "machine": "build-laptop", "workspace_id": strings.Repeat("a", 64), "target": "codex",
	})
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("cross-project sync status was not rejected: %v", err)
	}
}

func TestRuleSyncReceipt_ProjectOverviewTracksStalenessAndKeepsWorkspacePrivacy(t *testing.T) {
	f := newDispatchFixture(t)
	f.request(t, "POST", "/rules", dispatchOwner, hub.RuleInput{Slug: "workspace", Body: "First project rule."}, http.StatusOK, nil)
	f.request(t, "POST", "/rules/bind", dispatchOwner, hub.RuleBinding{Project: "demo", Slug: "workspace"}, http.StatusOK, nil)
	var observer hub.IssuedAgent
	f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "demo", Name: "Another workspace observer", Scope: "read"}, http.StatusOK, &observer)
	path := "/projects/demo/rule-sync-statuses"
	var hidden []map[string]any
	f.request(t, "GET", path, observer.Token, nil, http.StatusOK, &hidden)
	if len(hidden) != 0 {
		t.Fatal("overview claimed to know about an unreported workspace")
	}
	scope := hub.RuleSyncScope{Project: "demo", Machine: "build-machine", WorkspaceID: strings.Repeat("c", 64), Target: "codex"}
	install := func(revision int64, requestID string) {
		t.Helper()
		var status hub.RuleSyncStatus
		f.request(t, "POST", "/rules/workspaces/status", f.token, scope, http.StatusOK, &status)
		f.request(t, "POST", "/rules/workspaces/sync", f.token, hub.RuleSyncReport{RuleSyncScope: scope,
			ExpectedRevision: &revision, RequestID: requestID, ManifestDigest: status.CurrentDigest}, http.StatusOK, nil)
	}
	verify := func(bearer, expectedState string) {
		t.Helper()
		var states []struct {
			Receipt hub.RuleSyncReceipt `json:"receipt"`
			State   string              `json:"state"`
		}
		f.request(t, "GET", path, bearer, nil, http.StatusOK, &states)
		if len(states) != 1 || states[0].State != expectedState || states[0].Receipt.WorkspaceID != scope.WorkspaceID {
			t.Fatalf("unexpected project workspace status: %+v", states)
		}
	}
	install(0, "install-overview-first")
	verify(f.token, "current")
	verify(dispatchOwner, "current")
	f.request(t, "POST", "/rules", dispatchOwner, hub.RuleInput{Slug: "workspace", Body: "Second project rule."}, http.StatusOK, nil)
	verify(dispatchOwner, "out_of_date")
	verify(f.token, "out_of_date")
	f.request(t, "GET", path, observer.Token, nil, http.StatusOK, &hidden)
	if len(hidden) != 0 {
		t.Fatalf("observer could view another workspace: %+v", hidden)
	}
	install(1, "install-overview-current")
	verify(dispatchOwner, "current")
	f.request(t, "GET", "/projects/private/rule-sync-statuses", f.token, nil, http.StatusForbidden, nil)
	var worker hub.IdentityReport
	f.request(t, "GET", "/whoami", f.token, nil, http.StatusOK, &worker)
	f.request(t, "DELETE", "/agents/"+worker.ID, dispatchOwner, nil, http.StatusOK, nil)
	verify(dispatchOwner, "unavailable")
	f.request(t, "GET", path, f.token, nil, http.StatusUnauthorized, nil)
}
