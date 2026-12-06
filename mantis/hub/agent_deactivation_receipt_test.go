// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAgentDeactivationReplaysWithoutRevokingReplacementCredentials(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const ownerToken = ownerCommandReceiptFixtureKey
	if _, err := writer.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	first, err := writer.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "First Agent"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := writer.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Second Agent"})
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := writer.IssueCredential(ctx, owner, first.ID, IssueCredentialInput{Label: "Existing workspace"})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := writer.Authenticate(ctx, first.Token, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	_, err = writer.Import(ctx, owner, ImportInput{Project: "demo", Change: "runner", Entries: []ImportEntry{{
		Key: "1.1", Title: "Dispatch running during deactivation", Fingerprint: strings.Repeat("a", 64),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	binding, err := writer.PutDispatchBinding(ctx, owner, DispatchBinding{Project: "demo", BaseURL: "http://127.0.0.1:7412",
		PlatformProject: "workflows", WorkflowID: "build", RunnerID: "runner-one", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	dispatch, err := writer.ReserveKeyedDispatch(ctx, worker, DispatchInput{ClaimInput: ClaimInput{Project: "demo"},
		RequestID: "in-flight-runner", BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID})
	if err != nil || dispatch == nil {
		t.Fatalf("could not reserve a Runner dispatch: %v", err)
	}
	open := func(store *Store) http.Handler {
		t.Helper()
		handler, err := NewHandler(store, ownerToken)
		if err != nil {
			t.Fatal(err)
		}
		return handler
	}
	revoke := func(ctx context.Context, handler http.Handler, id string, status int, code string) {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, http.MethodDelete, APIPrefix+"/agents/"+id+"?request_id=disable-first", nil)
		req.Header.Set("Authorization", "Bearer "+ownerToken)
		out := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
		handler.ServeHTTP(out, req)
		if out.Code != status || (status == 0 && out.Body.Len() != 0) || (code != "" && !strings.Contains(out.Body.String(), code)) {
			t.Fatalf("deactivation response HTTP %d %s, expected %d %s", out.Code, out.Body.String(), status, code)
		}
	}
	caller := open(peer)
	assertDispatchCancellation := func(wanted bool) {
		t.Helper()
		current, err := peer.TaskDispatch(ctx, owner, "demo", dispatch.TaskID)
		if err != nil || current.Dispatch == nil || current.Dispatch.CancelRequested != wanted {
			t.Fatalf("expected Runner cancellation=%t: %+v (%v)", wanted, current.Dispatch, err)
		}
	}
	if _, err := writer.db.ExecContext(ctx, `CREATE TRIGGER reject_deactivation_receipt BEFORE INSERT ON command_receipts
		WHEN NEW.kind='agent-deactivation' BEGIN SELECT RAISE(ABORT,'test receipt rejection'); END`); err != nil {
		t.Fatal(err)
	}
	revoke(ctx, caller, first.ID, http.StatusInternalServerError, "INTERNAL")
	assertDispatchCancellation(false)
	if _, err := peer.Authenticate(ctx, sibling.Token, ownerToken); err != nil {
		t.Fatalf("receipt rollback disabled a sibling credential: %v", err)
	}
	if _, err := writer.db.ExecContext(ctx, "DROP TRIGGER reject_deactivation_receipt"); err != nil {
		t.Fatal(err)
	}
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	revoke(interrupted, open(fail(cancel)), first.ID, 0, "")
	if interrupted.Err() == nil {
		t.Fatal("the test did not interrupt the database commit response")
	}
	revoke(ctx, caller, first.ID, http.StatusOK, "")
	assertDispatchCancellation(true)
	revoke(ctx, caller, second.ID, http.StatusConflict, "CONFLICT")
	if _, err := peer.Authenticate(ctx, second.Token, ownerToken); err != nil {
		t.Fatalf("same request ID affected a different Agent: %v", err)
	}

	replacement, err := peer.RotateCredentials(ctx, owner, first.ID, RotateCredentialInput{})
	if err != nil {
		t.Fatal(err)
	}
	revoke(ctx, caller, first.ID, http.StatusOK, "")
	if _, err := peer.Authenticate(ctx, replacement.Token, ownerToken); err != nil {
		t.Fatalf("historical replay disabled the replacement credential: %v", err)
	}
	for _, token := range []string{first.Token, sibling.Token} {
		if _, err := peer.Authenticate(ctx, token, ownerToken); PublicFault(err).Code != "UNAUTHORIZED" {
			t.Fatalf("the retired credential became active again: %v", err)
		}
	}
	var events, receipts, dispatchEvents int
	if err := peer.db.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM events WHERE project='demo' AND kind='agent_revoked'),
		(SELECT count(*) FROM command_receipts WHERE project='demo' AND kind='agent-deactivation'),
		(SELECT count(*) FROM events WHERE project='demo' AND kind='dispatch_authority_revoked')`).Scan(&events, &receipts, &dispatchEvents); err != nil ||
		events != 1 || receipts != 1 || dispatchEvents != 1 {
		t.Fatalf("expected one Agent event, receipt and Runner cancellation event, got %d, %d, %d: %v", events, receipts, dispatchEvents, err)
	}
}
