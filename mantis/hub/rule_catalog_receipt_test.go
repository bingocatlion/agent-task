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

func TestCreateRuleSet_RecoversOriginalResult_WhenResponseIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)

	send := func(ctx context.Context, store *Store, body string, status int, fragment string) []byte {
		t.Helper()
		handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, APIPrefix+"/rule-sets", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+ownerCommandReceiptFixtureKey)
		req.Header.Set("Content-Type", "application/json")
		reply := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
		handler.ServeHTTP(reply, req)
		if reply.Code != status || (status == 0 && reply.Body.Len() != 0) || !strings.Contains(reply.Body.String(), fragment) {
			t.Fatalf("expected HTTP %d with %s, got %d %s", status, fragment, reply.Code, reply.Body.String())
		}
		return reply.Body.Bytes()
	}

	const slug = "replayable-rule-set"
	const command = `{"slug":"replayable-rule-set","name":"Original rule set","request_id":"create-rule-set-original"}`

	// When the database commits but the writer cannot report the outcome.
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	send(interrupted, fail(cancel), command, 0, "")

	// Then the original request recovers the creation response across instances.
	original := send(ctx, peer, command, 200, `"latest_release":0`)
	if bytes.Contains(original, []byte("request_id")) {
		t.Fatal("the creation response exposes transient request coordinates")
	}
	zero := 0
	if _, err := writer.PutRuleFile(ctx, owner, RuleFileInput{RuleSet: slug, LogicalPath: "AGENTS.md",
		Body: "Review the changes.", ExpectedVersion: &zero}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.ReleaseRuleSet(ctx, owner, RuleSetReleaseInput{RuleSet: slug, ExpectedRelease: &zero,
		RequestID: "replayable-rule-set-release"}); err != nil {
		t.Fatal(err)
	}
	if replay := send(ctx, peer, command, 200, `"latest_release":0`); !bytes.Equal(replay, original) {
		t.Fatalf("expected original creation response after publication, got %s", replay)
	}
	send(ctx, peer, strings.Replace(command, "Original rule set", "Different name", 1), 409, "CONFLICT")
}

func TestWriteRuleDraft_RecoversOriginalResult_WhenCurrentGrantAllows(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project, slug = "draft-project", "replayable-draft"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.CreateRuleSet(ctx, owner, RuleSetInput{Slug: slug, Name: "Draft receipt"}); err != nil {
		t.Fatal(err)
	}
	editor, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Draft editor", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	enabled, version := true, int64(0)
	grant := RuleGrantInput{RuleGrantActor: RuleGrantActor{Project: project, AgentID: editor.ID},
		Resource: ruleSetResource, ResourceID: slug, Action: editRuleDraft, Channel: accessREST, Enabled: &enabled, ExpectedVersion: &version}
	saved, err := writer.PutRuleGrant(ctx, owner, grant)
	if err != nil {
		t.Fatal(err)
	}

	send := func(ctx context.Context, store *Store, input string, status int, fragment string) []byte {
		t.Helper()
		handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodPut, APIPrefix+"/rule-sets/files", strings.NewReader(input))
		req.Header.Set("Authorization", "Bearer "+editor.Token)
		req.Header.Set("Content-Type", "application/json")
		reply := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
		handler.ServeHTTP(reply, req)
		if reply.Code != status || (status == 0 && reply.Body.Len() != 0) || !strings.Contains(reply.Body.String(), fragment) {
			t.Fatalf("expected HTTP %d with %s, got %d %s", status, fragment, reply.Code, reply.Body.String())
		}
		return reply.Body.Bytes()
	}
	const command = `{"rule_set":"replayable-draft","logical_path":"AGENTS.md","body":"Original delegated rule.","expected_version":0,"request_id":"write-draft-original"}`

	// When the delegated draft commits before the client sees a result.
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	send(interrupted, fail(cancel), command, 0, "")

	// Then retry recovers the original reply and creates no extra revision.
	original := send(ctx, peer, command, 200, `"version":1`)
	one := 1
	revision, err := writer.PutRuleFile(ctx, owner, RuleFileInput{RuleSet: slug, LogicalPath: "AGENTS.md", Body: "A newer rule.", ExpectedVersion: &one})
	if err != nil || revision.Version != 2 {
		t.Fatalf("failed to create a later draft: %+v (%v)", revision, err)
	}
	if replay := send(ctx, peer, command, 200, `"version":1`); !bytes.Equal(replay, original) {
		t.Fatalf("expected original draft response, got %s", replay)
	}
	send(ctx, peer, strings.Replace(command, "Original", "Changed", 1), 409, "CONFLICT")
	enabled, version = false, saved.Version
	if _, err := writer.PutRuleGrant(ctx, owner, grant); err != nil {
		t.Fatal(err)
	}
	send(ctx, peer, command, 403, "FORBIDDEN")

	var receipt []byte
	var events int
	if err := peer.db.QueryRowContext(ctx, `SELECT body,
		(SELECT count(*) FROM events WHERE project=? AND kind='rule.draft_changed')
		FROM rule_catalog_receipts WHERE slug=? AND request_id='write-draft-original'`, project, slug).Scan(&receipt, &events); err != nil ||
		events != 1 || bytes.Contains(receipt, []byte("Original delegated rule")) {
		t.Fatalf("draft receipt retained rule content or duplicated project events (%d): %v", events, err)
	}
}
