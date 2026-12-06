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

func TestBindLegacyRule_RecoversOriginalPin_WhenResponseIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project, slug = "legacy-rule-project", "legacy-checklist"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.PublishRule(ctx, owner, RuleInput{Slug: slug, Body: "Original checklist."}); err != nil {
		t.Fatal(err)
	}
	send := func(ctx context.Context, store *Store, input string, status int, fragment string) []byte {
		t.Helper()
		handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, APIPrefix+"/rules/bind", strings.NewReader(input))
		req.Header.Set("Authorization", "Bearer "+ownerCommandReceiptFixtureKey)
		req.Header.Set("Content-Type", "application/json")
		reply := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
		handler.ServeHTTP(reply, req)
		if reply.Code != status || (status == 0 && reply.Body.Len() != 0) || !strings.Contains(reply.Body.String(), fragment) {
			t.Fatalf("expected HTTP %d with %s, got %d %s", status, fragment, reply.Code, reply.Body.String())
		}
		return reply.Body.Bytes()
	}
	const command = `{"project":"legacy-rule-project","slug":"legacy-checklist","version":1,"request_id":"original-legacy-pin"}`

	// When the first binding commits and its database acknowledgment is lost.
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	send(interrupted, fail(cancel), command, 0, "")

	// Then the exact historical pin is recoverable, even after switching to following.
	original := send(ctx, peer, command, 200, `"version":1`)
	if _, err := writer.BindRule(ctx, owner, RuleBinding{Project: project, Slug: slug}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.PublishRule(ctx, owner, RuleInput{Slug: slug, Body: "New checklist."}); err != nil {
		t.Fatal(err)
	}
	if replay := send(ctx, peer, command, 200, `"version":1`); !bytes.Equal(replay, original) {
		t.Fatalf("legacy binding replay changed the original pin: %s", replay)
	}
	state, err := peer.Rules(ctx, owner, RuleQuery{Project: project})
	if err != nil || len(state.Rules) != 1 || state.Rules[0].Version != 2 {
		t.Fatalf("legacy binding replay changed the current selection: %+v (%v)", state, err)
	}
	send(ctx, peer, strings.Replace(command, `"version":1`, `"version":2`, 1), 409, "CONFLICT")
}

func TestPublishLegacyRule_RecoversOriginalRevision_WhenResponseIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	send := func(ctx context.Context, store *Store, input string, status int, fragment string) []byte {
		t.Helper()
		handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, APIPrefix+"/rules", strings.NewReader(input))
		req.Header.Set("Authorization", "Bearer "+ownerCommandReceiptFixtureKey)
		req.Header.Set("Content-Type", "application/json")
		reply := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
		handler.ServeHTTP(reply, req)
		if reply.Code != status || (status == 0 && reply.Body.Len() != 0) || !strings.Contains(reply.Body.String(), fragment) {
			t.Fatalf("expected HTTP %d with %s, got %d %s", status, fragment, reply.Code, reply.Body.String())
		}
		return reply.Body.Bytes()
	}
	const command = `{"slug":"literal-checklist","body":"Read {{ example }} literally.","request_id":"original-literal-rule"}`

	// When a global rule is committed and its response is lost.
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	send(interrupted, fail(cancel), command, 0, "")

	// Then another Hub recovers the first immutable revision after a new publish.
	original := send(ctx, peer, command, 200, `"version":1`)
	next, err := writer.PublishRule(ctx, owner, RuleInput{Slug: "literal-checklist", Body: "New checklist."})
	if err != nil || next.Version != 2 {
		t.Fatalf("expected one new revision, got %+v (%v)", next, err)
	}
	if replay := send(ctx, peer, command, 200, `"version":1`); !bytes.Equal(replay, original) {
		t.Fatalf("legacy publication replay changed the existing revision: %s", replay)
	}
	send(ctx, peer, strings.Replace(command, "Read", "Change", 1), 409, "CONFLICT")
	var body []byte
	var revisions int
	if err := peer.db.QueryRowContext(ctx, `SELECT body,(SELECT count(*) FROM rules WHERE slug='literal-checklist')
		FROM legacy_rule_publish_receipts WHERE slug='literal-checklist' AND request_id='original-literal-rule'`).Scan(&body, &revisions); err != nil ||
		revisions != 2 || bytes.Contains(body, []byte("example")) {
		t.Fatalf("legacy publication receipt duplicated a revision or its body: %d (%v)", revisions, err)
	}
}
