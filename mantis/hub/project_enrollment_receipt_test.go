// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
	"time"
)

func TestProjectCreationReplaysTheOriginalPolicyAfterCommitLoss(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	draft := Project{ID: "demo", RequestID: "create-demo"}
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	failed := fail(cancel)
	if got, err := failed.CreateProject(interrupted, owner, draft); PublicFault(err).Code != "COMMIT_UNKNOWN" ||
		interrupted.Err() == nil || got.ID != "" {
		t.Fatalf("expected an unknown project commit recoverable by request ID, got %v", err)
	}
	retry := draft
	retry.UnblockOn = "review"
	got, err := peer.CreateProject(ctx, owner, retry)
	if err != nil || got != (Project{ID: "demo", UnblockOn: "review"}) {
		t.Fatalf("project replay changed the original response: %+v (%v)", got, err)
	}
	retry.UnblockOn = "done"
	if _, err := peer.CreateProject(ctx, owner, retry); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("request ID accepted a different project policy: %v", err)
	}
	if _, err := peer.CreateProject(ctx, owner, Project{ID: draft.ID}); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("unkeyed create did not report an existing project: %v", err)
	}
	var projects, receipts, events int
	err = writer.db.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM projects WHERE id='demo'),
		(SELECT count(*) FROM command_receipts WHERE project='demo' AND kind='project-creation'),
		(SELECT count(*) FROM events WHERE project='demo' AND kind='project_created')`).Scan(&projects, &receipts, &events)
	if err != nil || projects != 1 || receipts != 1 || events != 1 {
		t.Fatalf("project, receipt and event do not form one commit: %d, %d, %d (%v)", projects, receipts, events, err)
	}
}

func TestEnrollmentIssuanceRecoversOnlyTheOriginalUnusedCode(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	if _, err := writer.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	draft := AgentInput{Project: "demo", RequestID: "issue-demo"}
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	failed := fail(cancel)
	if got, err := failed.CreateEnrollment(interrupted, owner, draft); PublicFault(err).Code != "COMMIT_UNKNOWN" ||
		interrupted.Err() == nil || got.Code != "" {
		t.Fatalf("expected an unknown issuance commit without a code in the response, got %v", err)
	}
	draft.Scope = "write"
	invite, err := peer.CreateEnrollment(ctx, owner, draft)
	if err != nil || invite.Code == "" {
		t.Fatalf("invitation replay failed: %v", err)
	}
	if got, err := peer.CreateEnrollment(ctx, owner, draft); err != nil || got.Code != invite.Code || !got.Expires.Equal(invite.Expires) {
		t.Fatalf("invitation replay did not return exactly the original result: %v", err)
	}
	if got, err := peer.CreateApprovalEnrollment(ctx, owner, draft); PublicFault(err).Code != "CONFLICT" || got.Code != "" {
		t.Fatalf("changed approval mode did not conflict: %v", err)
	}
	wrong := draft
	wrong.Scope = "read"
	if got, err := peer.CreateEnrollment(ctx, owner, wrong); PublicFault(err).Code != "CONFLICT" || got.Code != "" {
		t.Fatalf("changed scope did not conflict: %v", err)
	}
	other, err := peer.Authenticate(ctx, "different-owner-enrollment-test-key", "different-owner-enrollment-test-key")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := peer.CreateEnrollment(ctx, other, draft); PublicFault(err).Code != "CONFLICT" || got.Code != "" {
		t.Fatalf("different Owner credential recovered a saved invitation: %v", err)
	}
	var body []byte
	var count, events int
	if err := writer.db.QueryRowContext(ctx, `SELECT body,
		(SELECT count(*) FROM enrollments WHERE project='demo'),
		(SELECT count(*) FROM events WHERE project='demo' AND kind='enrollment_issued')
		FROM command_receipts WHERE kind='enrollment-issuance' AND project='demo'`).Scan(&body, &count, &events); err != nil ||
		count != 1 || events != 1 || bytes.Contains(body, []byte(invite.Code)) {
		t.Fatalf("expected one invitation, one audit event and a sealed receipt: %d, %d (%v)", count, events, err)
	}
	if _, err := peer.Enroll(ctx, EnrollInput{Code: invite.Code, Name: "Worker"}); err != nil {
		t.Fatal(err)
	}
	if got, err := peer.CreateEnrollment(ctx, owner, draft); PublicFault(err).Code != "CONFLICT" || got.Code != "" {
		t.Fatalf("replay returned an already consumed invitation: %v", err)
	}
	expiring := draft
	expiring.RequestID = "expires"
	code, err := peer.CreateApprovalEnrollment(ctx, owner, expiring)
	if err != nil || code.Code == "" {
		t.Fatalf("expected a distinct approval invitation: %v", err)
	}
	clock := *peer
	clock.now = func() time.Time { return code.Expires.Add(time.Second) }
	if got, err := clock.CreateApprovalEnrollment(ctx, owner, expiring); PublicFault(err).Code != "CONFLICT" || got.Code != "" {
		t.Fatalf("replay returned an expired invitation: %v", err)
	}
}

const ownerCommandReceiptFixtureKey = "synthetic-owner-project-enrollment-fixture"

func openProjectEnrollmentReceiptFixture(t *testing.T) (*Store, *Store, func(context.CancelFunc) *Store, Actor) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	open := func() *Store {
		t.Helper()
		s, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	writer := open()
	if err := writer.Init(t.Context()); err != nil {
		t.Fatal(err)
	}
	peer := open()
	owner, err := writer.Authenticate(t.Context(), ownerCommandReceiptFixtureKey, ownerCommandReceiptFixtureKey)
	if err != nil {
		t.Fatal(err)
	}
	fail := func(cancel context.CancelFunc) *Store {
		t.Helper()
		dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_pragma=temp_store(MEMORY)&_txlock=immediate"}
		faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), commitData: true, cancel: cancel})
		t.Cleanup(func() { _ = faultDB.Close() })
		copied := *writer
		copied.db = faultDB
		return &copied
	}
	return writer, peer, fail, owner
}
