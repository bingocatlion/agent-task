// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
	"time"
)

func TestSQLiteRuleReleaseRecoversOriginalReceiptAfterCommitDisconnect(t *testing.T) {
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "rules.sqlite")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *Store {
		t.Helper()
		s, err := Open(file, Options{})
		check(err)
		t.Cleanup(func() { check(s.Close()) })
		return s
	}
	writer, peer := open(), open()
	check(writer.Init(ctx))
	owner := Actor{ID: "owner", Owner: true}
	_, err := writer.CreateProject(ctx, owner, Project{ID: "demo"})
	check(err)
	_, err = writer.CreateRuleSet(ctx, owner, RuleSetInput{Slug: "review", Name: "Review checklist", Global: true})
	check(err)
	zero := 0
	_, err = writer.PutRuleFile(ctx, owner, RuleFileInput{
		RuleSet: "review", LogicalPath: "review.md", Body: "Review the original evidence.", ExpectedVersion: &zero,
	})
	check(err)
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(file), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	t.Cleanup(func() { check(faultDB.Close()) })
	interrupted := *writer
	interrupted.db = faultDB
	req := RuleSetReleaseInput{RuleSet: "review", RequestID: "original-release", ExpectedRelease: &zero}
	if _, err := interrupted.ReleaseRuleSet(canceled, owner, req); PublicFault(err).Code != "COMMIT_UNKNOWN" || canceled.Err() == nil {
		t.Fatalf("expected an unknown commit after the reply was lost, got %v", err)
	}

	_, err = peer.db.ExecContext(ctx, "PRAGMA busy_timeout=100")
	check(err)
	lock, err := writer.db.BeginTx(ctx, nil)
	check(err)
	defer func() { _ = lock.Rollback() }()
	readCtx, finish := context.WithTimeout(ctx, time.Second)
	receipt, err := peer.ReleaseRuleSet(readCtx, owner, req)
	finish()
	if err != nil || receipt.Release != 1 || receipt.RuleSet != "review" {
		t.Fatalf("another Hub could not read original release 1: %+v, %v", receipt, err)
	}
	check(lock.Rollback())
	req.Notes = "Different parameters"
	if _, err := peer.ReleaseRuleSet(ctx, owner, req); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("a changed request reused the published release: %v", err)
	}
	events, err := peer.Events(ctx, owner, "demo", 0)
	check(err)
	if len(events.Items) != 1 || events.Items[0].Kind != "rule.released" {
		t.Fatalf("expected one rule publication event, got %+v", events.Items)
	}
}
