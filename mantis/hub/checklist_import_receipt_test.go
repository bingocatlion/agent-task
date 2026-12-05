// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"reflect"
	"testing"
)

func TestChecklistImportRecoversOriginalTasksAfterCommitLossAndLiveChanges(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		return store
	}
	writer := open()
	if err := writer.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	if _, err := writer.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	repo, err := writer.LinkRepository(ctx, owner, RepositoryInput{Project: "demo", Remote: "https://fixture.invalid/team/project.git"})
	if err != nil {
		t.Fatal(err)
	}
	in := ImportInput{Project: "demo", Change: "deploy", Goal: "Deploy a build", RequestID: "deploy-original",
		RepositoryID: repo.ID, SourceSHA256: hash("original checkout"), Entries: []ImportEntry{
			{Key: "1.1", Title: "Build", Fingerprint: hash("Build")},
			{Key: "1.2", Title: "Deploy", Fingerprint: hash("Deploy"), Dependencies: []string{"1.1"}},
		}}
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), commitData: true, cancel: cancel})
	t.Cleanup(func() { _ = faultDB.Close() })
	failed := *writer
	failed.db = faultDB
	if got, err := failed.Import(interrupted, owner, in); got != nil || PublicFault(err).Code != "COMMIT_UNKNOWN" || interrupted.Err() == nil {
		t.Fatalf("expected an unknown commit recoverable by the original request ID, got %v", err)
	}
	peer := open()
	first, err := peer.Import(ctx, owner, in)
	if err != nil || len(first) != 2 || first[0].SpecKey != "1.1" || first[1].SpecKey != "1.2" {
		t.Fatalf("original checklist was not recovered: %+v (%v)", first, err)
	}
	agent, err := peer.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := peer.Authenticate(ctx, agent.Token, "")
	if err != nil {
		t.Fatal(err)
	}
	claim, err := peer.ClaimNext(ctx, worker, ClaimInput{Project: "demo", RequestID: "worker-claim"})
	if err != nil || claim == nil {
		t.Fatalf("expected a live task claim: %v", err)
	}
	if got, err := peer.Import(ctx, owner, in); err != nil || !reflect.DeepEqual(got, first) {
		t.Fatalf("replay did not return the original checklist: %+v (%v)", got, err)
	}
	if got, err := peer.GetTask(ctx, owner, in.Project, first[0].ID); err != nil || got.Status != "doing" {
		t.Fatalf("replay changed the live task: %+v (%v)", got, err)
	}
	changed := in
	changed.Entries = append([]ImportEntry(nil), in.Entries...)
	changed.Entries[0].Done = true
	if _, err := peer.Import(ctx, owner, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("same request ID accepted a changed checkbox: %v", err)
	}
	changed = in
	changed.SourceSHA256 = hash("another checkout")
	if _, err := peer.Import(ctx, owner, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("same request ID accepted a different source digest: %v", err)
	}
	if _, err := peer.Import(ctx, worker, in); PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("non-Owner could read original import results: %v", err)
	}
	var version, count, events int
	err = peer.db.QueryRowContext(ctx, `SELECT import_version,
		(SELECT count(*) FROM tasks WHERE project='demo' AND change_key='deploy'),
		(SELECT count(*) FROM events WHERE project='demo' AND kind='plan_imported') FROM plans WHERE project='demo' AND change_key='deploy'`).
		Scan(&version, &count, &events)
	if err != nil || version != 1 || count != 2 || events != 1 {
		t.Fatalf("expected one import and one event: version=%d tasks=%d events=%d (%v)", version, count, events, err)
	}
}
