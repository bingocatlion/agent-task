// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestRepositoryRefAccess_ReplaysWithoutRestoringRevokedAccess(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		return store
	}
	writer, peer := open(), open()
	if err := writer.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	const project = "policy"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	repo, err := writer.LinkRepository(ctx, owner, RepositoryInput{Project: project, Remote: "https://fixture.invalid/team/project.git"})
	if err != nil {
		t.Fatal(err)
	}
	ref := RepositoryRef{Project: project, RepositoryID: repo.ID}
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Branch reader", Scope: "read"})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := peer.Authenticate(ctx, issued.Token, "")
	if err != nil {
		t.Fatal(err)
	}
	zero := int64(0)
	if _, err := writer.SyncRepositoryBranches(ctx, owner, BranchObservation{RepositoryRef: ref, ExpectedVersion: &zero, DefaultBranch: "main",
		Branches: []RepositoryBranch{{Name: "main", Commit: strings.Repeat("a", 40)}, {Name: "dev", Commit: strings.Repeat("b", 40)}}}); err != nil {
		t.Fatal(err)
	}
	original := RefAccessInput{RepositoryRef: ref, ExpectedVersion: &zero, Mode: "restricted", RequestID: "initial-policy",
		Grants: map[string][]string{reader.ID: {"main", "dev"}}}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), commitData: true, cancel: cancel})
	t.Cleanup(func() {
		if err := faultDB.Close(); err != nil {
			t.Error(err)
		}
	})
	failed := *writer
	failed.db = faultDB
	if _, err := failed.ReplaceRepositoryRefAccess(canceled, owner, original); PublicFault(err).Code != "COMMIT_UNKNOWN" || canceled.Err() == nil {
		t.Fatalf("expected a committed ref policy with a lost reply: %v", err)
	}
	first, err := peer.RepositoryRefAccess(ctx, owner, ref)
	if err != nil || first.Version != 1 || !reflect.DeepEqual(first.Grants[reader.ID], []string{"dev", "main"}) {
		t.Fatalf("expected the committed grants: %+v, %v", first, err)
	}
	revoked, err := peer.ReplaceRepositoryRefAccess(ctx, owner,
		RefAccessInput{RepositoryRef: ref, ExpectedVersion: &first.Version, Mode: "restricted", RequestID: "revoke-all-ref-grants"})
	if err != nil || revoked.Version != 2 || len(revoked.Grants) != 0 {
		t.Fatalf("revoke all branch access: %+v, %v", revoked, err)
	}
	original.Grants[reader.ID] = []string{"dev", "main"}
	replay, err := writer.ReplaceRepositoryRefAccess(ctx, owner, original)
	if err != nil || !reflect.DeepEqual(replay, first) {
		t.Fatalf("recover the original policy without reapplying it: %+v, %v", replay, err)
	}
	if _, err := writer.ReplaceRepositoryRefAccess(ctx, reader, original); PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("non-Owner could replay an Owner's policy receipt: %v", err)
	}
	original.Grants[reader.ID] = []string{"main"}
	if _, err := writer.ReplaceRepositoryRefAccess(ctx, owner, original); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("changed grants did not conflict with the saved request: %v", err)
	}
	visible, err := peer.ListRepositoryBranches(ctx, reader, ref)
	if err != nil || visible.DefaultBranch != "" || len(visible.Branches) != 0 {
		t.Fatalf("the replay restored revoked access: %+v, %v", visible, err)
	}
	events, err := peer.Events(ctx, owner, project, 0)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, item := range events.Items {
		if item.Kind == "repository.refs.permission" {
			count++
		}
	}
	if count != 2 {
		t.Fatalf("expected two committed policy events, got %d", count)
	}
}
