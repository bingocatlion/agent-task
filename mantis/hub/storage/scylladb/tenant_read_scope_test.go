// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

type readScopeTestBackend struct {
	*protectionTestBackend
	beforeNodeRead func()
	beforeHeadRead func()
}

func TestScyllaTransportAuthenticationAtStableHeadAvoidsProtectionWrites(t *testing.T) {
	ctx := t.Context()
	store, _, key := runtimeMutationScopeFixture(t)
	before, err := store.tenantProtection(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	actor, err := store.AuthenticateRuntime(ctx, key.Tenant, testAgentBearer)
	if err != nil || actor.ID != "agent" || actor.Project != key.Project || actor.Scope != "write" {
		t.Fatalf("stable transport authentication returned invalid authority: %+v (%v)", actor, err)
	}
	after, err := store.tenantProtection(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if after.Revision != before.Revision {
		t.Fatalf("stable transport authentication advanced protection revision from %d to %d", before.Revision, after.Revision)
	}
}

func (db *readScopeTestBackend) readHead(ctx context.Context, tenant string) (tenantHead, error) {
	if db.beforeHeadRead != nil {
		hook := db.beforeHeadRead
		db.beforeHeadRead = nil
		hook()
	}
	return db.protectionTestBackend.readHead(ctx, tenant)
}

func (db *readScopeTestBackend) readNode(ctx context.Context, tenant, ref string) ([]byte, error) {
	if db.beforeNodeRead != nil {
		hook := db.beforeNodeRead
		db.beforeNodeRead = nil
		hook()
	}
	return db.protectionTestBackend.readNode(ctx, tenant, ref)
}

func TestScyllaRuntimeTaskReadProtectsRootUntilResponse(t *testing.T) {
	// given
	ctx := t.Context()
	db := &readScopeTestBackend{protectionTestBackend: newProtectionTestBackend()}
	hub, peer := &TenantStore{db: db}, &TenantStore{db: db}
	project := storage.ProjectKey{Tenant: "team", Project: "release"}
	if err := hub.BootstrapRuntimeOwner(ctx, project.Tenant, testOwnerBearer); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.CreateRuntimeProject(ctx, project, testOwnerBearer, "done"); err != nil {
		t.Fatal(err)
	}
	task := createLeaseTask(t, hub, project)
	current, err := hub.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	var fence TenantCollectionFence
	cutoff := time.Now().UTC().Add(-time.Minute)
	db.beforeNodeRead = func() {
		var err error
		fence, err = peer.BeginTenantCollection(ctx, project.Tenant, "sweep", cutoff)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(fence.Roots, current.head.root) {
			t.Fatalf("collector missed the root used by the ordinary read: %+v", fence)
		}
	}

	// when
	read, err := hub.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testOwnerBearer})

	// then
	if err != nil || read.ID != task.ID {
		t.Fatalf("ordinary task read could not finish under its original root: %+v %v", read, err)
	}
	if err := peer.EndTenantCollection(ctx, fence); err != nil {
		t.Fatal(err)
	}
	next, err := peer.BeginTenantCollection(ctx, project.Tenant, "sweep", cutoff)
	if err != nil || len(next.Roots) != 0 {
		t.Fatalf("finished read leaked its registration: %+v %v", next, err)
	}
	if err := peer.EndTenantCollection(ctx, next); err != nil {
		t.Fatal(err)
	}
	db.beforeNodeRead = func() {
		fence, err = peer.BeginTenantCollection(ctx, project.Tenant, "authorization-read", cutoff)
		if err != nil || !slices.Contains(fence.Roots, current.head.root) {
			t.Fatalf("authorization was read without root protection: %+v %v", fence, err)
		}
	}
	_, err = hub.ReadRuntimeProjectEvents(ctx, project, "wrong-credential", 0, true)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	if err := peer.EndTenantCollection(ctx, fence); err != nil {
		t.Fatal(err)
	}
	next, err = peer.BeginTenantCollection(ctx, project.Tenant, "after-failed-read", cutoff)
	if err != nil || len(next.Roots) != 0 {
		t.Fatalf("authorization failure leaked its registration: %+v %v", next, err)
	}
}

func TestScyllaOpenedSnapshotRechecksHeadBeforeReadingAndClosesItsCopies(t *testing.T) {
	// given
	ctx := t.Context()
	db := &readScopeTestBackend{protectionTestBackend: newProtectionTestBackend()}
	store := &TenantStore{db: db}
	base, err := store.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	old, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("older")}})
	if err != nil {
		t.Fatal(err)
	}
	var newer Snapshot
	db.beforeHeadRead = func() {
		// The second head read happens after the initial root is registered.
		db.beforeHeadRead = func() {
			var err error
			newer, err = old.Apply(ctx, []Mutation{{Key: "task", Value: []byte("newer")}})
			if err != nil {
				t.Fatal(err)
			}
		}
	}

	// when
	view, err := store.OpenSnapshot(ctx, "team")

	// then
	if err != nil || view.head.root != newer.head.root {
		t.Fatalf("snapshot opened a superseded root: %+v %v", view.head, err)
	}
	copyOfView := view
	fence, err := store.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute))
	if err != nil || !slices.Equal(fence.Roots, []string{newer.head.root}) {
		t.Fatalf("catching a moved head leaked the previous root: %+v %v", fence, err)
	}
	assertNode(t, copyOfView, "task", "newer", true)
	if archive, err := copyOfView.ExportTenantArchive(ctx); err != nil || archive.Root != newer.head.root {
		t.Fatalf("opened snapshot could not export its already protected root: %+v %v", archive, err)
	}
	if _, _, err := newer.Get(ctx, "task"); !errors.Is(err, ErrCollectionActive) {
		t.Fatalf("an unregistered read got past the active collector: %v", err)
	}
	if _, err := store.OpenSnapshot(ctx, "team"); !errors.Is(err, ErrCollectionActive) {
		t.Fatalf("a new read scope was admitted during collection: %v", err)
	}
	if err := copyOfView.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := view.Get(ctx, "task"); !errors.Is(err, ErrSnapshotClosed) {
		t.Fatalf("closing one copy did not close all accesses: %v", err)
	}
	if err := view.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestScyllaCommittedProjectIsNotRetriedAfterPinReleaseContention(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	hub := &TenantStore{db: db}
	if err := hub.BootstrapRuntimeOwner(ctx, "team", testOwnerBearer); err != nil {
		t.Fatal(err)
	}
	project := storage.ProjectKey{Tenant: "team", Project: "release"}
	db.beforeCAS = func() {
		db.beforeCAS = nil
		db.rejectCAS = runtimeCASAttempts
	}

	// when
	created, err := hub.CreateRuntimeProject(ctx, project, testOwnerBearer, "done")

	// then
	if !errors.Is(err, ErrCommitUnknown) || created.ID != "" {
		t.Fatalf("applied write became a replay or a confirmed response: %+v %v", created, err)
	}
	if page, err := hub.ReadRuntimeProjectEvents(ctx, project, testOwnerBearer, 0, true); err != nil || page.Next != 0 {
		t.Fatalf("committed project is missing after the ambiguous response: %+v %v", page, err)
	}
}

func TestScyllaSnapshotCanRetryCloseAfterAnUnconfirmedRelease(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	hub := &TenantStore{db: db}
	base, err := hub.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("queued")}}); err != nil {
		t.Fatal(err)
	}
	view, err := hub.OpenSnapshot(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	db.failCAS = true

	// when
	err = view.Close(ctx)

	// then
	if !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("close concealed the unconfirmed release: %v", err)
	}
	if _, _, err := view.Get(ctx, "task"); !errors.Is(err, ErrSnapshotClosed) {
		t.Fatalf("a failed close allowed the reader to use the retired handle: %v", err)
	}
	cutoff := time.Now().Add(-time.Minute)
	fence, err := hub.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil || !slices.Equal(fence.Roots, []string{view.head.root}) {
		t.Fatalf("unconfirmed release lost the durable root: %+v %v", fence, err)
	}
	if err := view.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := hub.EndTenantCollection(ctx, fence); err != nil {
		t.Fatal(err)
	}
	next, err := hub.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil || len(next.Roots) != 0 {
		t.Fatalf("close retry left the original registration behind: %+v %v", next, err)
	}
}

func TestScyllaSnapshotApplyReturnsAViewIndependentOfTheOldReadPin(t *testing.T) {
	// given
	ctx := t.Context()
	hub := &TenantStore{db: newProtectionTestBackend()}
	base, err := hub.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("old")}}); err != nil {
		t.Fatal(err)
	}
	old, err := hub.OpenSnapshot(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}

	// when
	next, err := old.Apply(ctx, []Mutation{{Key: "task", Value: []byte("new")}})
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// then
	assertNode(t, next, "task", "new", true)
	if err := next.Close(ctx); err != nil {
		t.Fatal(err)
	}
	fence, err := hub.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute))
	if err != nil || len(fence.Roots) != 0 {
		t.Fatalf("new view leaked the old pin or its transient read: %+v %v", fence, err)
	}
	if _, err := old.ExportTenantArchive(ctx); !errors.Is(err, ErrSnapshotClosed) {
		t.Fatalf("a closed snapshot could still be used to export: %v", err)
	}
}
