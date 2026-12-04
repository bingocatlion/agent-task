// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaTaskBatchRequiresActiveAuthority(t *testing.T) {
	store := &TenantStore{db: newMemoryTenantBackend()}
	in := storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: storage.ProjectKey{Tenant: "tenant", Project: "build"}, Credential: "unknown-token"},
		RequestID: "first", InputSHA256: strings.Repeat("a", 64), Drafts: []storage.RuntimeTaskDraft{{Ref: "task", Title: "Build"}}}
	got, err := store.CreateRuntimeTasks(t.Context(), in)
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != "UNAUTHORIZED" || len(got) != 0 {
		t.Fatalf("missing authority returned %v, %v", got, err)
	}
}

const testOwnerBearer = "fixture-owner-credential"
const testAgentBearer = "fixture-agent-credential"
const secondaryBearer = "fixture-scoped-credential"

func TestScyllaTaskBatchPublishesTaskDependencyEventAndReceiptTogether(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	reader := &TenantStore{db: db}
	in := taskBatch(key, testAgentBearer, "build-pair")
	in.Drafts = append(in.Drafts, storage.RuntimeTaskDraft{Ref: "after", Title: "Test", DependsRefs: []string{"task"}})
	db.beforeCAS = func() {
		db.beforeCAS = nil
		page, err := reader.ReadRuntimeProjectEvents(t.Context(), key, testOwnerBearer, 0, true)
		if err != nil || len(page.Items) != 0 {
			t.Fatalf("events from an uncommitted batch were visible: %+v %v", page, err)
		}
		snap, err := reader.Read(t.Context(), key.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		if _, exists, err := snap.Get(t.Context(), "receipt/create-task/"+key.Project+"/agent/build-pair"); err != nil || exists {
			t.Fatalf("uncommitted original response was visible: %t %v", exists, err)
		}
	}
	rows, err := writer.CreateRuntimeTasks(t.Context(), in)
	if err != nil || len(rows) != 2 || len(rows[1].Dependencies) != 1 || rows[1].Dependencies[0].ID != rows[0].ID {
		t.Fatalf("batch did not commit ordered dependencies: %+v %v", rows, err)
	}
	read, err := reader.ReadRuntimeTask(t.Context(), storage.TaskAccess{ProjectKey: key, TaskID: rows[1].ID, Credential: testOwnerBearer})
	if err != nil || !reflect.DeepEqual(rows[1], read) {
		t.Fatalf("task and dependency did not publish together: %+v %v", read, err)
	}
	page, err := reader.ReadRuntimeProjectEvents(t.Context(), key, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 2 || page.Next != 2 || page.Items[1].TaskID != read.ID {
		t.Fatalf("task event order differs: %+v %v", page, err)
	}
	_, err = reader.ReadRuntimeProjectEvents(t.Context(), key, testOwnerBearer, 3, true)
	assertRuntimeFault(t, err, "CURSOR_RESET")
	replay, err := reader.CreateRuntimeTasks(t.Context(), in)
	if err != nil || !reflect.DeepEqual(rows, replay) {
		t.Fatalf("receipt did not preserve the original batch: %+v %v", replay, err)
	}
	in.Drafts[1].Title = "Different task"
	_, err = reader.CreateRuntimeTasks(t.Context(), in)
	assertRuntimeFault(t, err, "CONFLICT")
	in.Drafts[1].Title = "Test"
	in.Change = "different-plan"
	_, err = reader.CreateRuntimeTasks(t.Context(), in)
	assertRuntimeFault(t, err, "CONFLICT")
	page, err = reader.ReadRuntimeProjectEvents(t.Context(), key, testOwnerBearer, 2, true)
	if err != nil || len(page.Items) != 0 {
		t.Fatalf("receipt replay appended extra events: %+v %v", page, err)
	}
}

func TestScyllaProjectGrantRevocationFencesStagedTaskAcrossProjects(t *testing.T) {
	db, writer, primary, secondary := runtimeFixture(t)
	admin := &TenantStore{db: db}
	change := storage.RuntimeCredentialChange{Tenant: secondary.Tenant, Project: secondary.Project, AgentID: "agent", OwnerCredential: testOwnerBearer}
	grant := storage.AgentProjectGrant{Scope: "write", Enabled: true}
	if _, err := admin.PutRuntimeProjectGrant(t.Context(), change, grant, 0); err != nil {
		t.Fatal(err)
	}
	change.NewCredential, change.Lifetime, change.Channel = secondaryBearer, time.Hour, storage.CredentialChannelBoth
	if _, err := admin.IssueRuntimeCredential(t.Context(), change); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.CreateRuntimeTasks(t.Context(), taskBatch(secondary, testAgentBearer, "wrong-scope")); err == nil {
		t.Fatal("the primary project credential was accepted in the secondary project")
	}
	db.beforeCAS = func() {
		db.beforeCAS = nil
		if _, err := admin.PutRuntimeProjectGrant(t.Context(), change, storage.AgentProjectGrant{}, 1); err != nil {
			t.Fatal(err)
		}
	}
	_, err := writer.CreateRuntimeTasks(t.Context(), taskBatch(secondary, secondaryBearer, "stale-publication"))
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	snap, err := admin.Read(t.Context(), secondary.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists, err := snap.Get(t.Context(), "receipt/create-task/"+secondary.Project+"/agent/stale-publication"); err != nil || exists {
		t.Fatalf("revoked Agent published a receipt: %t %v", exists, err)
	}
	page, err := admin.ReadRuntimeProjectEvents(t.Context(), secondary, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 3 || page.Items[2].Kind != "agent_project_grant_revoked" {
		t.Fatalf("failed publication appended unexpected events: %+v %v", page, err)
	}
	if _, err := writer.CreateRuntimeTasks(t.Context(), taskBatch(primary, testAgentBearer, "primary-still-allowed")); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.PutRuntimeProjectGrant(t.Context(), change, grant, 2); err != nil {
		t.Fatal(err)
	}
	_, err = writer.CreateRuntimeTasks(t.Context(), taskBatch(secondary, secondaryBearer, "old-token"))
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	change.NewCredential = "fixture-new-scoped-credential"
	if _, err := admin.IssueRuntimeCredential(t.Context(), change); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.CreateRuntimeTasks(t.Context(), taskBatch(secondary, change.NewCredential, "fresh-token")); err != nil {
		t.Fatal(err)
	}
}

func TestScyllaTaskBatchResolvesUnknownCASFromOriginalReceipt(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	db.loseCASReply = true
	in := taskBatch(key, testAgentBearer, "lost-reply")
	rows, err := writer.CreateRuntimeTasks(t.Context(), in)
	if err != nil || len(rows) != 1 {
		t.Fatalf("could not reconcile a committed response: %+v %v", rows, err)
	}
	replay, err := peer.CreateRuntimeTasks(t.Context(), in)
	if err != nil || !reflect.DeepEqual(rows, replay) {
		t.Fatalf("replayed result differs: %+v %v", replay, err)
	}
	db.failBeforeCAS = true
	in.RequestID = "before-commit"
	result, err := peer.CreateRuntimeTasks(t.Context(), in)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if len(result) != 0 {
		t.Fatalf("unknown result leaked unconfirmed tasks: %+v", result)
	}
	if _, err := writer.CreateRuntimeTasks(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	page, err := peer.ReadRuntimeProjectEvents(t.Context(), key, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 2 {
		t.Fatalf("reconciliation published duplicate tasks: %+v %v", page, err)
	}
}

func TestScyllaTaskBatchReportsUnknownWhenReconciledReadCannotReleaseItsPin(t *testing.T) {
	backend := &contendedReadRelease{protectionTestBackend: newProtectionTestBackend()}
	writer := &TenantStore{db: backend}
	key, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	in := taskBatch(key, testAgentBearer, "reconcile-under-contention")
	backend.beforeCAS = func() {
		backend.beforeCAS = nil
		backend.blockReadReleases = true
	}
	rows, err := writer.CreateRuntimeTasks(ctx, in)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if len(rows) != 0 {
		t.Fatal("unknown result returned a partial response")
	}
	backend.blockReadReleases = false
	rows, err = writer.CreateRuntimeTasks(ctx, in)
	if err != nil || len(rows) != 1 {
		t.Fatalf("original request could not be replayed: %v", err)
	}
	page, err := writer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil || len(page.Items) != 1 || page.Items[0].TaskID != rows[0].ID {
		t.Fatalf("reconciliation duplicated an event or changed the task: %+v, %v", page, err)
	}
}

type contendedReadRelease struct {
	*protectionTestBackend
	blockReadReleases bool
}

func (db *contendedReadRelease) compareProtection(ctx context.Context, tenant string, before int64, after tenantProtectionState) (bool, error) {
	if db.blockReadReleases {
		prior, err := db.readProtection(ctx, tenant)
		if err != nil {
			return false, err
		}
		for id, pin := range prior.Pins {
			if _, present := after.Pins[id]; !present && pin.Kind == TenantPinSnapshot {
				return false, nil
			}
		}
	}
	return db.protectionTestBackend.compareProtection(ctx, tenant, before, after)
}

func runtimeFixture(t *testing.T) (*memoryTenantBackend, *TenantStore, storage.ProjectKey, storage.ProjectKey) {
	t.Helper()
	db := newMemoryTenantBackend()
	store := &TenantStore{db: db}
	primary, secondary := setupRuntimeFixture(t, store)
	return db, store, primary, secondary
}

// setupRuntimeFixture populates the same native projects and Agent on the selected backend.
func setupRuntimeFixture(t *testing.T, store *TenantStore) (storage.ProjectKey, storage.ProjectKey) {
	t.Helper()
	primary := storage.ProjectKey{Tenant: "tenant", Project: "build"}
	secondary := storage.ProjectKey{Tenant: "tenant", Project: "release"}
	if err := store.BootstrapRuntimeOwner(t.Context(), primary.Tenant, testOwnerBearer); err != nil {
		t.Fatal(err)
	}
	for _, key := range []storage.ProjectKey{primary, secondary} {
		if _, err := store.CreateRuntimeProject(t.Context(), key, testOwnerBearer, "done"); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := store.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{ProjectKey: primary, OwnerCredential: testOwnerBearer,
		Credential: testAgentBearer, ID: "agent", Name: "Builder", Scope: "write"}); err != nil {
		t.Fatal(err)
	}
	return primary, secondary
}

func taskBatch(key storage.ProjectKey, bearer, request string) storage.RuntimeTaskBatch {
	return storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: key, Credential: bearer}, RequestID: request,
		InputSHA256: strings.Repeat("a", 64), Drafts: []storage.RuntimeTaskDraft{{Ref: "task", Title: "Build"}}}
}

func assertRuntimeFault(t *testing.T, err error, code string) {
	t.Helper()
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != code {
		t.Fatalf("expected %s, got %v", code, err)
	}
}
