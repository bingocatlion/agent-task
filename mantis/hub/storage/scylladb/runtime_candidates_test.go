// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaRebuiltProjectDirectoryClaimsInPublishedOrder(t *testing.T) {
	// given
	_, store, project, _ := runtimeFixture(t)
	ctx := t.Context()
	first := createLeaseTask(t, store, project)
	in := checklistImport(t, project, "release", "- [ ] 1.1 Prepare\n- [ ] 1.2 Verify\n", false)
	imported, err := store.ImportRuntimePlan(ctx, in)
	if err != nil || len(imported) != 2 {
		t.Fatalf("imported: %+v %v", imported, err)
	}

	// when
	if err := store.RebuildRuntimeTaskIndex(ctx, project, testAgentBearer); err == nil {
		t.Fatal("worker rebuilt a project-wide index")
	} else {
		assertRuntimeFault(t, err, "FORBIDDEN")
	}
	if err := store.RebuildRuntimeTaskIndex(ctx, project, testOwnerBearer); err != nil {
		t.Fatal(err)
	}
	peer := &TenantStore{db: store.db}
	hold, err := peer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, Credential: testAgentBearer})
	if err != nil || hold == nil || hold.TaskID != first.ID {
		t.Fatalf("first claim did not preserve manual task position: %+v %v", hold, err)
	}

	// then
	hold, err = peer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, Credential: testAgentBearer})
	if err != nil || hold == nil || hold.TaskID != imported[0].ID {
		t.Fatalf("second claim did not preserve checklist order: %+v %v", hold, err)
	}
}

func TestScyllaExpiryBucketFencesRenewedTaskAndRecoversExpiredPeer(t *testing.T) {
	// given
	db, store, project, _ := runtimeFixture(t)
	ctx := t.Context()
	db.leaseNow = time.Now().UTC().Truncate(time.Minute).Add(time.Minute)
	first := createLeaseTask(t, store, project)
	created, err := store.CreateRuntimeTasks(ctx, taskBatch(project, testOwnerBearer, "peer"))
	if err != nil || len(created) != 1 {
		t.Fatalf("create peer task: %+v %v", created, err)
	}
	second := created[0]
	cmd := storage.TaskClaimCommand{ProjectKey: project, TaskID: first.ID, Credential: testAgentBearer}
	initial, err := store.Claim(ctx, cmd)
	if err != nil || initial == nil {
		t.Fatalf("initial lease: %+v %v", initial, err)
	}
	cmd.TaskID = second.ID
	expiring, err := store.Claim(ctx, cmd)
	if err != nil || expiring == nil || !expiring.LeaseUntil.Equal(initial.LeaseUntil) {
		t.Fatalf("peer lease: %+v %v", expiring, err)
	}
	db.leaseNow = db.leaseNow.Add(2 * time.Minute)
	renewed, err := store.Heartbeat(ctx, storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{
		TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: first.ID, Credential: testAgentBearer},
		ClaimToken: initial.Token, LeaseGeneration: initial.LeaseGeneration,
	}})
	if err != nil || renewed == nil || !renewed.LeaseUntil.After(initial.LeaseUntil) {
		t.Fatalf("renewed lease: %+v %v", renewed, err)
	}
	current, err := store.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	old := map[string]struct {
		Generation int64
		Deadline   time.Time
	}{
		first.ID:  {initial.LeaseGeneration, initial.LeaseUntil},
		second.ID: {expiring.LeaseGeneration, expiring.LeaseUntil},
	}
	payload, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	// Inject an obsolete hint and an unreadable task directory to require bucket-based recovery.
	_, err = current.Apply(ctx, []Mutation{
		{Key: "lease-bucket/" + project.Project + "/" + strconv.FormatInt(initial.LeaseUntil.Unix()/60, 10), Value: payload},
		{Key: taskDirectoryKey(project.Project), Value: []byte("-1")},
	})
	if err != nil {
		t.Fatal(err)
	}

	// when
	db.leaseNow = initial.LeaseUntil.Add(leaseClockMargin)
	peer := &TenantStore{db: db}
	count, err := peer.Reap(ctx, project, 1)

	// then
	if err != nil || count != 1 {
		t.Fatalf("reaped %d tasks from expiry candidates: %v", count, err)
	}
	in := storage.TaskAccess{ProjectKey: project, TaskID: first.ID, Credential: testAgentBearer}
	fresh, err := store.ReadRuntimeTask(ctx, in)
	if err != nil || fresh.Status != "doing" || fresh.LeaseUntil == nil || !fresh.LeaseUntil.Equal(renewed.LeaseUntil) {
		t.Fatalf("stale candidate changed the renewed lease: %+v %v", fresh, err)
	}
	in.TaskID = second.ID
	recovered, err := store.ReadRuntimeTask(ctx, in)
	if err != nil || recovered.Status != "todo" || recovered.LeaseUntil != nil {
		t.Fatalf("expired peer did not return to queue: %+v %v", recovered, err)
	}
	if count, err := peer.Reap(ctx, project, 1); err != nil || count != 0 {
		t.Fatalf("repeat recovery did not ignore stale candidates: %d %v", count, err)
	}
}

func TestScyllaTaskDirectoryRebuildOnLegacyRootPreservesTaskAndExpiry(t *testing.T) {
	// given
	db, store, project, _ := runtimeFixture(t)
	ctx := t.Context()
	task := createLeaseTask(t, store, project)
	lease, err := store.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil || lease == nil {
		t.Fatalf("legacy lease: %+v %v", lease, err)
	}
	snap, err := store.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	_, err = snap.Apply(ctx, []Mutation{
		{Key: taskDirectoryKey(project.Project), Delete: true},
		{Key: taskDirectoryPageKey(project.Project, 0), Delete: true},
		{Key: leaseBucketsKey(project.Project), Delete: true},
		{Key: leaseBucketKey(project.Project, leaseBucketMinute(lease.LeaseUntil)), Delete: true},
	})
	if err != nil {
		t.Fatal(err)
	}

	// when
	peer := &TenantStore{db: db}
	if err := peer.RebuildRuntimeTaskIndex(ctx, project, testOwnerBearer); err != nil {
		t.Fatal(err)
	}
	db.leaseNow = lease.LeaseUntil.Add(leaseClockMargin)
	count, err := store.Reap(ctx, project, 1)

	// then
	if err != nil || count != 1 {
		t.Fatalf("prior active lease was omitted by rebuild: %d %v", count, err)
	}
	reclaimed, err := peer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, Credential: testAgentBearer})
	if err != nil || reclaimed == nil || reclaimed.TaskID != lease.TaskID || reclaimed.LeaseGeneration != lease.LeaseGeneration+1 {
		t.Fatalf("new owner could not reclaim original task: %+v %v", reclaimed, err)
	}
}

func TestScyllaTaskDirectoryAppendsAcrossPagesAndRebuildsAfterConcurrentImport(t *testing.T) {
	// given
	db, store, project, _ := runtimeFixture(t)
	ctx := t.Context()
	var checklist strings.Builder
	for i := 1; i <= taskPositionPageSize; i++ {
		fmt.Fprintf(&checklist, "- [x] 1.%d Prior task %d\n", i, i)
	}
	initial := checklistImport(t, project, "initial", checklist.String(), false)
	if got, err := store.ImportRuntimePlan(ctx, initial); err != nil || len(got) != taskPositionPageSize {
		t.Fatalf("full initial page: %d %v", len(got), err)
	}
	last := checklistImport(t, project, "next", "- [ ] 1.1 Pending first\n- [ ] 1.2 Pending second\n", false)
	var imported []storage.RuntimeTask
	db.beforeCAS = func() {
		db.beforeCAS = nil
		peer := &TenantStore{db: db}
		var err error
		imported, err = peer.ImportRuntimePlan(ctx, last)
		if err != nil {
			t.Fatal(err)
		}
	}

	// when
	if err := store.RebuildRuntimeTaskIndex(ctx, project, testOwnerBearer); err != nil {
		t.Fatal(err)
	}

	// then
	for _, row := range imported {
		lease, err := store.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, Credential: testAgentBearer})
		if err != nil || lease == nil || lease.TaskID != row.ID {
			t.Fatalf("task order across pages was lost: %+v %v", lease, err)
		}
	}
	if len(imported) != 2 {
		t.Fatalf("fixture did not publish two tasks: %d", len(imported))
	}
}
