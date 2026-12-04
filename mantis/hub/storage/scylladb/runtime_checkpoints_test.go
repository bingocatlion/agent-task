// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaSnapshotRenewsAndCommitsItsFirstVersion(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, store, project)
	lease, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil || lease == nil {
		t.Fatalf("claim: %+v %v", lease, err)
	}
	db.leaseNow = lease.LeaseUntil.Add(-20 * time.Minute)
	access := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer}
	saved, err := store.SaveCheckpoint(t.Context(), storage.ActiveTaskLease{TaskAccess: access, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		storage.TaskSnapshot{NextStep: "Run the suite"})
	if err != nil || saved == nil || saved.Checkpoint == nil || saved.Checkpoint.Version != 1 || saved.Token != lease.Token ||
		!saved.LeaseUntil.Equal(db.leaseNow.Add(storage.DefaultTaskLease)) {
		t.Fatalf("checkpoint and renewal did not publish together: %+v %v", saved, err)
	}
}

func TestScyllaCheckpointReceiptHistoryAndVisibility(t *testing.T) {
	db, writer, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, writer, project)
	lease, err := writer.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil {
		t.Fatal(err)
	}
	reader := &TenantStore{db: db}
	in := storage.RuntimeTaskCheckpoint{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{
		ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer}, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		Snapshot: storage.TaskSnapshot{NextStep: "Retest", Branch: "main", Commit: "revision-1"}, RequestID: "checkpoint-one", InputSHA256: strings.Repeat("a", 64)}
	db.beforeCAS = func() {
		db.beforeCAS = nil
		_, err := reader.ReadRuntimeLatestCheckpoint(t.Context(), in.TaskAccess)
		assertRuntimeFault(t, err, "NOT_FOUND")
		row, err := reader.ReadRuntimeTask(t.Context(), in.TaskAccess)
		if err != nil || !row.LeaseUntil.Equal(lease.LeaseUntil) {
			t.Fatalf("renewal became visible before the snapshot: %+v %v", row, err)
		}
	}
	db.loseCASReply = true
	db.leaseNow = lease.LeaseUntil.Add(-20 * time.Minute)
	first, err := writer.SaveRuntimeTaskCheckpoint(t.Context(), in)
	if err != nil || first.Checkpoint == nil || first.Checkpoint.Version != 1 || !first.LeaseUntil.After(lease.LeaseUntil) {
		t.Fatalf("lost reply did not reconcile snapshot: %+v %v", first, err)
	}
	second := in
	second.RequestID, second.Snapshot.Commit = "checkpoint-two", "revision-2"
	if _, err := writer.SaveRuntimeTaskCheckpoint(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	replayed, err := reader.SaveRuntimeTaskCheckpoint(t.Context(), in)
	if err != nil || !reflect.DeepEqual(replayed, first) {
		t.Fatalf("old request did not return original version: %+v %v", replayed, err)
	}
	in.Snapshot.Commit = "different"
	_, err = reader.SaveRuntimeTaskCheckpoint(t.Context(), in)
	assertRuntimeFault(t, err, "CONFLICT")
	latest, err := reader.ReadRuntimeLatestCheckpoint(t.Context(), in.TaskAccess)
	if err != nil || latest.Version != 2 || latest.Snapshot.Commit != second.Snapshot.Commit {
		t.Fatalf("latest checkpoint: %+v %v", latest, err)
	}
	page, err := reader.ListRuntimeCheckpointHistory(t.Context(), in.TaskAccess, 0, 1)
	if err != nil || len(page) != 1 || page[0].Version != 2 {
		t.Fatalf("first history page: %+v %v", page, err)
	}
	page, err = reader.ListRuntimeCheckpointHistory(t.Context(), in.TaskAccess, 2, 1)
	if err != nil || len(page) != 1 || page[0].Version != 1 {
		t.Fatalf("second history page: %+v %v", page, err)
	}
	eventPage, err := reader.ReadRuntimeProjectEvents(t.Context(), project, testOwnerBearer, 0, true)
	if err != nil || eventPage.Next != 4 || eventPage.Items[3].Kind != "snapshot_saved" {
		t.Fatalf("replayed checkpoint appended events: %+v %v", eventPage, err)
	}
}

func TestScyllaResumeRecoversLostReplyWithoutRotatingTwice(t *testing.T) {
	db, first, project, _ := runtimeFixture(t)
	second := &TenantStore{db: db}
	task := createLeaseTask(t, first, project)
	lease, err := first.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil {
		t.Fatal(err)
	}
	access := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer}
	active := storage.ActiveTaskLease{TaskAccess: access, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration}
	if _, err := first.SaveCheckpoint(t.Context(), active, storage.TaskSnapshot{NextStep: "Resume build", Branch: "main"}); err != nil {
		t.Fatal(err)
	}
	row, held, err := second.ReadRuntimeTaskResume(t.Context(), access)
	if err != nil || !held || row.Checkpoint == nil || row.Checkpoint.Snapshot.NextStep != "Resume build" {
		t.Fatalf("recovery context unavailable: %+v %t %v", row, held, err)
	}
	db.leaseNow = lease.LeaseUntil.Add(-20 * time.Minute)
	ticket, err := second.PrepareResume(t.Context(), access, lease.LeaseGeneration)
	if err != nil || !ticket.ExpiresAt.Equal(db.leaseNow.Add(storage.TaskRecoveryLifetime)) {
		t.Fatalf("wrong recovery lifetime: %+v %v", ticket, err)
	}
	db.failBeforeCAS = true
	result, err := first.Resume(t.Context(), access, ticket.Token)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if result != nil {
		t.Fatal("returned a recovery result before publication")
	}
	db.loseCASReply = true
	result, err = second.Resume(t.Context(), access, ticket.Token)
	if err != nil || result == nil || result.Token == lease.Token || result.Attempt != lease.Attempt ||
		result.LeaseGeneration != lease.LeaseGeneration+1 || result.Checkpoint == nil {
		t.Fatalf("recovered lease: %+v %v", result, err)
	}
	replay, err := first.Resume(t.Context(), access, ticket.Token)
	if err != nil || !reflect.DeepEqual(result, replay) {
		t.Fatalf("same ticket rotated the lease twice: %+v %v", replay, err)
	}
	_, err = first.Heartbeat(t.Context(), storage.TaskHeartbeat{ActiveTaskLease: active})
	assertRuntimeFault(t, err, "LEASE_LOST")
	_, err = first.SaveCheckpoint(t.Context(), active, storage.TaskSnapshot{NextStep: "stale"})
	assertRuntimeFault(t, err, "LEASE_LOST")
	for _, body := range db.nodes {
		var node treeNode
		if err := json.Unmarshal(body, &node); err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(node.Value, []byte(ticket.Token)) || bytes.Contains(node.Value, []byte(result.Token)) {
			t.Fatal("recovery exposed a plaintext bearer in storage")
		}
	}
	page, err := first.ReadRuntimeProjectEvents(t.Context(), project, testOwnerBearer, 0, true)
	if err != nil || page.Next != 4 || page.Items[3].Kind != "task_resumed" {
		t.Fatalf("recovery replay appended an extra event: %+v %v", page, err)
	}
	db.leaseNow = ticket.ExpiresAt
	_, err = second.Resume(t.Context(), access, ticket.Token)
	assertRuntimeFault(t, err, "LEASE_LOST")
}

func TestScyllaRecoveryTicketIsLimitedToHolderAndCurrentLease(t *testing.T) {
	db, store, project, _ := runtimeFixture(t)
	if _, _, err := store.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{ProjectKey: project, OwnerCredential: testOwnerBearer,
		ID: "another", Name: "Another", Scope: "write", Credential: secondWorkerBearer}); err != nil {
		t.Fatal(err)
	}
	task := createLeaseTask(t, store, project)
	lease, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil {
		t.Fatal(err)
	}
	access := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: secondWorkerBearer}
	_, err = store.PrepareResume(t.Context(), access, lease.LeaseGeneration)
	assertRuntimeFault(t, err, "LEASE_LOST")
	access.Credential = testAgentBearer
	old, err := store.PrepareResume(t.Context(), access, lease.LeaseGeneration)
	if err != nil {
		t.Fatal(err)
	}
	current, err := store.PrepareResume(t.Context(), access, lease.LeaseGeneration)
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Resume(t.Context(), access, old.Token)
	assertRuntimeFault(t, err, "LEASE_LOST")
	db.leaseNow = lease.LeaseUntil.Add(leaseClockMargin)
	if count, err := store.Reap(t.Context(), project, 1); err != nil || count != 1 {
		t.Fatalf("reap: %d %v", count, err)
	}
	snap, err := store.Read(t.Context(), project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := snap.Get(t.Context(), recoveryKey(project.Project, task.ID)); err != nil || found {
		t.Fatalf("expired recovery ticket remains in the authoritative root: %t %v", found, err)
	}
	_, err = store.Resume(t.Context(), access, current.Token)
	assertRuntimeFault(t, err, "LEASE_LOST")
}

func TestScyllaConcurrentResumeReturnsOnePublishedLease(t *testing.T) {
	db, first, project, _ := runtimeFixture(t)
	task := createLeaseTask(t, first, project)
	active, err := first.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer})
	if err != nil {
		t.Fatal(err)
	}
	use := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testAgentBearer}
	ticket, err := first.PrepareResume(t.Context(), use, active.LeaseGeneration)
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		lease *storage.TaskLease
		err   error
	}
	results := make(chan result, 2)
	for _, peer := range []*TenantStore{first, {db: db}} {
		go func() {
			lease, err := peer.Resume(t.Context(), use, ticket.Token)
			results <- result{lease, err}
		}()
	}
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.lease == nil || !reflect.DeepEqual(a.lease, b.lease) ||
		a.lease.LeaseGeneration != active.LeaseGeneration+1 {
		t.Fatalf("concurrent recovery did not return the single published lease: %v %v", a.err, b.err)
	}
	events, err := first.ReadRuntimeProjectEvents(t.Context(), project, testOwnerBearer, 0, true)
	if err != nil || events.Next != 3 || events.Items[2].Kind != "task_resumed" {
		t.Fatalf("concurrent recovery published twice: %+v %v", events, err)
	}
}

func TestScyllaRecoveryTicketCannotCrossGrantEpoch(t *testing.T) {
	_, store, _, project := runtimeFixture(t)
	change := storage.RuntimeCredentialChange{Tenant: project.Tenant, Project: project.Project, AgentID: "agent",
		OwnerCredential: testOwnerBearer, Lifetime: time.Hour, Channel: storage.CredentialChannelBoth, NewCredential: secondaryBearer}
	grant := storage.AgentProjectGrant{Scope: "write", Enabled: true}
	if _, err := store.PutRuntimeProjectGrant(t.Context(), change, grant, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := store.IssueRuntimeCredential(t.Context(), change); err != nil {
		t.Fatal(err)
	}
	task := createLeaseTask(t, store, project)
	lease, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, TaskID: task.ID, Credential: secondaryBearer})
	if err != nil {
		t.Fatal(err)
	}
	access := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: secondaryBearer}
	ticket, err := store.PrepareResume(t.Context(), access, lease.LeaseGeneration)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutRuntimeProjectGrant(t.Context(), change, storage.AgentProjectGrant{}, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutRuntimeProjectGrant(t.Context(), change, grant, 2); err != nil {
		t.Fatal(err)
	}
	change.NewCredential = "fixture-reissued-secondary-credential"
	if _, err := store.IssueRuntimeCredential(t.Context(), change); err != nil {
		t.Fatal(err)
	}
	access.Credential = change.NewCredential
	_, err = store.Resume(t.Context(), access, ticket.Token)
	assertRuntimeFault(t, err, "LEASE_LOST")
}
