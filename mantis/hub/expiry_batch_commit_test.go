// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"strings"
	"testing"
	"time"
)

func TestExpiryWorker_RecoversOriginalLeaseBatchAfterLostReply(t *testing.T) {
	ctx := t.Context()
	writer, peer, loseCommitReply, owner := openProjectEnrollmentReceiptFixture(t)
	clock := time.Now().Truncate(time.Second)
	writer.now = func() time.Time { return clock }
	peer.now = writer.now
	const project = "expiry-lease-receipt"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	actor, err := writer.Authenticate(ctx, agent.Token, ownerCommandReceiptFixtureKey)
	if err != nil {
		t.Fatal(err)
	}
	claim := func(title string) *Claim {
		t.Helper()
		task, err := peer.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: randomID("fixture_"), TaskDraft: TaskDraft{Title: title}})
		if err != nil {
			t.Fatal(err)
		}
		lease, err := peer.ClaimTask(ctx, actor, ClaimTaskInput{Project: project, TaskID: task.ID})
		if err != nil || lease == nil {
			t.Fatalf("fixture could not claim %s: %v", title, err)
		}
		return lease
	}

	claim("Original lease expiry")
	clock = clock.Add(writer.lease + time.Second)
	var peerCount int64
	faulted := loseCommitReply(func() {
		claim("Later expiry on another connection")
		claim("Second later expiry on another connection")
		clock = clock.Add(writer.lease + time.Second)
		peerCount, err = peer.Reap(ctx)
		if err != nil || peerCount != 2 {
			t.Fatalf("independent expiry batch: count=%d error=%v", peerCount, err)
		}
	})
	count, err := faulted.Reap(ctx)
	if err != nil || count != 1 {
		t.Fatalf("original expiry batch after lost commit reply: count=%d error=%v", count, err)
	}
	events, err := peer.Events(ctx, owner, project, 0)
	if err != nil {
		t.Fatal(err)
	}
	batches := 0
	for _, event := range events.Items {
		if event.Kind == "lease_expired" {
			batches++
		}
	}
	if batches != int(count+peerCount) {
		t.Fatalf("expected %d committed expiry events, found %d", count+peerCount, batches)
	}
}

func TestExpiryWorker_RecoversOriginalRegistrationBatchAfterLostReply(t *testing.T) {
	ctx := t.Context()
	writer, peer, loseCommitReply, owner := openProjectEnrollmentReceiptFixture(t)
	clock := time.Now().Truncate(time.Second)
	writer.now = func() time.Time { return clock }
	peer.now = writer.now
	const project = "expiry-registration-receipt"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	register := func(name string) {
		t.Helper()
		invite, err := peer.CreateApprovalEnrollment(ctx, owner, AgentInput{Project: project, Scope: "write"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := peer.BeginRegistration(ctx, BeginRegistrationInput{
			EnrollInput: EnrollInput{Code: invite.Code, Name: name}, Proof: strings.Repeat("ab", 32),
		}); err != nil {
			t.Fatal(err)
		}
	}

	register("Original Applicant")
	clock = clock.Add(enrollmentLifetime + time.Second)
	faulted := loseCommitReply(func() {
		register("Later Applicant")
		register("Second Later Applicant")
		clock = clock.Add(enrollmentLifetime + time.Second)
		if count, err := peer.ExpireRegistrations(ctx); err != nil || count != 2 {
			t.Fatalf("independent registration expiry: count=%d error=%v", count, err)
		}
	})
	count, err := faulted.ExpireRegistrations(ctx)
	if err != nil || count != 1 {
		t.Fatalf("original registration expiry batch after lost commit reply: count=%d error=%v", count, err)
	}
	items, err := peer.ListRegistrations(ctx, owner, project)
	if err != nil || len(items) != 3 {
		t.Fatalf("expected all three registrations: count=%d error=%v", len(items), err)
	}
	for _, item := range items {
		if item.State != registrationExpired {
			t.Fatalf("registration %s has state %q", item.ID, item.State)
		}
	}
}

func TestExpiryWorker_DoesNotCountRollbackOrAConcurrentBatch(t *testing.T) {
	ctx := t.Context()
	writer, owner, _, fault := credentialCommitFixture(t)
	clock := time.Now().Truncate(time.Second)
	writer.now = func() time.Time { return clock }
	invite, err := writer.CreateApprovalEnrollment(ctx, owner, AgentInput{Project: "demo", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.BeginRegistration(ctx, BeginRegistrationInput{
		EnrollInput: EnrollInput{Code: invite.Code, Name: "Applicant"}, Proof: strings.Repeat("ab", 32),
	}); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(enrollmentLifetime + time.Second)
	var peerCount int64
	faulted := fault(false, func() {
		peerCount, err = writer.ExpireRegistrations(ctx)
		if err != nil || peerCount != 1 {
			t.Fatalf("another worker should expire the registration after rollback: count=%d error=%v", peerCount, err)
		}
	})
	count, err := faulted.ExpireRegistrations(ctx)
	if count != 0 || PublicFault(err).Code != "COMMIT_UNKNOWN" {
		t.Fatalf("rollback must not assume the other worker's batch: count=%d error=%v", count, err)
	}
	countOwnerProvisioningEvents(t, writer, "registration_expired", 1)
}
