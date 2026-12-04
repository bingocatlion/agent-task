// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaArchiveIndexesRebuildFromAuthoritativeState(t *testing.T) {
	// given
	_, source, key, other := runtimeFixture(t)
	ctx := t.Context()
	repository := storage.RuntimeRepository{ID: "repo", Project: key.Project, Remote: "example.test/team/repo", OpenSpecRoot: "openspec"}
	if _, err := source.LinkRuntimeRepository(ctx, key, testOwnerBearer, repository); err != nil {
		t.Fatal(err)
	}
	work := createLeaseTask(t, source, key)
	lease, err := source.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: work.ID, Credential: testAgentBearer})
	if err != nil || lease == nil {
		t.Fatalf("could not claim fixture lease: %v", err)
	}
	beat := storage.TaskHeartbeat{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{
		ProjectKey: key, TaskID: work.ID, Credential: testAgentBearer}, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		Machine: "fixture-machine", Model: "fixture-model"}
	renewed, err := source.Heartbeat(ctx, beat)
	if err != nil || renewed == nil {
		t.Fatalf("could not renew fixture lease: %v", err)
	}
	create := taskBatch(key, testAgentBearer, "request-rework")
	tasks, err := source.CreateRuntimeTasks(ctx, create)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("could not create fixture task: %v", err)
	}
	submitted := submitForReview(t, source, key, tasks[0].ID, "submit-rework")
	if _, err := source.Review(ctx, storage.TaskReview{
		TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: tasks[0].ID, Credential: testOwnerBearer},
		Verdict:    "reject", Note: "Revise the implementation.", Revision: submitted.SubmissionRevision, RequestID: "reject",
	}); err != nil {
		t.Fatal(err)
	}
	archive := runtimeExecutionTestArchive(t, source, key)

	// when
	projected, err := ProjectRuntimeArchive(ctx, archive)

	// then
	if err != nil || len(projected.Presence) != 1 || projected.Presence[0].Machine != beat.Machine ||
		projected.Presence[0].Model != beat.Model || projected.Presence[0].AgentID != "agent" || projected.Presence[0].SeenAt.IsZero() || len(projected.Preferences) != 1 ||
		projected.Preferences[0].TaskID != tasks[0].ID || !projected.Preferences[0].EligibleAtSnapshot ||
		projected.Preferences[0].CredentialDigest == "" || !projected.Preferences[0].Until.After(archive.CommittedAt) {
		t.Fatalf("operational state lost: %v", err)
	}
	for family, count := range map[string]int{"task-directory": 3, "lease-bucket": 3, "repository-coordinate": 1} {
		got := projected.Indexes[family]
		if got.Matching != count || got.Missing != 0 || got.Stale != 0 || projected.Unmapped[family] != 0 {
			t.Fatalf("%s does not match its authoritative data: %+v", family, got)
		}
	}
	dst := &TenantStore{db: newMemoryTenantBackend()}
	view, err := dst.RestoreTenantArchive(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := view.Apply(ctx, []Mutation{
		{Key: taskDirectoryPageKey(key.Project, 0), Delete: true},
		{Key: leaseBucketKey(key.Project, leaseBucketMinute(renewed.LeaseUntil)), Value: []byte("{}")},
		{Key: repositoryCoordinateKey(repository), Value: []byte(`"wrong-repo"`)},
		{Key: leaseBucketsKey(other.Project), Delete: true},
		{Key: taskDirectoryPageKey(other.Project, taskPositionPageSize), Value: []byte(`[]`)},
	}); err != nil {
		t.Fatal(err)
	}
	projected, err = ProjectRuntimeArchive(ctx, runtimeExecutionTestArchive(t, dst, key))
	if err != nil || projected.Indexes["task-directory"].Missing != 1 || projected.Indexes["task-directory"].Stale != 1 ||
		projected.Indexes["lease-bucket"].Stale != 1 || projected.Indexes["lease-bucket"].Missing != 1 ||
		projected.Indexes["repository-coordinate"].Stale != 1 || len(projected.Execution.Leases) != 1 {
		t.Fatalf("stale index changed authoritative recovery state: %+v %v", projected.Indexes, err)
	}

	ref := preferenceKey(key.Project, tasks[0].ID)
	original := projected.Preferences[0]
	foreign, err := json.Marshal(runtimePreference{Agent: original.AgentID, Until: original.Until,
		CredentialKey: credentialKey(testOwnerBearer)})
	if err != nil {
		t.Fatal(err)
	}
	assertRuntimeArchiveRejected(t, archive, key, Mutation{Key: ref, Value: foreign})
	assertRuntimeArchiveRejected(t, archive, key, Mutation{Key: "presence/absent", Value: []byte(`{"SeenAt":"2026-01-01T09:00:00Z"}`)})
	assertRuntimeArchiveRejected(t, archive, key, Mutation{Key: ref, Value: []byte(`{"Agent":"agent"}`)})

	if err := dst.RevokeRuntimeAgent(ctx, key.Tenant, testOwnerBearer, original.AgentID); err != nil {
		t.Fatal(err)
	}
	revoked, err := ProjectRuntimeArchive(ctx, runtimeExecutionTestArchive(t, dst, key))
	if err != nil || len(revoked.Presence) != 1 || len(revoked.Preferences) != 1 ||
		revoked.Preferences[0].EligibleAtSnapshot || !revoked.Preferences[0].Until.Equal(original.Until) {
		t.Fatalf("Agent revocation left rework eligible or changed its deadline: %v", err)
	}
}
