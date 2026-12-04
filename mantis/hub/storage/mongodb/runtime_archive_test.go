// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoRuntimeArchive_PreservesQueueAndAuthorityWhenTenantSharesDatabase(t *testing.T) {
	// given
	tenant, rows := runtimeArchiveFixture()
	data := encodeRuntimeArchive(t, rows)

	// when
	image, ledger, graphs, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)

	// then
	if err != nil || ledger.Version != ledger.TargetVersion || ledger.Version == 0 || len(graphs) != 0 {
		t.Fatalf("project managed BSON archive: %v", err)
	}
	if image.Tenant != tenant || image.CatalogVersion != ledger.Version || len(image.Projects) != 1 ||
		len(image.Authority.Agents) != 2 || len(image.Authority.Grants) != 1 || len(image.Authority.Credentials) != 2 {
		t.Fatalf("projection did not preserve this tenant's authority and project: %+v", image)
	}
	project := image.Projects[0]
	if project.Project.ID != "build" || project.Project.UnblockOn != "review" || project.Cursor != 3 ||
		len(project.Events) != 3 || project.Events[2].Cursor != 3 || len(project.Repositories) != 1 ||
		len(project.Plans) != 1 || project.Plans[0].RepositoryID != "repo" || project.Plans[0].ImportVersion != 2 {
		t.Fatalf("project data does not match the archived references: %+v", project)
	}
	if len(project.Tasks) != 2 || project.Tasks[0].ID != "finish" || project.Tasks[0].Position != 2 ||
		project.Tasks[1].ID != "prepare" || project.Tasks[1].Position != 3 ||
		!slices.Equal(project.Tasks[0].DependencyEdges, []storage.RuntimeDependencyEdge{{PrerequisiteID: "prepare", Source: "openspec", Enabled: true}}) ||
		len(project.Tasks[0].Dependencies) != 1 || !project.Tasks[0].Dependencies[0].Satisfied {
		t.Fatalf("current queue positions or dependency state changed: %+v", project.Tasks)
	}
	if len(image.Submissions) != 1 || image.Submissions[0].TaskID != "prepare" || image.Submissions[0].Author != "builder" ||
		image.Submissions[0].Revision != 1 || image.Submissions[0].CredentialDigest != strings.Repeat("a", 64) {
		t.Fatalf("submission provenance was lost: %+v", image.Submissions)
	}
	credential := image.Authority.Credentials[0]
	if credential.ID != "builder" || credential.Generation != 1 || !credential.Revoked || credential.Digest != strings.Repeat("a", 64) ||
		credential.Project != "build" || !image.Authority.Grants[0].Primary || image.Authority.Grants[0].CredentialEpoch != 2 {
		t.Fatalf("historical grant epoch must fence the original credential: %+v", credential)
	}
	if len(image.Unmapped) != 1 || image.Unmapped[receiptCollection] != 1 {
		t.Fatalf("missing explicit count for a selected tenant's unmapped receipts: %+v", image.Unmapped)
	}
}

func runtimeArchiveFixture() (string, map[string][]any) {
	const tenant = "source"
	project := projectID{Tenant: tenant, Project: "build"}
	foreign := projectID{Tenant: "foreign", Project: project.Project}
	stamp := time.Unix(1700000010, 0).UTC()
	ownerDigest := strings.Repeat("b", 64)
	worker := agentID{Tenant: tenant, Actor: "builder"}
	owner := agentID{Tenant: tenant, Actor: "owner"}
	prerequisite := taskDocument{ID: taskID{Scope: project, Task: "prepare"}, Position: 3,
		Submission: &taskSubmission{Agent: worker.Actor, CredentialDigest: strings.Repeat("a", 64), Revision: 1}, Value: storage.RuntimeTask{
			ID: "prepare", Project: project.Project, Key: "prepare", Title: "Prepare", Status: "review", Source: "manual",
			SyncStatus: "synced", Version: 3, Attempt: 1, Generation: 1, Revision: 1}}
	finish := taskDocument{ID: taskID{Scope: project, Task: "finish"}, Position: 2, Fingerprint: strings.Repeat("d", 64),
		Value: storage.RuntimeTask{ID: "finish", Project: project.Project, Change: "delivery", Key: "1.1", Title: "Finish",
			Status: "todo", Source: "openspec", SyncStatus: "pending", Version: 1}}
	event := func(cursor int64, task, actor, kind, status string) eventDocument {
		return eventDocument{ID: eventID{Scope: project, Cursor: cursor},
			Value: storage.RuntimeProjectEvent{Cursor: cursor, TaskID: task, Actor: actor, Kind: kind, Status: status, At: stamp}}
	}
	return tenant, map[string][]any{
		projectCollection: {projectState{ID: project, UnblockOn: "review", EventCursor: 3, LeaseClock: stamp},
			projectState{ID: foreign, UnblockOn: "done"}},
		agentCollection: {
			bson.D{{Key: "_id", Value: owner}, {Key: "name", Value: "Owner"}, {Key: "owner", Value: true},
				{Key: "active", Value: true}, {Key: "bootstrap_digest", Value: ownerDigest}},
			managedAgent{ID: worker, Name: "Builder", Home: "build", Active: true, Generation: 1},
		},
		grantCollection: {
			managedGrant{ID: grantID{Tenant: tenant, Actor: worker.Actor, Project: project.Project},
				Scope: "write", Active: true, Version: 3, CredentialEpoch: 2},
		},
		credentialCollection: {
			credentialDocument{ID: credentialID{Tenant: tenant, Digest: strings.Repeat("a", 64)}, Active: true,
				Authority: credentialAuthority{Actor: worker.Actor, Project: project.Project, Channel: "both", GrantEpoch: 1},
				Expires:   stamp.Add(time.Hour)},
			bson.D{{Key: "_id", Value: credentialID{Tenant: tenant, Digest: ownerDigest}},
				{Key: "actor", Value: owner.Actor}, {Key: "owner_key", Value: true}, {Key: "active", Value: true}, {Key: "channel", Value: "both"}},
		},
		repositoryCollection: {repositoryBinding{ID: repositoryID{Scope: project, Repo: "repo"},
			Remote: "example.test/mantis/app", OpenSpecRoot: "openspec"}},
		planCollection: {planDocument{ID: planID{Scope: project, Change: "delivery"}, Goal: "Ship", Updated: stamp,
			Binding: planBinding{RepositoryID: "repo", SourceSHA256: strings.Repeat("c", 64)}, ImportVersion: 2}},
		taskCollection:       {prerequisite, finish},
		dependencyCollection: {dependencyEdge{ID: dependencyID{TaskRef: finish.ID, Prerequisite: "prepare"}, Source: "openspec"}},
		eventCollection:      {event(3, "prepare", "builder", "task_handed_off", "review"), event(1, "prepare", "owner", "task_created", "todo"), event(2, "", "owner", "plan_imported", "applied")},
		receiptCollection: {
			taskReceipt{ID: receiptID{Scope: project, Principal: "owner", Kind: "unmapped-fixture-command", Request: "prepare"}, Fingerprint: strings.Repeat("e", 64), Count: 1},
			taskReceipt{ID: receiptID{Scope: foreign, Principal: "owner", Kind: "unmapped-fixture-command", Request: "foreign"}, Fingerprint: strings.Repeat("e", 64), Count: 1},
		},
	}
}

func TestMongoRuntimeArchive_DigestBindsUnmappedRowsButExcludesNeighborTenants(t *testing.T) {
	// given
	tenant, rows := runtimeArchiveFixture()
	digest := func() string {
		t.Helper()
		data := encodeRuntimeArchive(t, rows)
		archive, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
		if err != nil {
			t.Fatal(err)
		}
		return archive.TenantSHA256
	}
	original := digest()
	if len(original) != 64 {
		t.Fatalf("archive must expose a SHA-256 of the tenant's raw BSON, got %q", original)
	}

	// when and then
	neighbor := rows[receiptCollection][1].(taskReceipt)
	neighbor.Count++
	rows[receiptCollection][1] = neighbor
	if digest() != original {
		t.Fatal("a change in another tenant must not change the digest")
	}
	own := rows[receiptCollection][0].(taskReceipt)
	own.Count++
	rows[receiptCollection][0] = own
	if digest() == original {
		t.Fatal("a change to this tenant's unmapped receipt must change the digest")
	}
}

func TestMongoRuntimeArchive_RejectsIncompleteTaskCreationReceipts(t *testing.T) {
	for _, test := range []struct {
		name     string
		receipt  bool
		ordinals []int
		message  string
	}{
		{"missing response", true, []int{0}, "count does not match"},
		{"duplicate ordinal", true, []int{0, 0}, "duplicate or invalid response items"},
		{"orphan response", false, []int{0}, "without a creation receipt"},
	} {
		t.Run(test.name, func(t *testing.T) {
			// given
			tenant, rows := runtimeArchiveFixture()
			key := receiptID{Scope: projectID{Tenant: tenant, Project: "build"}, Principal: "owner", Kind: "create-task", Request: "batch"}
			if test.receipt {
				rows[receiptCollection] = append(rows[receiptCollection], taskReceipt{ID: key, Fingerprint: strings.Repeat("a", 64), Count: 2})
			}
			for _, ordinal := range test.ordinals {
				rows[receiptItemCollection] = append(rows[receiptItemCollection], receiptItem{ID: receiptItemID{Receipt: key, Ordinal: ordinal},
					Value: storage.RuntimeTask{ID: "historical-task", Project: key.Scope.Project, Version: 1}})
			}
			data := encodeRuntimeArchive(t, rows)

			// when
			image, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)

			// then
			if err == nil || !strings.Contains(err.Error(), test.message) || image.Tenant != "" {
				t.Fatalf("incomplete task receipt was not rejected: %q %v", image.Tenant, err)
			}
		})
	}
}

func TestMongoRuntimeArchive_PreservesLegacyFingerprintSpelling(t *testing.T) {
	// given
	tenant, rows := runtimeArchiveFixture()
	key := receiptID{Scope: projectID{Tenant: tenant, Project: "build"}, Principal: "owner", Kind: "edit-task", Request: "edit"}
	fingerprint := strings.Repeat("A", 64)
	body, err := json.Marshal(storage.RuntimeTask{ID: "historic", Project: key.Scope.Project, Version: 2})
	if err != nil {
		t.Fatal(err)
	}
	rows[receiptCollection] = append(rows[receiptCollection], taskResultReceipt{ID: key, Fingerprint: fingerprint, Count: 1, Body: body})
	data := encodeRuntimeArchive(t, rows)

	// when
	image, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)

	// then
	if err != nil || len(image.CommandReceipts) != 1 || image.CommandReceipts[0].Fingerprint != fingerprint {
		t.Fatalf("task receipt must keep the originally accepted SHA-256 spelling: %v", err)
	}
}

func encodeRuntimeArchive(t *testing.T, rows map[string][]any) []byte {
	t.Helper()
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	_, ledger := catalogSnapshotAuditFixture(plans)
	entries := make(map[string][]byte)
	for _, row := range ledger {
		raw, err := bson.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		entry := ledgerCollection + ".bson"
		entries[entry] = append(entries[entry], raw...)
	}
	for _, name := range catalogSnapshotCollections(plans) {
		entry := name + ".bson"
		entries[entry] = nil
		for _, row := range rows[name] {
			raw, err := bson.Marshal(row)
			if err != nil {
				t.Fatal(err)
			}
			entries[entry] = append(entries[entry], raw...)
		}
	}
	return fixtureCatalogSnapshot(t, entries)
}

func TestMongoRuntimeArchive_RejectsAmbiguousTenantWhenBSONRepeatsField(t *testing.T) {
	// given
	tenant, rows := runtimeArchiveFixture()
	rows[receiptCollection] = append(rows[receiptCollection], bson.D{
		{Key: "_id", Value: bson.D{{Key: "tenant", Value: "foreign"}, {Key: "tenant", Value: tenant},
			{Key: "project", Value: "build"}, {Key: "principal", Value: "owner"}, {Key: "kind", Value: "create-task"},
			{Key: "request", Value: "ambiguous"}}},
		{Key: "fingerprint", Value: strings.Repeat("e", 64)}, {Key: "count", Value: 1},
	})
	data := encodeRuntimeArchive(t, rows)

	// when
	image, version, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)

	// then
	if err == nil || !strings.Contains(err.Error(), "duplicate BSON field") || image.Tenant != "" || version.Version != 0 {
		t.Fatalf("ambiguous tenant did not invalidate the projection: tenant=%q schema=%d err=%v", image.Tenant, version.Version, err)
	}
}

func TestMongoRuntimeArchive_RejectsBrokenReferencesWhenBackupFramingIsValid(t *testing.T) {
	for _, scenario := range []struct {
		name   string
		edit   func(map[string][]any)
		reason string
	}{
		{name: "dependency in a different tenant", edit: func(rows map[string][]any) {
			task := rows[taskCollection][0].(taskDocument)
			task.ID.Scope.Tenant = "foreign"
			rows[taskCollection][0] = task
		}, reason: "dependency crosses a project boundary"},
		{name: "dependency in a different project", edit: func(rows map[string][]any) {
			task := rows[taskCollection][0].(taskDocument)
			task.ID.Scope.Project, task.Value.Project = "other", "other"
			rows[taskCollection][0] = task
			rows[projectCollection] = append(rows[projectCollection], projectState{ID: task.ID.Scope, UnblockOn: "done"})
		}, reason: "dependency crosses a project boundary"},
		{name: "active dependency cycle", edit: func(rows map[string][]any) {
			task := rows[taskCollection][0].(taskDocument)
			rows[dependencyCollection] = append(rows[dependencyCollection], dependencyEdge{
				ID: dependencyID{TaskRef: task.ID, Prerequisite: "finish"}, Source: "manual",
			})
		}, reason: "active dependency cycle"},
		{name: "event history gap", edit: func(rows map[string][]any) {
			rows[eventCollection] = rows[eventCollection][1:]
		}, reason: "gap in the project event history"},
		{name: "missing bound repository", edit: func(rows map[string][]any) {
			delete(rows, repositoryCollection)
		}, reason: "plan references a missing repository"},
		{name: "submission claims a different principal", edit: func(rows map[string][]any) {
			task := rows[taskCollection][0].(taskDocument)
			task.Submission.Agent = "owner"
			rows[taskCollection][0] = task
		}, reason: "submission does not match"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			// given
			tenant, rows := runtimeArchiveFixture()
			scenario.edit(rows)
			archive := encodeRuntimeArchive(t, rows)
			// when
			image, status, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(archive), int64(len(archive)), tenant)
			// then
			if err == nil || !strings.Contains(err.Error(), scenario.reason) || image.Tenant != "" || status.Version != 0 {
				t.Fatalf("invalid business references produced a projection: tenant=%q schema=%d err=%v", image.Tenant, status.Version, err)
			}
		})
	}
}

func TestMongoRuntimeArchive_RejectsFrozenImageWhenItContainsHeldWork(t *testing.T) {
	// given
	tenant, rows := runtimeArchiveFixture()
	rows[tenantWriteCollection] = mongoWriteLanesFixture(tenant, tenantWriteFrozen, 2, "cutover")
	task := rows[taskCollection][1].(taskDocument)
	deadline := time.Unix(1700000200, 0).UTC()
	task.Value.Status, task.Value.Holder, task.Value.LeaseUntil = "doing", "builder", &deadline
	task.Value.Attempt, task.Value.Generation = 1, 1
	task.ClaimDigest = strings.Repeat("f", 64)
	rows[taskCollection][1] = task
	data := encodeRuntimeArchive(t, rows)

	// when
	image, status, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)

	// then
	if err == nil || !strings.Contains(err.Error(), "still contains held tasks") || image.Tenant != "" || status.Version != 0 {
		t.Fatalf("a frozen image containing live work should fail preflight: %q %d %v", image.Tenant, status.Version, err)
	}
}
