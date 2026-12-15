// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionMySQLHistoricalRunAndDispatchIdentity(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	db, plan := installScyllaCatalogBeforeProjectExtensions(t, ctx, session, keyspace)
	for _, step := range plan[4:catalogProjectAutoVersion] {
		receipt, err := db.prepare(ctx, step)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
			t.Fatal(err)
		}
		if err := db.seal(ctx, receipt); err != nil {
			t.Fatal(err)
		}
	}
	native := versionedRunsRepo(session, keyspace, catalogProjectAutoVersion)
	_, oldNativeRun := createScyllaRun(t, ctx, native, "existing-native-run", "running")
	before, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || before.Version != catalogProjectAutoVersion || len(before.Pending) < 1 || before.Pending[0].Version != catalogMySQLRunHistoryVersion {
		t.Fatalf("prepare audited v21 data: %+v %v", before, err)
	}
	after, err := ApplyCatalog(ctx, session, keyspace, false)
	if err != nil || after.Version != after.TargetVersion || after.Version < catalogMySQLRunHistoryVersion || len(after.Pending) != 0 ||
		!slices.Equal(before.History, after.History[:before.Version]) {
		t.Fatalf("v22 upgrade changed existing catalog receipts: %+v %v", after, err)
	}
	repo, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	artifacts, err := OpenArtifactsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	httpStore, err := OpenExecutionRunHTTPRepo(repo, artifacts, &RunnerTasksRepo{session: session, nativeRuns: repo})
	if err != nil {
		t.Fatal(err)
	}
	const project = "historical-project"
	const originalID, deletedID = "run-1716123456789123456", "run-1716000000000000000"
	createdAt := time.Date(2024, 5, 19, 16, 50, 56, 789123000, time.UTC)
	origin := mySQLDispatchOrigin{
		Version: mySQLDispatchOriginVersion, CreatedAtNS: createdAt.UnixNano(),
		BatchID: newFixedRunTestOp(t), SourceIdentitySHA256: strings.Repeat("1", 64), SourceSHA256: strings.Repeat("2", 64),
	}
	root := scyllaRunFixture(project)
	root.ID, root.ExecutionContext.RunID, root.ExecutionContext.TraceID = originalID, originalID, originalID
	root.CreatedAt, root.UpdatedAt, root.Revision, root.Generation = createdAt, createdAt.Add(time.Minute), 19, 4
	root.Status = "succeeded"
	root.Nodes["gate"].Status, root.Nodes["gate"].Attempt = "succeeded", 1
	root.Nodes["gate"].Approval = &domain.NodeApproval{UserID: 8, Login: "original-reviewer", Attempt: 1}
	root.Events[0].RunID = originalID
	const artifactBytes = "MySQL artifact with binary content: \x00\xff"
	blob, err := artifacts.stage(ctx, artifactManifest{runID: originalID, blobID: "original-mysql-blob", upload: newFixedRunTestOp(t)},
		strings.NewReader(artifactBytes))
	if err != nil {
		t.Fatal(err)
	}
	query := "INSERT INTO " + artifacts.blobs +
		" (artifact_key,run_id,blob_id,upload_id,size,chunks,digest) VALUES (?,?,?,?,?,?,?) IF NOT EXISTS"
	if ok, err := repo.cas(ctx, query, artifactAddress(originalID, blob.blobID), originalID, blob.blobID,
		blob.upload, blob.size, blob.chunks, blob.digest); err != nil || !ok {
		t.Fatalf("prepare original artifact fixture: %t %v", ok, err)
	}
	root.Artifacts = []domain.Artifact{{ID: "original-mysql-artifact", RunID: originalID, NodeID: "gate",
		Attempt: 1, BlobID: blob.blobID, Name: "original.bin", Size: blob.size, SHA256: blob.digest}}

	active := mySQLHistoryFixture(t, project, "original-request", commandActive, originalID, origin, root)
	sealed := mySQLHistoryFixture(t, project, "original-closed", commandSealed, "", origin, domain.Run{})
	deleted := mySQLHistoryFixture(t, project, "original-deleted", commandDeleted, deletedID, origin, domain.Run{})
	commands := []runCommand{active, sealed, deleted}
	derivedID := runIDPrefix + active.address

	// Prepare the discovery rows before the authoritative command. A crash
	// before publication must leave the original ID, derived ID and list hidden.
	insertMySQLHistoryAliasFixture(t, ctx, repo, active)
	foreign := active
	wrongOrigin := *active.mySQLOrigin
	wrongOrigin.OriginalRunID = "run-false-alias"
	foreign.mySQLOrigin = &wrongOrigin
	insertMySQLHistoryAliasFixture(t, ctx, repo, foreign)
	if err := repo.stageRunIndex(ctx, active); err != nil {
		t.Fatal(err)
	}
	assertMySQLHistoryHidden(t, ctx, repo, originalID, derivedID, project)
	if _, err := artifacts.ArtifactBlob(ctx, originalID, blob.blobID); !errors.Is(err, runstore.ErrArtifactNotFound) {
		t.Fatalf("prepared artifact was published ahead of its Run: %v", err)
	}
	for _, command := range commands {
		if command.state == commandDeleted {
			insertMySQLHistoryAliasFixture(t, ctx, repo, command)
		}
		insertMySQLHistoryCommandFixture(t, ctx, repo, command)
	}
	assertMySQLHistoryHidden(t, ctx, repo, originalID, derivedID, project)
	for _, command := range commands {
		if _, err := repo.RunForDispatch(project, command.key, command.fingerprint); !errors.Is(err, errMySQLRunImportPending) {
			t.Fatalf("unpublished dispatch %s: %v", command.key, err)
		}
		if _, err := repo.SealRunDispatch(project, command.key); !errors.Is(err, errMySQLRunImportPending) {
			t.Fatalf("unpublished dispatch allowed a competing seal %s: %v", command.key, err)
		}
	}
	dispatch := runstore.Dispatch{ProjectID: project, DispatchKey: active.key, Fingerprint: active.fingerprint}
	if _, created, err := repo.CreateDispatchedRunContext(ctx, scyllaRunFixture(project), dispatch); created || !errors.Is(err, errMySQLRunImportPending) {
		t.Fatalf("unpublished dispatch permitted a competing create: %t %v", created, err)
	}

	manifest := make(map[string]string, len(commands))
	for _, command := range commands {
		manifest[command.address] = mySQLDispatchIdentityDigest(command)
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	query = "INSERT INTO " + repo.mySQLRunPublications +
		" (project_id,batch_id,source_identity_sha256,source_sha256,dispatch_manifest) VALUES (?,?,?,?,?) IF NOT EXISTS"
	if ok, err := repo.cas(ctx, query, project, origin.BatchID, origin.SourceIdentitySHA256, origin.SourceSHA256, manifestBytes); err != nil || !ok {
		t.Fatalf("publish fixture identities: %t %v", ok, err)
	}

	resolved, err := repo.RunForDispatch(project, active.key, active.fingerprint)
	if err != nil || resolved.ID != originalID || resolved.ExecutionContext.RunID != originalID ||
		!resolved.CreatedAt.Equal(createdAt) || resolved.Revision != root.Revision || resolved.Generation != root.Generation ||
		resolved.Nodes["gate"] == nil || resolved.Nodes["gate"].Approval == nil ||
		resolved.Nodes["gate"].Approval.Login != "original-reviewer" {
		t.Fatalf("exact MySQL identity, graph or approval changed: %+v %v", resolved, err)
	}
	if run, created, err := repo.CreateDispatchedRunContext(ctx, scyllaRunFixture(project), dispatch); err != nil || created || run.ID != originalID {
		t.Fatalf("valid replay replaced the imported Run: %q %t %v", run.ID, created, err)
	}
	if run, err := repo.SealRunDispatch(project, active.key); err != nil || run.ID != originalID {
		t.Fatalf("seal replaced the imported association: %q %v", run.ID, err)
	}
	if _, err := repo.RunForDispatch(project, active.key, strings.Repeat("d", 64)); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("different fingerprint did not conflict: %v", err)
	}
	if _, err := repo.RunForDispatch("unrelated-project", active.key, active.fingerprint); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("cross-project association: %v", err)
	}
	for _, item := range []struct {
		command runCommand
		err     error
	}{{sealed, runstore.ErrRunDispatchSealed}, {deleted, runstore.ErrRunDispatchDeleted}} {
		if _, err := repo.RunForDispatch(project, item.command.key, item.command.fingerprint); !errors.Is(err, item.err) {
			t.Fatalf("terminal receipt %s: %v", item.command.key, err)
		}
		retry := runstore.Dispatch{ProjectID: project, DispatchKey: item.command.key, Fingerprint: strings.Repeat("c", 64)}
		if _, created, err := repo.CreateDispatchedRunContext(ctx, scyllaRunFixture(project), retry); created || !errors.Is(err, item.err) {
			t.Fatalf("terminal key permitted replacement %s: %t %v", item.command.key, created, err)
		}
	}
	if _, err := repo.RunForDispatch(project, deleted.key, strings.Repeat("d", 64)); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("deleted key lost fingerprint conflict semantics: %v", err)
	}
	list, err := repo.ListExecutionRunHeaders(ctx, []string{project}, root.ExecutionContext.ResponsibleUserID)
	if err != nil || len(list) != 1 || list[0].ID != originalID {
		t.Fatalf("project listing did not preserve the historical public identity: %+v %v", list, err)
	}
	header, err := repo.RunHeader(originalID)
	if err != nil || header.ID != originalID || header.Revision != root.Revision || len(header.Nodes) != 0 {
		t.Fatalf("original public header: %+v %v", header, err)
	}
	if status, found, err := repo.ReadRunStatus(ctx, originalID); err != nil || !found || status != root.Status {
		t.Fatalf("original public run status: %q %t %v", status, found, err)
	}
	if view, ok := httpStore.RunView(originalID); !ok || view.ID != originalID || view.Nodes["gate"] == nil ||
		view.Nodes["gate"].Approval == nil || view.Nodes["gate"].Approval.Login != "original-reviewer" {
		t.Fatalf("normal HTTP store lost the original ID or approval: %+v", view)
	}
	artifact, content, err := httpStore.OpenArtifactContent(ctx, originalID, root.Artifacts[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	gotBytes, readErr := io.ReadAll(content)
	closeErr := content.Close()
	if readErr != nil || closeErr != nil || string(gotBytes) != artifactBytes || artifact.RunID != originalID || artifact.BlobID != blob.blobID {
		t.Fatalf("artifact read lost original bytes or IDs: %q %+v %v", gotBytes, artifact, errors.Join(readErr, closeErr))
	}
	if _, err := artifacts.SaveArtifactBlob(ctx, originalID, "foreign-blob", strings.NewReader("new content")); !errors.Is(err, runstore.ErrArtifactNotFound) {
		t.Fatalf("historical Run accepted a runtime artifact write: %v", err)
	}
	if position, found, err := httpStore.ReadRunStreamPosition(ctx, originalID); err != nil || !found || position.Revision != root.Revision {
		t.Fatalf("normal HTTP stream position did not use the original ID: %+v %t %v", position, found, err)
	}
	if settled, err := repo.HistoricalDispatchSettled(ctx, resolved); err != nil || !settled {
		t.Fatalf("original dispatch cannot prove its settled result: %t %v", settled, err)
	}
	if access, ok, err := repo.RunAccess(originalID); err != nil || !ok || access.ID != originalID || access.ProjectID != project {
		t.Fatalf("original public access scope: %+v %t %v", access, ok, err)
	}
	for _, id := range []string{derivedID, deletedID, wrongOrigin.OriginalRunID, "run-unknown-original"} {
		if _, exists, err := repo.ReadRunStatus(ctx, id); err != nil || exists {
			t.Fatalf("invalid original or derived ID %q exposed a Run: %t %v", id, exists, err)
		}
		if err := repo.DeleteRun(id); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			t.Fatalf("synthetic ID accepted for mutation %q: %v", id, err)
		}
	}
	if err := repo.DeleteRun(originalID); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("original historical identity accepted a runtime graph mutation: %v", err)
	}
	if read, valid := repo.RunState(oldNativeRun.ID); !valid || read.ID != oldNativeRun.ID {
		t.Fatalf("prior native row changed under v22: %+v", read)
	}
	_, newNativeRun := createScyllaRun(t, ctx, repo, "new-native-run", "running")
	if expected, err := RunIDForDispatch(newNativeRun.ExecutionContext.ProjectID, "new-native-run"); err != nil || expected != newNativeRun.ID {
		t.Fatalf("new native Run ID scheme changed: %q %v", newNativeRun.ID, err)
	}

	query = "UPDATE " + repo.table + " SET fingerprint=? WHERE command_id=?"
	if err := repo.query(ctx, query, strings.Repeat("d", 64), active.address).Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.RunForDispatch(project, active.key, ""); !errors.Is(err, errMySQLRunImportInvalid) {
		t.Fatalf("published key accepted a changed fingerprint: %v", err)
	}
	if _, _, err := repo.ReadRunStatus(ctx, originalID); !errors.Is(err, errMySQLRunImportInvalid) {
		t.Fatalf("published ID accepted a changed fingerprint: %v", err)
	}
}

func mySQLHistoryFixture(t *testing.T, project, key, state, id string, origin mySQLDispatchOrigin, run domain.Run) runCommand {
	t.Helper()
	derivedID, err := RunIDForDispatch(project, key)
	if err != nil {
		t.Fatal(err)
	}
	address, err := commandAddress(derivedID)
	if err != nil {
		t.Fatal(err)
	}
	origin.OriginalRunID = id
	command := runCommand{projectID: project, key: key, address: address, state: state, version: 1,
		mySQLOrigin: &origin, operation: newFixedRunTestOp(t), run: run}
	if id != "" {
		command.fingerprint = strings.Repeat("c", 64)
	}
	return command
}

func insertMySQLHistoryAliasFixture(t *testing.T, ctx context.Context, repo *RunsRepo, command runCommand) {
	t.Helper()
	query := "INSERT INTO " + repo.mySQLRunAliases + " (run_id,command_id,batch_id,operation_id) VALUES (?,?,?,?) IF NOT EXISTS"
	origin := command.mySQLOrigin
	if ok, err := repo.cas(ctx, query, origin.OriginalRunID, command.address, origin.BatchID, command.operation); err != nil || !ok {
		t.Fatalf("prepare fixture original ID: %t %v", ok, err)
	}
}

func insertMySQLHistoryCommandFixture(t *testing.T, ctx context.Context, repo *RunsRepo, command runCommand) {
	t.Helper()
	origin, err := json.Marshal(command.mySQLOrigin)
	if err != nil {
		t.Fatal(err)
	}
	var payload, header []byte
	if command.state == commandActive {
		payload, err = encodeRunGraph(command.run)
		if err != nil {
			t.Fatal(err)
		}
		header, err = encodeRunHeader(command.run)
		if err != nil {
			t.Fatal(err)
		}
	}
	query := "INSERT INTO " + repo.table +
		" (command_id,project_id,dispatch_key,fingerprint,command_state,command_version,operation_id,run_status," +
		"lease_generation,run_payload,run_header,mysql_dispatch_origin) VALUES (?,?,?,?,?,?,?,?,?,?,?,?) IF NOT EXISTS"
	if ok, err := repo.cas(ctx, query, command.address, command.projectID, command.key, command.fingerprint,
		command.state, command.version, command.operation, command.run.Status, int64(command.run.Generation), payload, header, origin); err != nil || !ok {
		t.Fatalf("prepare fixture dispatch authority: %t %v", ok, err)
	}
}

func assertMySQLHistoryHidden(t *testing.T, ctx context.Context, repo *RunsRepo, originalID, derivedID, project string) {
	t.Helper()
	for _, id := range []string{originalID, derivedID} {
		if _, found, err := repo.ReadRunStatus(ctx, id); err != nil || found {
			t.Fatalf("unpublished Run ID %q is visible: %t %v", id, found, err)
		}
		if run, err := repo.RunHeader(id); err != nil || run.ID != "" {
			t.Fatalf("unpublished Run header %q is visible: %q %v", id, run.ID, err)
		}
	}
	if runs, err := repo.ListExecutionRunHeaders(ctx, []string{project}, 0); err != nil || len(runs) != 0 {
		t.Fatalf("unpublished Run is visible in project list: %+v %v", runs, err)
	}
}
