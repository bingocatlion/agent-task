//go:build postgres_integration && scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
	"mantis.local/mantis/hub/storage/postgres"
)

func TestLiveScyllaPostgresTransfersCodeGraphCLI(t *testing.T) {
	ctx := t.Context()
	backend, source, _ := liveRuntimeStores(t)
	project, _ := setupRuntimeFixture(t, source)
	ref := linkTestRepository(t, source, project)
	root := t.TempDir()
	sourceKey := testGraphKeyringFile(t)
	sourceBlobs := filepath.Join(root, "source-objects")
	targetBlobs := filepath.Join(root, "target-objects")
	sourceKeys, err := storage.LoadContentKeys(sourceKey)
	if err != nil {
		t.Fatal(err)
	}
	source.graphBlobs, source.graphKeys = graphblob.Local{Directory: sourceBlobs}, sourceKeys
	prior := buildCodeGraphFixture(t, "PriorGraphRevision")
	current := buildCodeGraphFixture(t, "CurrentGraphRevision")
	feature := storage.RepositoryBranch{Name: "feature/allowed", Commit: strings.Repeat("b", 40)}
	prepare := func(version int64, artifact codeindex.Artifact) storage.GraphBuild {
		t.Helper()
		if _, err := source.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, version, "main", []storage.RepositoryBranch{
			{Name: "main", Commit: artifact.Commit}, feature,
		}); err != nil {
			t.Fatal(err)
		}
		build, err := source.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, storage.GraphBuildInput{
			RepositoryRef: graphRepositoryRef(ref), ExpectedCommit: artifact.Commit, Profile: artifact.Profile,
		})
		if err != nil {
			t.Fatal(err)
		}
		return build
	}
	previousBuild, latestBuild := prepare(0, prior), prepare(1, current)
	if _, err := source.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, storage.RuntimeRefPolicy{
		Mode: "restricted", Grants: map[string][]string{"agent": {feature.Name}},
	}); err != nil {
		t.Fatal(err)
	}
	latestBody, previousBody := graphArtifactBody(t, current), graphArtifactBody(t, prior)
	latest, err := source.PublishRuntimeGraph(ctx, ref, testOwnerBearer, latestBuild, latestBody)
	if err != nil || !latest.Current {
		t.Fatalf("publish current graph: %v", err)
	}
	previous, err := source.PublishRuntimeGraph(ctx, ref, testOwnerBearer, previousBuild, previousBody)
	if err != nil || previous.Current {
		t.Fatalf("preserve late historical graph: %v", err)
	}
	writeKey := func(id, material string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "keys.json")
		body := `{"active":"` + id + `","keys":{"` + id + `":"` + material + `"}}`
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	backupKey := writeKey("backup-fixture", "YmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmI=")
	wrongKey := writeKey("fixture", "YmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmI=")
	targetKey := writeKey("postgres-fixture", "Y2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2NjY2M=")
	const dsnVariable = "MANTIS_POSTGRES_SCYLLA_LIVE_TEST_DSN"
	const instance = "scylla-graph-transfer"
	query, target := postgresStageFixtureWithOptions(t, dsnVariable, postgres.Options{
		InstanceID: instance, ContentKeyFile: targetKey, GraphBlobDir: targetBlobs,
	})
	for name, value := range map[string]string{
		"MANTIS_POSTGRES_DSN": os.Getenv(dsnVariable), "MANTIS_INSTANCE_ID": instance, "MANTIS_OWNER_TOKEN": testOwnerBearer,
		"MANTIS_CONTENT_KEY_FILE": targetKey, "MANTIS_GRAPH_BLOB_DIR": targetBlobs,
	} {
		t.Setenv(name, value)
	}
	tool := buildGraphFixtureCLI(t)
	bundle := filepath.Join(root, "backup")
	const operation = "graph-transfer"
	runGraphBackupCLI(t, tool, backend.config, sourceBlobs, sourceKey, "db-backup", "-driver", "scylladb",
		"-tenant", project.Tenant, "-operation", operation, "-backup-key-file", backupKey, "-out", bundle)
	freeze, err := source.CurrentTenantWriteFreeze(ctx, project.Tenant)
	if err != nil || freeze == nil {
		t.Fatalf("read source freeze: %v", err)
	}
	stageArgs := []string{"db-scylla-stage", "-tenant", project.Tenant, "-operation", operation, "-backup", bundle, "-backup-key-file", backupKey}
	for _, rejected := range []struct{ path, message string }{{"", "original ScyllaDB graph content keyring"}, {wrongKey, "cannot verify"}} {
		cmd := exec.CommandContext(ctx, tool, append(append([]string(nil), stageArgs...), "-source-content-key-file", rejected.path)...)
		if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), rejected.message) {
			t.Fatalf("invalid source key reached staging: %v\n%s", err, out)
		}
		var remaining int
		if err := query.QueryRow(ctx, `SELECT count(*) FROM mantis.tenants`).Scan(&remaining); err != nil || remaining != 0 {
			t.Fatalf("rejected archive left a partial PostgreSQL tenant: %d, %v", remaining, err)
		}
	}
	stageArgs = append(stageArgs, "-source-content-key-file", sourceKey)
	var stage, replay storage.CutoverStage
	if err := json.Unmarshal(runGraphBackupCLI(t, tool, backend.config, targetBlobs, targetKey, stageArgs...), &stage); err != nil ||
		stage.Phase != "staged" || stage.Copied["repository_graph_snapshots"] != 2 || stage.Copied["repository_graph_builds"] != 2 {
		t.Fatalf("stage two authenticated graph snapshots: %+v, %v", stage, err)
	}
	if err := json.Unmarshal(runGraphBackupCLI(t, tool, backend.config, targetBlobs, targetKey, stageArgs...), &replay); err != nil ||
		replay.TargetID != stage.TargetID || replay.Copied["repository_graph_snapshots"] != 2 {
		t.Fatalf("repeat staging did not return the same destination: %+v, %v", replay, err)
	}
	var digest string
	if err := query.QueryRow(ctx, `SELECT object_sha256 FROM mantis.repository_graph_snapshots WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND id=$4`,
		ref.Tenant, ref.Project, ref.RepositoryID, latest.Snapshot.ID).Scan(&digest); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(targetBlobs, graphBlobDirectory(ref), digest+".json")
	sealed, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if id, err := storage.ContentEnvelopeKeyID(sealed); err != nil || id != "postgres-fixture" || bytes.Contains(sealed, latestBody.Body) {
		t.Fatalf("the destination was not resealed with its own key: %s, %v", id, err)
	}
	if err := os.Rename(path, path+".held"); err != nil {
		t.Fatal(err)
	}
	if _, err := target.SealableScyllaCutover(ctx, project.Tenant, operation, stage.TargetID, testOwnerBearer); err == nil {
		t.Fatal("a destination with a missing graph object could seal the source")
	}
	if err := os.Rename(path+".held", path); err != nil {
		t.Fatal(err)
	}
	coordinates := []string{"-tenant", project.Tenant, "-operation", operation, "-generation", strconv.FormatInt(freeze.Generation, 10), "-target-id", stage.TargetID}
	runGraphBackupCLI(t, tool, backend.config, targetBlobs, targetKey, append([]string{"db-scylla-cutover", "seal"}, coordinates...)...)
	runGraphBackupCLI(t, tool, backend.config, targetBlobs, targetKey, append([]string{"db-scylla-cutover", "activate"}, coordinates...)...)
	for _, entry := range []struct {
		commit string
		id     string
		body   []byte
	}{{"", latest.Snapshot.ID, latestBody.Body}, {prior.Commit, previous.Snapshot.ID, previousBody.Body}} {
		status, err := target.RuntimeGraphStatus(ctx, ref, testOwnerBearer, "", entry.commit)
		if err != nil || status.State != "ready" || status.Snapshot == nil || status.Snapshot.ID != entry.id {
			t.Fatalf("activated target lost graph metadata: %+v, %v", status, err)
		}
		body, err := target.RuntimeGraphArtifact(ctx, ref, testOwnerBearer, status)
		if err != nil || !bytes.Equal(body, entry.body) {
			t.Fatalf("activated target lost the CodeGraph bytes: %v", err)
		}
		status.Branch = feature.Name
		body, err = target.RuntimeGraphArtifact(ctx, ref, testAgentBearer, status)
		if len(body) != 0 {
			t.Fatal("the Agent received a graph by supplying an unrelated allowed branch")
		}
		assertRuntimeFault(t, err, "FORBIDDEN")
	}
	status, err := target.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", prior.Commit)
	if err != nil || status.Snapshot != nil || status.State != "not_indexed" {
		t.Fatalf("historical graph discovery bypassed the source branch grant: %+v, %v", status, err)
	}
	t.Log("CLI cutover resealed both actual CodeGraph objects, retained the default and historical snapshots, and enforced ref grants")
}
