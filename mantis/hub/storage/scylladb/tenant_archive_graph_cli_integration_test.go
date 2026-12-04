//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

func TestLiveScyllaCodeGraphBackupCLI(t *testing.T) {
	sourceBackend, source, _ := liveRuntimeStores(t)
	targetBackend, target, targetReader := liveRuntimeStores(t)
	project, _ := setupRuntimeFixture(t, source)
	ref := linkTestRepository(t, source, project)
	ctx := t.Context()
	artifact := buildCodeGraphFixture(t, "ArchivedStep")
	graphKeyPath := testGraphKeyringFile(t)
	graphKeys, err := storage.LoadContentKeys(graphKeyPath)
	if err != nil {
		t.Fatal(err)
	}
	sourceBlobs := graphblob.Local{Directory: filepath.Join(t.TempDir(), "source-objects")}
	targetBlobs := graphblob.Local{Directory: filepath.Join(t.TempDir(), "target-objects")}
	source.graphBlobs, source.graphKeys = sourceBlobs, graphKeys
	targetReader.graphBlobs, targetReader.graphKeys = targetBlobs, graphKeys
	branch := storage.RepositoryBranch{Name: "main", Commit: artifact.Commit}
	if _, err := source.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, branch.Name, []storage.RepositoryBranch{branch}); err != nil {
		t.Fatal(err)
	}
	build, err := source.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, storage.GraphBuildInput{
		RepositoryRef: graphRepositoryRef(ref), ExpectedCommit: artifact.Commit, Profile: artifact.Profile,
	})
	if err != nil {
		t.Fatal(err)
	}
	body := graphArtifactBody(t, artifact)
	published, err := source.PublishRuntimeGraph(ctx, ref, testOwnerBearer, build, body)
	if err != nil || !published.Current {
		t.Fatalf("publish real graph backup fixture: %v", err)
	}
	tool := buildGraphFixtureCLI(t)
	backupKeyPath := filepath.Join(t.TempDir(), "backup-keys.json")
	if err := os.WriteFile(backupKeyPath, []byte(`{"active":"backup-fixture","keys":{"backup-fixture":"YmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmI="}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(t.TempDir(), "saved")
	runGraphBackupCLI(t, tool, sourceBackend.config, sourceBlobs.Directory, graphKeyPath,
		"db-backup", "-driver", "scylladb", "-tenant", project.Tenant, "-operation", "graph-backup",
		"-backup-key-file", backupKeyPath, "-out", bundle)
	envelope, err := os.ReadFile(filepath.Join(bundle, "tenant.archive"))
	if err != nil {
		t.Fatal(err)
	}
	backupKeyID, err := storage.ContentEnvelopeKeyID(envelope)
	if err != nil || backupKeyID != "backup-fixture" || bytes.Contains(envelope, body.Body) {
		t.Fatal("the CLI archive was not sealed with the independent backup key")
	}
	freeze, err := source.CurrentTenantWriteFreeze(ctx, project.Tenant)
	if err != nil || freeze == nil || freeze.ID != "graph-backup" {
		t.Fatalf("CLI backup did not persist the expected source freeze: %v", err)
	}
	runGraphBackupCLI(t, tool, targetBackend.config, targetBlobs.Directory, graphKeyPath,
		"db-restore", "-driver", "scylladb", "-tenant", project.Tenant, "-backup-key-file", backupKeyPath, "-backup", bundle)
	snapshot, err := target.Read(ctx, project.Tenant)
	if err != nil || snapshot.head.epoch <= 1 {
		t.Fatalf("restore did not publish a new target epoch: %v", err)
	}
	status, err := targetReader.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", artifact.Commit)
	if err != nil || status.Snapshot == nil || status.Snapshot.ID != published.Snapshot.ID {
		t.Fatalf("target did not retain the actual CodeGraph snapshot: %v", err)
	}
	decoded, err := targetReader.RuntimeGraphArtifact(ctx, ref, testAgentBearer, status)
	if err != nil || !bytes.Equal(decoded, body.Body) {
		t.Fatalf("restore into empty object storage lost the original graph: %v", err)
	}
	t.Log("Recovered the original CodeGraph bytes after encrypted CLI backup and native restore")
}

func buildGraphFixtureCLI(t *testing.T) string {
	t.Helper()
	tool := filepath.Join(t.TempDir(), "mantis-hub")
	compile := exec.CommandContext(t.Context(), "go", "build", "-o", tool, "./cmd/mantis-hub")
	compile.Dir = "../../.."
	if output, err := compile.CombinedOutput(); err != nil {
		t.Fatalf("compile Mantis CLI: %v\n%s", err, output)
	}
	return tool
}

func runGraphBackupCLI(t *testing.T, binary string, cfg Config, blobPath, graphKeyPath string, args ...string) []byte {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), binary, args...)
	cmd.Env = append(os.Environ(),
		"MANTIS_SCYLLADB_HOSTS="+strings.Join(cfg.Hosts, ","), "MANTIS_SCYLLADB_PORT="+strconv.Itoa(cfg.Port),
		"MANTIS_SCYLLADB_DATACENTER="+cfg.DataCenter, "MANTIS_SCYLLADB_KEYSPACE="+cfg.Keyspace,
		"MANTIS_SCYLLADB_DEV_MODE="+strconv.FormatBool(cfg.Development),
		"MANTIS_SCYLLADB_CA_FILE="+cfg.CAFile, "MANTIS_SCYLLADB_TLS_SERVER_NAME="+cfg.TLSServerName,
		"MANTIS_SCYLLADB_USERNAME=", "MANTIS_SCYLLADB_PASSWORD=",
		"MANTIS_GRAPH_BLOB_DIR="+blobPath, "MANTIS_CONTENT_KEY_FILE="+graphKeyPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("ScyllaDB %s failed: %v\n%s", args[0], err, out)
	}
	return out
}
