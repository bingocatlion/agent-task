// SPDX-License-Identifier: GPL-3.0-only

package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func commitNativeCheckpointFixture(t *testing.T, pool *CheckpointTransfers, target, archiveID string, archive []byte) domain.RunnerWorkspaceResponse {
	t.Helper()
	call := func(operation string, input domain.WorkspaceCheckpointTransfer) domain.RunnerWorkspaceResponse {
		return pool.Handle(t.Context(), target, domain.RunnerWorkspaceRequest{
			RunID: "native-checkpoint", WorkspaceLayout: domain.RunnerWorkspaceLayoutShared,
			Operation: operation, CheckpointTransfer: &input,
		})
	}
	digest := sha256.Sum256(archive)
	response := call(domain.RunnerWorkspaceOperationCheckpointUpload, domain.WorkspaceCheckpointTransfer{
		Size: int64(len(archive)), SHA256: hex.EncodeToString(digest[:]), NativeArchiveID: archiveID,
	})
	var transfer domain.WorkspaceCheckpointTransfer
	if response.Error != "" || json.Unmarshal(response.Payload, &transfer) != nil || transfer.ID == "" || transfer.NativeArchiveID != archiveID {
		t.Fatalf("workspace upload did not bind the native archive: %+v", response)
	}
	for offset := 0; offset < len(archive); {
		end := min(offset+WorkspaceCheckpointChunkBytes, len(archive))
		response = call(domain.RunnerWorkspaceOperationCheckpointAppend, domain.WorkspaceCheckpointTransfer{
			ID: transfer.ID, Offset: int64(offset), Data: archive[offset:end],
		})
		if response.Error != "" {
			t.Fatalf("could not stage workspace bytes: %+v", response)
		}
		offset = end
	}
	return call(domain.RunnerWorkspaceOperationCheckpointCommit, domain.WorkspaceCheckpointTransfer{ID: transfer.ID})
}

func TestNativeWorkspaceCheckpointReceiptSurvivesLostCommitReply(t *testing.T) {
	fixture := t.TempDir()
	source, target := filepath.Join(fixture, "source"), filepath.Join(fixture, "target")
	if err := os.Mkdir(source, 0o700); err != nil {
		t.Fatal(err)
	}
	makeArchive := func(content string) []byte {
		t.Helper()
		if err := os.WriteFile(filepath.Join(source, "note"), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		var archive bytes.Buffer
		if err := CreateWorkspaceCheckpointToContext(context.Background(), source, &archive); err != nil {
			t.Fatal(err)
		}
		return archive.Bytes()
	}
	archiveID := strings.Repeat("a", 32)
	archive := makeArchive("archived original")
	var first CheckpointTransfers
	defer first.Close()
	if invalid := commitNativeCheckpointFixture(t, &first, target, archiveID, []byte("invalid archive with valid transport hash")); invalid.Status != http.StatusConflict {
		t.Fatalf("invalid workspace archive was reported as restored: %+v", invalid)
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatalf("a failed restore exposed the workspace or its receipt: %v", err)
	}
	receiptPath := filepath.Join(target, nativeCheckpointReceipt)
	response := commitNativeCheckpointFixture(t, &first, target, archiveID, archive)
	var receipt struct{ Restored bool }
	if response.Error != "" || json.Unmarshal(response.Payload, &receipt) != nil || !receipt.Restored {
		t.Fatalf("correct workspace archive was not restored: %+v", response)
	}
	if data, err := os.ReadFile(filepath.Join(target, "note")); err != nil || string(data) != "archived original" {
		t.Fatalf("restored workspace contents were not published together: %v", err)
	}
	archiveHash := sha256.Sum256(archive)
	want := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%x", archiveID, len(archive), archiveHash)))
	if stored, err := os.ReadFile(receiptPath); err != nil || !bytes.Equal(stored, want[:]) {
		t.Fatalf("published workspace lacks the exact restore receipt: %v", err)
	}
	marker, err := os.Stat(receiptPath)
	if err != nil || marker.Mode().Perm() != 0o600 {
		t.Fatalf("invalid restore receipt file: %v", err)
	}
	root, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target, "note"), []byte("edited after the restore"), 0o600); err != nil {
		t.Fatal(err)
	}
	first.Close()

	// The new transfer pool knows nothing about the first RPC acknowledgement.
	// It can confirm that operation from the immutable receipt on disk.
	var reopened CheckpointTransfers
	defer reopened.Close()
	response = commitNativeCheckpointFixture(t, &reopened, target, archiveID, archive)
	receipt.Restored = false
	if response.Error != "" || json.Unmarshal(response.Payload, &receipt) != nil || !receipt.Restored {
		t.Fatalf("exact replay after losing reply failed: %+v", response)
	}
	if differentID := commitNativeCheckpointFixture(t, &reopened, target, strings.Repeat("b", 32), archive); differentID.Status != http.StatusConflict {
		t.Fatalf("different archive ID overwrote the existing workspace: %+v", differentID)
	}
	if differentBody := commitNativeCheckpointFixture(t, &reopened, target, archiveID, makeArchive("different archive bytes")); differentBody.Status != http.StatusConflict {
		t.Fatalf("different archive digest overwrote the existing workspace: %+v", differentBody)
	}
	if after, err := os.Stat(target); err != nil || !os.SameFile(root, after) {
		t.Fatalf("a repeated restore replaced the published directory: %v", err)
	}
	if after, err := os.Stat(receiptPath); err != nil || !os.SameFile(marker, after) {
		t.Fatalf("a repeated restore replaced the published receipt: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(target, "note")); err != nil || string(data) != "edited after the restore" {
		t.Fatalf("a repeated restore overwrote later changes: %v", err)
	}
}

func TestNativeWorkspaceCheckpointUploadRejectsOtherLeaseScopes(t *testing.T) {
	fixture := t.TempDir()
	source, target := filepath.Join(fixture, "source"), filepath.Join(fixture, "target")
	if err := os.Mkdir(source, 0o700); err != nil {
		t.Fatal(err)
	}
	const original = "only the current lease may stage this archive"
	if err := os.WriteFile(filepath.Join(source, "note"), []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	if err := CreateWorkspaceCheckpointToContext(t.Context(), source, &archive); err != nil {
		t.Fatal(err)
	}
	var pool CheckpointTransfers
	defer pool.Close()
	call := func(operation, scope string, input domain.WorkspaceCheckpointTransfer) domain.RunnerWorkspaceResponse {
		return pool.Handle(t.Context(), target, domain.RunnerWorkspaceRequest{
			RunID: "native-checkpoint", WorkspaceLayout: domain.RunnerWorkspaceLayoutShared,
			Operation: operation, NativeCheckpointScope: scope, CheckpointTransfer: &input,
		})
	}
	manifest := domain.WorkspaceCheckpointTransfer{
		Size: int64(archive.Len()), SHA256: fmt.Sprintf("%x", sha256.Sum256(archive.Bytes())), NativeArchiveID: strings.Repeat("a", 32),
	}
	if res := call(domain.RunnerWorkspaceOperationCheckpointUpload, "malformed-scope", manifest); res.Status != http.StatusConflict {
		t.Fatalf("invalid scope created an upload handle: %+v", res)
	}
	unbound := manifest
	unbound.NativeArchiveID = ""
	old, successor := strings.Repeat("a", 64), strings.Repeat("b", 64)
	if res := call(domain.RunnerWorkspaceOperationCheckpointUpload, old, unbound); res.Status != http.StatusConflict || pool.Active() {
		t.Fatalf("scoped restore accepted an unbound archive: %+v", res)
	}
	open := func(scope string) domain.WorkspaceCheckpointTransfer {
		t.Helper()
		var result domain.WorkspaceCheckpointTransfer
		res := call(domain.RunnerWorkspaceOperationCheckpointUpload, scope, manifest)
		if res.Status != http.StatusOK || json.Unmarshal(res.Payload, &result) != nil || result.ID == "" || result.NativeCheckpointScope != scope {
			t.Fatalf("Runner did not acknowledge the capability bound to the upload: %+v", res)
		}
		return result
	}
	previous, active := open(old), open(successor)
	for _, tc := range []struct {
		id, wrongScope string
	}{
		{active.ID, old},
		{previous.ID, successor},
		{active.ID, ""},
	} {
		// The outer control-plane scope is authoritative. Copying a prior
		// scope echo into the nested manifest does not grant access.
		input := domain.WorkspaceCheckpointTransfer{ID: tc.id, Data: archive.Bytes(), NativeCheckpointScope: successor}
		for _, op := range []string{domain.RunnerWorkspaceOperationCheckpointAppend, domain.RunnerWorkspaceOperationCheckpointCommit, domain.RunnerWorkspaceOperationCheckpointClose} {
			if res := call(op, tc.wrongScope, input); res.Status != http.StatusConflict || !strings.Contains(res.Error, "scope mismatch") {
				t.Fatalf("nearby or unscoped lease was accepted for %s: %+v", op, res)
			}
		}
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatalf("rejected operation published the workspace: %v", err)
	}
	appendResult := call(domain.RunnerWorkspaceOperationCheckpointAppend, successor, domain.WorkspaceCheckpointTransfer{ID: active.ID, Data: archive.Bytes()})
	var ack domain.WorkspaceCheckpointTransfer
	if appendResult.Status != http.StatusOK || json.Unmarshal(appendResult.Payload, &ack) != nil ||
		ack.ID != active.ID || ack.NativeCheckpointScope != successor || ack.Offset != int64(archive.Len()) {
		t.Fatalf("rejected requests mutated the accepted offset or closed the active transfer: %+v", appendResult)
	}
	if res := call(domain.RunnerWorkspaceOperationCheckpointCommit, old, domain.WorkspaceCheckpointTransfer{ID: active.ID}); res.Status != http.StatusConflict {
		t.Fatalf("older scope committed a fully staged successor archive: %+v", res)
	}
	if res := call(domain.RunnerWorkspaceOperationCheckpointCommit, successor, domain.WorkspaceCheckpointTransfer{ID: active.ID}); res.Status != http.StatusOK {
		t.Fatalf("successor scope could not commit its own archived bytes: %+v", res)
	}
	if data, err := os.ReadFile(filepath.Join(target, "note")); err != nil || string(data) != original {
		t.Fatalf("restored bytes did not match the original archive: %v", err)
	}
}
