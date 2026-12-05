// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"
	"testing"
)

func TestMemoryFilePin_ReplaysUnpinWithoutRemovingANewerPin(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "memory-pin-receipt"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	file := MemoryFileRef{Project: project, Machine: "shared", LogicalPath: "AGENTS.md"}
	if _, err := writer.PutMemoryFile(ctx, owner, MemoryFileInput{MemoryFileRef: file, Content: "Retain this backup."}); err != nil {
		t.Fatal(err)
	}
	file.Version = 1
	pinned, unpinned := true, false
	if _, err := writer.PinMemoryFile(ctx, owner, MemoryFilePinInput{MemoryFileRef: file, Pinned: &pinned}); err != nil {
		t.Fatal(err)
	}
	request := struct {
		MemoryFilePinInput
		Request string `json:"request_id"`
	}{MemoryFilePinInput{MemoryFileRef: file, Pinned: &unpinned}, "original-unpin"}
	const route = "/memory/files/pin"
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	postPlanControl(t, fail(cancel), route, request, http.StatusServiceUnavailable, "COMMIT_UNKNOWN")
	if canceled.Err() == nil {
		t.Fatal("post-commit cancellation was not injected")
	}
	checkPin := func(want bool) {
		t.Helper()
		var pinned bool
		if err := peer.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_file_retention_pins
			WHERE project=? AND key=? AND version=?)`, project, file.Address().Key, file.Version).Scan(&pinned); err != nil || pinned != want {
			t.Fatalf("pin is %t, want %t: %v", pinned, want, err)
		}
	}
	checkPin(false)
	original := postPlanControl(t, peer, route, request, http.StatusOK, `"pinned":false`)
	postPlanControl(t, writer, route, MemoryFilePinInput{MemoryFileRef: file, Pinned: &pinned}, http.StatusOK, `"pinned":true`)
	if replay := postPlanControl(t, peer, route, request, http.StatusOK, `"pinned":false`); replay != original {
		t.Fatal("historical unpin acknowledgment changed")
	}
	checkPin(true)
	request.Pinned = &pinned
	postPlanControl(t, peer, route, request, http.StatusConflict, "CONFLICT")
	request.Pinned = &unpinned
	request.Version++
	postPlanControl(t, peer, route, request, http.StatusConflict, "CONFLICT")
	checkPin(true)
	var audits int
	if err := peer.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE project=? AND kind='memory_file_pin_changed'`, project).Scan(&audits); err != nil || audits != 1 {
		t.Fatalf("expected one audit event for the committed keyed change, got %d: %v", audits, err)
	}
}
