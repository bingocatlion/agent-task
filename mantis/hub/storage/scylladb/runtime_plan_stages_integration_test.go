//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"testing"

	"mantis.local/mantis/hub/storage"
)

// TestLiveScyllaPlanStageReconcilesPublishedRoot exercises two independent CQL sessions.
func TestLiveScyllaPlanStageReconcilesPublishedRoot(t *testing.T) {
	staging, writer, peer := liveRuntimeRaceStores(t)
	key, other := setupRuntimeFixture(t, writer)
	_, keys := testGraphStorage(t)
	writer.contentKeys, peer.contentKeys = keys, keys
	ctx := t.Context()
	checklist := []byte("- [ ] 1.1 Validate the plan stage on ScyllaDB\n")
	proof := storage.PlanStageFileProof{Size: len(checklist), SHA256: contentRef(checklist)}
	in := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: key.Project, Change: "stage-on-scylla", Goal: "Fixture plan goal"},
		RequestID: "open-native-stage", FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof}}
	before := liveProjectCursor(t, peer, key)
	staging.before = func(_, _ tenantHead) {
		if cursor := liveProjectCursor(t, peer, key); cursor != before {
			t.Fatalf("unpublished stage became visible at project cursor %d", cursor)
		}
	}
	staging.interruptResult = func() error {
		// Move the tenant head to force reconciliation through the persisted receipt.
		if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, "native-move-after-plan-stage")); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	stage, err := writer.StartRuntimePlanStage(ctx, key, testOwnerBearer, in)
	cursor := liveProjectCursor(t, peer, key)
	if err != nil || stage.StageID == "" || !staging.applied || cursor != before+1 {
		t.Fatalf("original call did not recover the published stage: %+v, applied=%v, cursor=%d->%d, %v", stage, staging.applied, before, cursor, err)
	}
	if original, err := peer.StartRuntimePlanStage(ctx, key, testOwnerBearer, in); err != nil || original != stage {
		t.Fatalf("native replay changed the committed stage: %+v (%v)", original, err)
	}
	ref := storage.PlanStageRef{Project: key.Project, Change: in.Bundle.Change, StageID: stage.StageID}
	if err := peer.PutRuntimePlanStageFile(ctx, key, testOwnerBearer, ref, "tasks.md", checklist, proof); err != nil {
		t.Fatal(err)
	}
	view, err := writer.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := view.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	saved, manifest, err := writer.readRuntimePlanStage(ctx, view, ref)
	if err != nil || bytes.Contains(saved.Manifest, []byte(in.Bundle.Goal)) || manifest.Bundle.Goal != in.Bundle.Goal {
		t.Fatalf("the original encrypted manifest did not survive the retry: %v", err)
	}
	fileKey := planStageFileKey(ref, "tasks.md")
	sealed, found, err := record[[]byte](ctx, view, fileKey)
	if err != nil || !found || bytes.Contains(sealed, checklist) {
		t.Fatalf("encrypted upload is absent or stored in plaintext: %v", err)
	}
	actual, err := keys.Open(key.Tenant, key.Project, []byte(fileKey), sealed)
	if err != nil || !bytes.Equal(actual, checklist) {
		t.Fatalf("independent session lost the file bytes: %v", err)
	}
}
