// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"testing"

	"mantis.local/mantis/hub/storage"
)

// An interrupted manifest creation can be recovered on either Hub and authorizes only the declared bytes.
func TestScyllaStageStartReplaysAcrossHubInstances(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	_, keys := testGraphStorage(t)
	writer.contentKeys = keys
	peer := &TenantStore{db: db, contentKeys: keys}
	ctx := t.Context()
	checklist := []byte("- [ ] 1.1 Publish the plan fixture\n")
	proof := storage.PlanStageFileProof{Size: len(checklist), SHA256: contentRef(checklist)}
	in := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: key.Project, Change: "staged", Goal: "Confirm plan draft"},
		RequestID: "start-stage", FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof}}
	db.failBeforeCAS = true
	_, err := writer.StartRuntimePlanStage(ctx, key, testOwnerBearer, in)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	db.loseCASReply = true
	stage, err := peer.StartRuntimePlanStage(ctx, key, testOwnerBearer, in)
	if err != nil || stage.StageID == "" {
		t.Fatalf("original call could not prove the committed stage: %+v, %v", stage, err)
	}
	replay, err := writer.StartRuntimePlanStage(ctx, key, testOwnerBearer, in)
	if err != nil || replay != stage {
		t.Fatalf("replay: %+v, %v", replay, err)
	}
	changed := in
	changed.Bundle.Goal = "Different goal"
	_, err = writer.StartRuntimePlanStage(ctx, key, testOwnerBearer, changed)
	assertRuntimeFault(t, err, "CONFLICT")
	_, err = peer.StartRuntimePlanStage(ctx, key, testAgentBearer, in)
	assertRuntimeFault(t, err, "FORBIDDEN")
	ref := storage.PlanStageRef{Project: key.Project, Change: in.Bundle.Change, StageID: stage.StageID}
	err = writer.PutRuntimePlanStageFile(ctx, key, testOwnerBearer, ref, "tasks.md", []byte("changed"), proof)
	assertRuntimeFault(t, err, "CONFLICT")
	for _, store := range []*TenantStore{writer, peer} {
		if err := store.PutRuntimePlanStageFile(ctx, key, testOwnerBearer, ref, "tasks.md", checklist, proof); err != nil {
			t.Fatal(err)
		}
	}
	for nodeKey, body := range db.nodes {
		node, err := decodeTreeNode(nodeKey.ref, body)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(node.Value, checklist) || bytes.Contains(node.Value, []byte(in.Bundle.Goal)) {
			t.Fatal("draft content stored in plaintext")
		}
	}
	events, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	count := 0
	for _, event := range events.Items {
		if event.Kind == storage.PlanStageStartedEvent {
			count++
		}
	}
	if err != nil || count != 1 {
		t.Fatalf("stage and receipt must publish one project event: %+v, %v", events.Items, err)
	}
	imported := checklistImport(t, key, in.Bundle.Change, string(checklist), false)
	if _, err := peer.ImportRuntimePlan(ctx, imported); err != nil {
		t.Fatal(err)
	}
	replay, err = writer.StartRuntimePlanStage(ctx, key, testOwnerBearer, in)
	if err != nil || replay != stage {
		t.Fatalf("plan update changed the historical stage: %+v, %v", replay, err)
	}
	in.RequestID = ""
	latest, err := peer.StartRuntimePlanStage(ctx, key, testOwnerBearer, in)
	if err != nil || latest.StageID == "" || latest == stage {
		t.Fatalf("current plan version did not create a distinct stage: %+v, %v", latest, err)
	}
}
