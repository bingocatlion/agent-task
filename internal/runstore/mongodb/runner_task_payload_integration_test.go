// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"fmt"
	"os"
	"testing"
	"time"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoRunnerTaskFullSkillBudget(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_LARGE_PAYLOAD") != "1" {
		t.Skip("enable the 64 MiB skill payload fixture for a dedicated run")
	}
	ctx, store, db := newMongoRunnerTaskFixture(t, nil)
	const skillID = "full-budget"
	// One shared backing buffer keeps fixture setup small. The per-file
	// offsets make the bytes distinguishable, and serialization still sends
	// a complete independent copy of every file.
	pattern := transferBytes(int(domain.SkillFileMaxBytes) + 8)
	files := map[string][]byte{}
	var refs []domain.SkillFileRef
	for remaining, i := domain.SkillTotalMaxBytes, 0; remaining > 0; i++ {
		size := min(remaining, domain.SkillFileMaxBytes)
		path := fmt.Sprintf("fixtures/part-%02d.bin", i)
		files[path] = pattern[i : i+int(size)]
		refs = append(refs, domain.SkillFileRef{Path: path, Size: size})
		remaining -= size
	}
	if err := domain.ValidateSkillFileRefs(refs); err != nil {
		t.Fatal("full-budget fixture is outside supported skill limits:", err)
	}
	const taskID = "runner-full-skill-budget"
	task := domain.RunnerTask{
		ID: taskID, Provider: "codex", RunID: "full-budget-run", Prompt: "Process the whole skill bundle",
		Invocation: &domain.RunnerInvocation{RunID: "full-budget-run", Assets: domain.AgentAssetBundle{
			Skills:     []domain.SkillDefinition{{ID: skillID, Name: skillID, FileRefs: refs}},
			SkillFiles: map[string]map[string][]byte{skillID: files},
		}},
	}

	mustPutMongoRunnerTask(t, store, task)
	var header runnerTaskDoc
	if err := db.Collection(runnerTasks).FindOne(ctx, idFilter(taskID)).Decode(&header); err != nil {
		t.Fatal("read full-budget task header:", err)
	}
	if header.Payload.Size <= 64<<20 || header.Payload.Parts < 2 {
		t.Fatalf("fixture did not exercise a payload above 64 MiB: %d bytes in %d parts", header.Payload.Size, header.Payload.Parts)
	}
	requireCount(t, ctx, db.Collection(runnerTaskPayloads), runnerPayloadFilter(header.Payload.ID), header.Payload.Parts)
	requireCount(t, ctx, db.Collection(runnerTaskPayloadManifests),
		bson.D{{Key: "_id", Value: header.Payload.ID}, {Key: "state", Value: "published"}}, 1)

	now := time.Now().UTC()
	claim := mustClaimMongoRunnerTask(t, store, "runner-full-budget", "codex", taskID, now)
	if claim.Invocation == nil || len(claim.Invocation.Assets.SkillFiles[skillID]) != len(refs) {
		t.Fatal("claim omitted files from the full skill budget")
	}
	for _, ref := range refs {
		if !bytes.Equal(claim.Invocation.Assets.SkillFiles[skillID][ref.Path], files[ref.Path]) {
			t.Fatalf("claim reconstructed incorrect bytes for %s", ref.Path)
		}
	}
	control, ok := store.RunnerTaskControl(taskID)
	if !ok || control.Invocation != nil || !control.HasLiveLease("runner-full-budget", claim.Attempt, now) {
		t.Fatal("control read did not retain a lightweight lease view for the full-size task")
	}
	t.Logf("round-tripped %d bytes of skill files in a %d-byte invocation through %d parts",
		domain.SkillTotalMaxBytes, header.Payload.Size, header.Payload.Parts)
}

func TestMongoRunnerTaskReclaimsAbandonedAndRetiredPayloads(t *testing.T) {
	ctx, store, db := newMongoRunnerTaskFixture(t, nil)
	manifests := db.Collection(runnerTaskPayloadManifests)
	parts := db.Collection(runnerTaskPayloads)
	now := time.Now().UTC()
	fixtures := []struct {
		state     string
		cleanupAt time.Time
		kept      int64
	}{
		{state: "staging", cleanupAt: now.Add(-time.Hour)},
		{state: "garbage", cleanupAt: now.Add(-time.Hour)},
		{state: "staging", cleanupAt: now.Add(time.Hour), kept: 1},
	}
	ids := make([]bson.ObjectID, 0, len(fixtures))
	for _, fixture := range fixtures {
		id := bson.NewObjectID()
		ids = append(ids, id)
		data := []byte("fixture data")
		// Simulate a process exit after staging a part or retiring a manifest
		// and before cleaning up. No task header references these generations.
		if _, err := manifests.InsertOne(ctx, bson.D{
			{Key: "_id", Value: id},
			{Key: "state", Value: fixture.state},
			{Key: "cleanup_at", Value: fixture.cleanupAt},
			{Key: "written", Value: int64(1)},
			{Key: "size", Value: int64(len(data))},
			{Key: "parts", Value: int64(1)},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := parts.InsertOne(ctx, runnerTaskPayloadPart{
			ID: runnerTaskPayloadKey{PayloadID: id, Part: 0}, Data: data,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if tasks, err := store.ExpireRunnerTasks(now); err != nil || len(tasks) != 0 {
		t.Fatalf("payload cleanup exposed a task or failed: tasks=%d error=%v", len(tasks), err)
	}
	for i, fixture := range fixtures {
		requireCount(t, ctx, manifests, idFilter(ids[i]), fixture.kept)
		requireCount(t, ctx, parts, runnerPayloadFilter(ids[i]), fixture.kept)
	}
	if tasks := store.RunnerTasks(); len(tasks) != 0 {
		t.Fatalf("unpublished payloads exposed %d runner tasks", len(tasks))
	}
}
