// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoPlanStageRegistersEncryptedImmutableManifest(t *testing.T) {
	// given
	in := storage.PlanStageInput{
		Bundle:     storage.PlanBundleInput{Project: claimProject.Project, Change: "feature", Goal: "Protected goal", RepositoryID: "repo-a"},
		FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": {SHA256: strings.Repeat("a", 64), Size: 32}},
	}
	keyring := graphFixtureKeyring(t)
	tag, err := keyring.VerificationTag(keyring.ActiveID(), "mantis-mongodb-plan/v1:"+claimProject.Tenant+"\x00"+claimProject.Project)
	if err != nil {
		t.Fatal(err)
	}
	ok := mongoWriteAccepted()
	plan := bson.M{"_id": planID{Scope: keyForProject(claimProject), Change: "feature"}, "import_version": int64(3)}
	replies := append(ownerReviewFence(), findTasksReply("plan_content_keys"), reflectMongoValue(bson.M{"tag": tag}),
		findTasksReply(planCollection, plan), ok, ok)
	store, seen := mockTaskStore(t, replies...)
	store.contentKeys = keyring

	// when
	stage, err := store.StartRuntimePlanStage(t.Context(), claimProject, "fixture-owner", in)

	// then
	header, marshalErr := json.Marshal(in)
	expected := "stage_" + digestCredential("3\n"+string(header))
	if err != nil || marshalErr != nil || stage.StageID != expected || len(*seen) != 8 {
		t.Fatalf("stage did not bind the manifest to version 3: %+v (%v)", stage, err)
	}
	command := (*seen)[6].Command
	update := mongoUpdateFields(t, command).Lookup("$setOnInsert").Document()
	if bytes.Contains(command, []byte(in.Bundle.Goal)) || update.Lookup("expected_version").AsInt64() != 3 ||
		(*seen)[7].CommandName != "commitTransaction" {
		t.Fatal("stage publication must persist an immutable encrypted manifest and the expected version")
	}
	_, ciphertext := update.Lookup("manifest").Binary()
	binding, err := json.Marshal([]string{"manifest", in.Bundle.Change, stage.StageID})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := keyring.Open("mantis-mongodb-plan/v1:"+claimProject.Tenant, claimProject.Project, binding, ciphertext)
	if err != nil || !bytes.Equal(raw, header) {
		t.Fatal("stored stage cannot recover the original manifest at its scoped coordinates")
	}
	peer, _ := mockTaskStore(t, replies...)
	peer.contentKeys = keyring
	replay, err := peer.StartRuntimePlanStage(t.Context(), claimProject, "fixture-owner", in)
	if err != nil || replay != stage {
		t.Fatalf("repeat stage creation changed the stage ID: %+v (%v)", replay, err)
	}
}
