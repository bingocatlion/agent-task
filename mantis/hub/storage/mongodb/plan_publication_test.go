// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoPlanApplyCommitsTasksDocumentsAndReplayTogether(t *testing.T) {
	// given
	const owner = "fixture-owner"
	const tasks = "# Tasks\n- [ ] 1.1 Implement the fixture\n"
	const proposal = "# Protected proposal content\n"
	keyring := graphFixtureKeyring(t)
	project := keyForProject(claimProject)
	base := planID{Scope: project, Change: "feature"}
	bundle := storage.PlanBundleInput{Project: project.Project, Change: base.Change, Files: map[string]string{"tasks.md": tasks, "proposal.md": proposal}}
	payload, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	digest := bytesDigest(payload)
	version := int64(3)
	id := planResourceID{Plan: base, Reference: planPreviewReference(version, digest)}
	manifest, err := planPreviewManifest(bundle)
	if err != nil {
		t.Fatal(err)
	}
	header, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	codecStore := &Store{contentKeys: keyring}
	sealed, err := codecStore.sealPlanBytes(id, "preview-manifest", "", header)
	if err != nil {
		t.Fatal(err)
	}
	preview := planPreviewDocument{ID: id, ExpectedVersion: version, Digest: digest, Manifest: sealed, Created: claimTime}
	parts := make([]any, 0, len(bundle.Files))
	for path, body := range bundle.Files {
		file, err := codecStore.newPlanFilePart(id, planPartPreviewFile, path, []byte(body))
		if err != nil {
			t.Fatal(err)
		}
		parts = append(parts, file)
	}
	tag, err := keyring.VerificationTag(keyring.ActiveID(), planContentNamespace(project)+"\x00"+project.Project)
	if err != nil {
		t.Fatal(err)
	}
	ok := mongoWriteAccepted()
	in := storage.ApplyPlanBundleInput{Project: project.Project, Change: base.Change, ImportID: id.Reference,
		ManifestSHA256: digest, ExpectedPlanVersion: &version}
	ownerReads := append(ownerReviewFence(), findTasksReply(planContentKeyCollection), reflectMongoValue(bson.M{"tag": tag}))
	beforeWrite := append(slices.Clone(ownerReads), findTasksReply(planPreviewCollection, preview),
		findTasksReply(planCollection, planDocument{ID: base, ImportVersion: version}),
		findTasksReply(planBundlePartCollection, parts...), findTasksReply(taskCollection))
	replies := append(slices.Clone(beforeWrite), ok, ok, ok, ok,
		findTasksReply(planDocumentCollection), ok, findTasksReply(planDocumentCollection), ok, ok, ok, ok)
	store, seen := mockTaskStore(t, replies...)
	store.contentKeys = keyring

	// when
	applied, err := store.ApplyRuntimePlanBundle(t.Context(), claimProject, owner, in, planPreviewFixtureCompiler)

	// then
	if err != nil || applied.ImportID != id.Reference || applied.PlanVersion != 4 || len(applied.Tasks) != 1 ||
		applied.Tasks[0].Key != "1.1" || len(applied.Documents) != 2 || applied.Documents[0].Version != 1 || len(*seen) != 20 {
		t.Fatalf("did not publish a scoped task and its two plan documents: %+v (%v)", applied, err)
	}
	for _, index := range []int{9, 10, 12, 14, 16, 17, 18, 19} {
		if (*seen)[index].Command.Lookup("txnNumber").AsInt64() != (*seen)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatal("part of the publication escaped its transaction")
		}
	}
	if (*seen)[19].CommandName != "commitTransaction" || (*seen)[14].Command.Lookup("insert").StringValue() != planDocumentCollection ||
		(*seen)[17].Command.Lookup("insert").StringValue() != planBundlePartCollection ||
		bytes.Contains((*seen)[14].Command, []byte(proposal)) || bytes.Contains((*seen)[17].Command, []byte(applied.Tasks[0].ID)) {
		t.Fatal("document content or publication receipt was not protected")
	}

	t.Run("replay returns the committed result without reading the current plan", func(t *testing.T) {
		published := preview
		fields := mongoUpdateFields(t, (*seen)[18].Command).Lookup("$set").Document()
		published.PublishedVersion = fields.Lookup("published_version").AsInt64()
		published.ResultSize = int(fields.Lookup("result_size").AsInt64())
		published.ResultDigest = fields.Lookup("result_digest").StringValue()
		saved := handoffReceiptFromInsert[planBundlePart](t, (*seen)[17].Command)
		peer, commands := mockTaskStore(t, append(slices.Clone(ownerReads), findTasksReply(planPreviewCollection, published),
			findTasksReply(planBundlePartCollection, saved), ok)...)
		peer.contentKeys = keyring
		got, err := peer.ApplyRuntimePlanBundle(t.Context(), claimProject, owner, in, planPreviewFixtureCompiler)
		if err != nil || got.ImportID != applied.ImportID || got.PlanVersion != applied.PlanVersion ||
			len(got.Tasks) != 1 || got.Tasks[0].ID != applied.Tasks[0].ID || !slices.Equal(got.Documents, applied.Documents) ||
			len(*commands) != 8 || (*commands)[7].CommandName != "commitTransaction" {
			t.Fatalf("failed to replay the original publication: %+v (%v)", got, err)
		}
	})
	t.Run("published manifest mismatch is a receipt conflict", func(t *testing.T) {
		published := preview
		published.PublishedVersion = applied.PlanVersion
		peer, _ := mockTaskStore(t, append(slices.Clone(ownerReads), findTasksReply(planPreviewCollection, published), ok)...)
		peer.contentKeys = keyring
		changed := in
		mismatchedVersion := version + 1
		changed.ExpectedPlanVersion = &mismatchedVersion
		_, err := peer.ApplyRuntimePlanBundle(t.Context(), claimProject, owner, changed, planPreviewFixtureCompiler)
		if !storage.IsReceiptParameterConflict(err) {
			t.Fatalf("changed publication replay was not classified as a receipt conflict: %v", err)
		}
	})

	t.Run("document insert failure aborts the whole publication", func(t *testing.T) {
		fail := append(slices.Clone(replies[:14]), bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}, ok)
		peer, commands := mockTaskStore(t, fail...)
		peer.contentKeys = keyring
		got, err := peer.ApplyRuntimePlanBundle(t.Context(), claimProject, owner, in, planPreviewFixtureCompiler)
		if err == nil || got.ImportID != "" || len(*commands) != 16 || (*commands)[15].CommandName != "abortTransaction" {
			t.Fatalf("document failure did not abort the publication: %+v (%v)", got, err)
		}
	})

	t.Run("stale preview cannot reach source assembly", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(slices.Clone(ownerReads), findTasksReply(planPreviewCollection, preview),
			findTasksReply(planCollection, planDocument{ID: base, ImportVersion: 4}), ok)...)
		peer.contentKeys = keyring
		got, err := peer.ApplyRuntimePlanBundle(t.Context(), claimProject, owner, in, planPreviewFixtureCompiler)
		assertClaimFault(t, err, "VERSION_CONFLICT")
		if got.ImportID != "" || len(*seen) != 8 || (*seen)[7].CommandName != "abortTransaction" {
			t.Fatal("obsolete preview entered the publish path")
		}
	})
}
