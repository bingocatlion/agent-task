// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile/codec"
)

func TestMongoPlanStagePreviewValidatesCompleteFilesAndCommitsOnlyDraft(t *testing.T) {
	// given
	const tasks = "# Tasks\n- [ ] 1.1 Implement the fixture\n"
	const proposal = "# Protected proposal body\n"
	change := "feature"
	keyring := graphFixtureKeyring(t)
	project := keyForProject(claimProject)
	base := planID{Scope: project, Change: change}
	header := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: project.Project, Change: change}, FileProofs: map[string]storage.PlanStageFileProof{
		"tasks.md":    {SHA256: digestCredential(tasks), Size: len(tasks)},
		"proposal.md": {SHA256: digestCredential(proposal), Size: len(proposal)},
	}}
	payload, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	id := planResourceID{Plan: base, Reference: "stage_" + digestCredential("3\n"+string(payload))}
	codecStore := &Store{contentKeys: keyring}
	sealed, err := codecStore.sealPlanBytes(id, "manifest", "", payload)
	if err != nil {
		t.Fatal(err)
	}
	stage := planStageDocument{ID: id, ExpectedVersion: 3, Manifest: sealed}
	proof := header.FileProofs["tasks.md"]
	files := []planBundlePart{planStageFixtureFile(t, codecStore, id, "tasks.md", tasks), planStageFixtureFile(t, codecStore, id, "proposal.md", proposal)}
	tag, err := keyring.VerificationTag(keyring.ActiveID(), planContentNamespace(project)+"\x00"+project.Project)
	if err != nil {
		t.Fatal(err)
	}
	ok := mongoWriteAccepted()
	reads := append(ownerReviewFence(), findTasksReply(planContentKeyCollection), reflectMongoValue(bson.M{"tag": tag}),
		findTasksReply(planStageCollection, stage))
	planVersion := findTasksReply(planCollection, planDocument{ID: base, ImportVersion: 3})
	t.Run("upload stores exact encrypted file at its manifest coordinate", func(t *testing.T) {
		peer, commands := mockTaskStore(t, append(slices.Clone(reads), ok, ok)...)
		peer.contentKeys = keyring
		ref := storage.PlanStageRef{Project: project.Project, Change: change, StageID: id.Reference}
		if err := peer.PutRuntimePlanStageFile(t.Context(), claimProject, "fixture-owner", ref, "tasks.md", []byte(tasks), proof); err != nil {
			t.Fatal(err)
		}
		if len(*commands) != 8 || (*commands)[6].Command.Lookup("update").StringValue() != planBundlePartCollection ||
			bytes.Contains((*commands)[6].Command, []byte(tasks)) || (*commands)[7].CommandName != "commitTransaction" {
			t.Fatal("upload did not persist only the protected part")
		}
		peer, _ = mockTaskStore(t, append(slices.Clone(reads), ok)...)
		peer.contentKeys = keyring
		err := peer.PutRuntimePlanStageFile(t.Context(), claimProject, "fixture-owner", ref, "tasks.md", []byte(tasks+"changed"), proof)
		assertClaimFault(t, err, "CONFLICT")
	})
	replies := append(slices.Clone(reads), planVersion, findTasksReply(planBundlePartCollection, files[0], files[1]),
		findTasksReply("plan_previews"), findTasksReply(taskCollection), ok, ok, ok, ok, ok)
	store, commands := mockTaskStore(t, replies...)
	store.contentKeys = keyring
	ref := storage.PlanStageRef{Project: project.Project, Change: change, StageID: id.Reference}
	compile := planPreviewFixtureCompiler

	// when
	out, err := store.PreviewRuntimePlanStage(t.Context(), claimProject, "fixture-owner", ref, compile)

	// then
	if err != nil || !strings.HasPrefix(out.ImportID, "import_") || out.ExpectedPlanVersion != 3 || len(out.Files) != 2 ||
		len(out.Tasks) != 1 || out.Tasks[0].Key != "1.1" || out.Tasks[0].Action != "add" || len(*commands) != 15 {
		t.Fatalf("complete staged draft did not preview: %+v (%v)", out, err)
	}
	names := []string{"insert", "insert", "update", "delete", "commitTransaction"}
	for i, name := range names {
		command := (*commands)[10+i]
		if command.CommandName != name || bytes.Contains(command.Command, []byte(proposal)) || bytes.Contains(command.Command, []byte("Implement the fixture")) {
			t.Fatal("preview must publish only scoped encrypted draft parts and then remove the upload parts")
		}
	}
	if (*commands)[10].Command.Lookup("insert").StringValue() != "plan_previews" ||
		(*commands)[13].Command.Lookup("delete").StringValue() != planBundlePartCollection {
		t.Fatal("preview changed the tasks or plan collections")
	}
	persisted := handoffReceiptFromInsert[planPreviewDocument](t, (*commands)[10].Command)
	parts, err := (*commands)[11].Command.Lookup("documents").Array().Values()
	if err != nil || len(parts) != 3 {
		t.Fatal("expected one protected view part and two protected source files")
	}
	var viewPart planBundlePart
	if err := bson.Unmarshal(parts[0].Document(), &viewPart); err != nil {
		t.Fatal(err)
	}
	t.Run("completed stage replays after upload parts are removed", func(t *testing.T) {
		complete := stage
		complete.PreviewID = out.ImportID
		replies := append(slices.Clone(reads[:5]), findTasksReply(planStageCollection, complete),
			findTasksReply(planPreviewCollection, persisted), findTasksReply(planBundlePartCollection, viewPart), ok)
		peer, seen := mockTaskStore(t, replies...)
		peer.contentKeys = keyring
		replayed, err := peer.PreviewRuntimePlanStage(t.Context(), claimProject, "fixture-owner", ref, compile)
		if err != nil || replayed.ImportID != out.ImportID || !slices.Equal(replayed.Tasks, out.Tasks) || len(*seen) != 9 {
			t.Fatalf("completed stage did not replay its immutable view: %+v (%v)", replayed, err)
		}
	})
	t.Run("same inline bundle reuses the staged preview", func(t *testing.T) {
		bundle := header.Bundle
		bundle.Files = map[string]string{"tasks.md": tasks, "proposal.md": proposal}
		replies := append(slices.Clone(reads[:5]), planVersion, findTasksReply(planPreviewCollection, persisted),
			findTasksReply(planBundlePartCollection, viewPart), ok)
		peer, seen := mockTaskStore(t, replies...)
		peer.contentKeys = keyring
		inline, err := peer.PreviewRuntimePlanBundle(t.Context(), claimProject, "fixture-owner", bundle, compile)
		if err != nil || inline.ImportID != out.ImportID || inline.ManifestSHA256 != out.ManifestSHA256 || len(*seen) != 9 {
			t.Fatalf("inline preview did not reuse the same version and input digest: %+v (%v)", inline, err)
		}
	})

	t.Run("incomplete upload cannot publish", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(slices.Clone(reads), planVersion, findTasksReply(planBundlePartCollection, files[0]), ok)...)
		peer.contentKeys = keyring
		_, err := peer.PreviewRuntimePlanStage(t.Context(), claimProject, "fixture-owner", ref, compile)
		assertClaimFault(t, err, "CONFLICT")
		if len(*seen) != 9 || (*seen)[8].CommandName != "abortTransaction" {
			t.Fatal("incomplete upload reached draft publication")
		}
	})
	t.Run("stale stage is fenced before file assembly", func(t *testing.T) {
		newer := findTasksReply(planCollection, planDocument{ID: base, ImportVersion: 4})
		peer, seen := mockTaskStore(t, append(slices.Clone(reads), newer, ok)...)
		peer.contentKeys = keyring
		_, err := peer.PreviewRuntimePlanStage(t.Context(), claimProject, "fixture-owner", ref, compile)
		assertClaimFault(t, err, "VERSION_CONFLICT")
		if len(*seen) != 8 || (*seen)[7].CommandName != "abortTransaction" {
			t.Fatal("stale stage reached file assembly")
		}
	})
}

func TestMongoPlanPreviewViewEncryptionSplitsAndOrdersLargeBodies(t *testing.T) {
	base := planID{Scope: keyForProject(claimProject), Change: "feature"}
	id := planResourceID{Plan: base, Reference: "import_large"}
	store := &Store{contentKeys: graphFixtureKeyring(t)}
	body := bytes.Repeat([]byte("x"), planPreviewPartSize+30)
	body[len(body)-1] = 'y'

	parts, err := store.splitPlanParts(id, planPartPreviewView, body)
	if err != nil || len(parts) != 2 {
		t.Fatalf("large preview was not split: %d (%v)", len(parts), err)
	}
	if parts[0].ID.Part != "00000000" || parts[1].ID.Part != "00000001" || len(parts[0].Content) > planPreviewPartSize+128 {
		t.Fatal("a preview part escaped the BSON size bound or order")
	}
	if _, err := store.openPlanBytes(id, planPartPreviewView, parts[0].ID.Part, parts[1].Content); err == nil {
		t.Fatal("the encrypted second part could be moved to the first position")
	}
}

func TestMongoPlanImportHistoryExposesOnlyScopedPreviewMetadata(t *testing.T) {
	base := planID{Scope: keyForProject(claimProject), Change: "feature"}
	digest := strings.Repeat("a", 64)
	id := planResourceID{Plan: base, Reference: planPreviewReference(3, digest)}
	record := planPreviewDocument{ID: id, ExpectedVersion: 3, Digest: digest, RepositoryID: "repo-a",
		SourceCommit: strings.Repeat("b", 40), Created: claimTime}
	project := findTasksReply(projectCollection, projectState{ID: base.Scope})
	ok := mongoWriteAccepted()
	store, seen := mockTaskStore(t, append(ownerReviewFence()[:2:2], project, findTasksReply(planPreviewCollection, record), ok)...)

	items, err := store.ListRuntimePlanImports(t.Context(), claimProject, "fixture-owner", base.Change)

	if err != nil || len(items) != 1 || items[0].ImportID != id.Reference || items[0].RepositoryID != record.RepositoryID ||
		items[0].ManifestSHA256 != digest || items[0].SourceCommit != record.SourceCommit || !items[0].CreatedAt.Equal(claimTime) ||
		len(*seen) != 5 || (*seen)[3].Command.Lookup("projection", "manifest").AsInt64() != 0 {
		t.Fatalf("plan history did not return bounded metadata: %+v (%v)", items, err)
	}
}

func planStageFixtureFile(t *testing.T, store *Store, id planResourceID, path, value string) planBundlePart {
	t.Helper()
	part, err := store.newPlanFilePart(id, planPartStageFile, path, []byte(value))
	if err != nil {
		t.Fatal(err)
	}
	return part
}

func planPreviewFixtureCompiler(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
	parsed, err := codec.Parse([]byte(in.Files["tasks.md"]), in.Sequential)
	if err != nil {
		return storage.RuntimePlanImport{}, nil, nil, err
	}
	out := storage.RuntimePlanImport{ProjectKey: claimProject, Change: in.Change}
	var diff []storage.ImportTaskDiff
	for _, row := range parsed {
		out.Entries = append(out.Entries, row.Entry)
		diff = append(diff, storage.ImportTaskDiff{Key: row.Entry.Key, Line: row.Line, Title: row.Entry.Title, Action: "add"})
	}
	var files []storage.ImportFile
	for _, path := range []string{"proposal.md", "tasks.md"} {
		files = append(files, storage.ImportFile{Path: path, Document: storage.PlanBundleDocumentName(path), SHA256: digestCredential(in.Files[path])})
	}
	return out, files, diff, nil
}
