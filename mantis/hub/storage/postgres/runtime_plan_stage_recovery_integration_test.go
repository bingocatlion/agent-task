// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile"
	"mantis.local/mantis/openspecfile/codec"
)

func verifyPostgresStageCommitRecovery(t *testing.T, writer, peer *Schema, project storage.ProjectKey, owner string) {
	t.Helper()
	ctx := t.Context()
	keyFile := filepath.Join(t.TempDir(), "fixture-keys.json")
	if err := os.WriteFile(keyFile, []byte(`{"active":"stage-fixture","keys":{"stage-fixture":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}`), 0600); err != nil {
		t.Fatal(err)
	}
	keys, err := storage.LoadContentKeys(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	resolveKeys := func() (*storage.ContentKeyring, error) { return keys, nil }
	writer.contentKeys, peer.contentKeys = resolveKeys, resolveKeys
	const checklist = "- [ ] 1.1 Verify the original PostgreSQL stage\n"
	proof := storage.PlanStageFileProof{SHA256: credentialDigest(checklist), Size: len(checklist)}
	const change = "plan-commit-loss"
	stage, err := writer.StartRuntimePlanStage(ctx, project, owner, storage.PlanStageInput{
		Bundle: storage.PlanBundleInput{Project: project.Project, Change: change}, RequestID: "start-stage",
		FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof},
	})
	if err != nil {
		t.Fatal(err)
	}
	ref := storage.PlanStageRef{Project: project.Project, Change: change, StageID: stage.StageID}
	wantFault := func(err error, code string) {
		t.Helper()
		var fault *storage.TaskClaimError
		if !errors.As(err, &fault) || fault.Code != code {
			t.Fatalf("expected %s, got %v", code, err)
		}
	}
	fileCount := func(want int) {
		t.Helper()
		var count int
		err := peer.pool.QueryRow(ctx, `SELECT count(*) FROM mantis.plan_stage_files
			WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND stage_id=$4`, project.Tenant, project.Project, ref.Change, ref.StageID).Scan(&count)
		if err != nil || count != want {
			t.Fatalf("expected %d staged rows, got %d (%v)", want, count, err)
		}
	}
	compileCount := 0
	compile := func(bundle storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compileCount++
		entries, err := openspecfile.Parse([]byte(bundle.Files["tasks.md"]), false)
		if err != nil || len(entries) != 1 || bundle.Files["tasks.md"] != checklist {
			t.Fatalf("compile received wrong content: %v", err)
		}
		entry := entries[0].Entry
		return storage.RuntimePlanImport{ProjectKey: project, Change: change, Entries: []codec.Entry{entry}},
			[]storage.ImportFile{{Path: "tasks.md", Document: "tasks", SHA256: proof.SHA256}},
			[]storage.ImportTaskDiff{{Key: entry.Key, Title: entry.Title, Action: "create"}}, nil
	}
	noPublish := runnerCommitLoss{transactionStarter: writer.pool}
	lostReply := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {}}
	wantFault(writer.putRuntimePlanStageFileOn(ctx, noPublish, project, owner, ref, "tasks.md", []byte(checklist), proof), "COMMIT_UNKNOWN")
	fileCount(0)
	if err := writer.putRuntimePlanStageFileOn(ctx, lostReply, project, owner, ref, "tasks.md", []byte(checklist), proof); err != nil {
		t.Fatalf("committed PostgreSQL stage file did not recover after reply loss: %v", err)
	}
	fileCount(1)
	t.Run("uploaded bytes can be confirmed while another transaction holds the project lock", func(t *testing.T) {
		release := holdProjectDuringLeaseReadback(t, peer, project)
		defer release()
		replayCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := writer.PutRuntimePlanStageFile(replayCtx, project, owner, ref, "tasks.md", []byte(checklist), proof); err != nil {
			t.Fatalf("committed upload waited on the project writer: %v", err)
		}
		assertPostgresReviewFault(t, writer.PutRuntimePlanStageFile(replayCtx, project, owner, ref, "tasks.md", []byte("changed"), proof), "CONFLICT")
		fileCount(1)
	})
	unconfirmed, err := writer.previewRuntimePlanStageOn(ctx, noPublish, project, owner, ref, compile)
	wantFault(err, "COMMIT_UNKNOWN")
	if unconfirmed.ImportID != "" || compileCount != 1 {
		t.Fatalf("uncertain preview exposed state or repeated compilation: id=%q compilations=%d", unconfirmed.ImportID, compileCount)
	}
	fileCount(1)
	preview, err := writer.previewRuntimePlanStageOn(ctx, lostReply, project, owner, ref, compile)
	if err != nil || preview.ImportID == "" || compileCount != 2 {
		t.Fatalf("original PostgreSQL preview reply not recovered: id=%q compilations=%d (%v)", preview.ImportID, compileCount, err)
	}
	fileCount(0)
	release := holdProjectDuringLeaseReadback(t, writer, project)
	defer release()
	replayCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	replay, err := peer.PreviewRuntimePlanStage(replayCtx, project, owner, ref, compile)
	if err != nil || !reflect.DeepEqual(preview, replay) || compileCount != 2 {
		t.Fatalf("peer replay changed the original preview: %v", err)
	}
	if err := peer.PutRuntimePlanStageFile(replayCtx, project, owner, ref, "tasks.md", []byte(checklist), proof); err != nil {
		t.Fatal(err)
	}
	fileCount(0)
	wantFault(peer.PutRuntimePlanStageFile(replayCtx, project, owner, ref, "tasks.md", []byte("changed"), proof), "CONFLICT")
	t.Log("PostgreSQL recovered the immutable upload and original staged preview after real commit reply loss")
}

func verifyPostgresInlinePreviewRecovery(t *testing.T, writer, peer *Schema, key storage.ProjectKey, owner string) {
	t.Helper()
	ctx := t.Context()
	const checklist = "- [ ] 1.1 Verify the PostgreSQL inline receipt\n"
	input := storage.PlanBundleInput{Project: key.Project, Change: "inline-commit-loss", RequestID: "original-preview",
		Files: map[string]string{"tasks.md": checklist}}
	compilations := 0
	compile := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compilations++
		if in.RequestID != "" {
			t.Fatal("request ID reached the plan compiler")
		}
		entries, err := openspecfile.Parse([]byte(in.Files["tasks.md"]), false)
		if err != nil || len(entries) != 1 {
			t.Fatalf("invalid preview fixture: %v", err)
		}
		entry := entries[0].Entry
		return storage.RuntimePlanImport{ProjectKey: key, Change: in.Change, Goal: in.Goal, Entries: []codec.Entry{entry}},
			[]storage.ImportFile{{Path: "tasks.md", Document: "tasks", SHA256: credentialDigest(checklist)}},
			[]storage.ImportTaskDiff{{Key: entry.Key, Title: entry.Title, Action: "create"}}, nil
	}
	assertFault := func(err error, code string) {
		t.Helper()
		var fault *storage.TaskClaimError
		if !errors.As(err, &fault) || fault.Code != code {
			t.Fatalf("expected %s, got %v", code, err)
		}
	}
	rolledBack, err := writer.previewRuntimePlanBundleOn(ctx, runnerCommitLoss{transactionStarter: writer.pool}, key, owner, input, compile)
	assertFault(err, "COMMIT_UNKNOWN")
	if rolledBack.ImportID != "" || compilations != 1 {
		t.Fatalf("rolled-back preview returned state or recompiled: %+v (%d)", rolledBack, compilations)
	}
	var original storage.PlanImportPreview
	peerPublish := func(preview storage.PlanImportPreview, version int64) {
		t.Helper()
		out, err := peer.ApplyRuntimePlanBundle(ctx, key, owner, storage.ApplyPlanBundleInput{
			Project: key.Project, Change: input.Change, ImportID: preview.ImportID, ManifestSHA256: preview.ManifestSHA256,
			ExpectedPlanVersion: &preview.ExpectedPlanVersion,
		}, compile)
		if err != nil || out.PlanVersion != version {
			t.Fatalf("expected peer plan %d: %+v (%v)", version, out, err)
		}
	}
	fault := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		original, err = peer.PreviewRuntimePlanBundle(ctx, key, owner, input, compile)
		if err != nil || original.ImportID == "" || original.ExpectedPlanVersion != 0 || compilations != 2 {
			t.Fatalf("peer did not read the receipt written with the preview: %+v (%v)", original, err)
		}
		peerPublish(original, 1)
		next := input
		next.RequestID, next.Goal = "", "Second version"
		later, err := peer.PreviewRuntimePlanBundle(ctx, key, owner, next, compile)
		if err != nil {
			t.Fatal(err)
		}
		peerPublish(later, 2)
	}}
	got, err := writer.previewRuntimePlanBundleOn(ctx, fault, key, owner, input, compile)
	compiled := compilations
	if err != nil || !reflect.DeepEqual(got, original) || got.ImportID == "" || got.ExpectedPlanVersion != 0 {
		t.Fatalf("live reconciliation did not return the original preview: %+v (%v)", got, err)
	}
	release := holdProjectDuringLeaseReadback(t, writer, key)
	defer release()
	replayCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	replay, err := peer.PreviewRuntimePlanBundle(replayCtx, key, owner, input, compile)
	if err != nil || !reflect.DeepEqual(replay, original) || compilations != compiled {
		t.Fatalf("peer replay changed or recompiled the version-zero preview: %+v (%v)", replay, err)
	}
	input.Goal = "Invalid reuse"
	_, err = peer.PreviewRuntimePlanBundle(replayCtx, key, owner, input, compile)
	assertFault(err, "CONFLICT")
	t.Log("PostgreSQL recovered the original keyed inline preview after two peer publications")
}

func preparePostgresFrozenPlanReplay(t *testing.T, writer, peer *Schema, project storage.ProjectKey, owner string) (func(*testing.T), string) {
	t.Helper()
	ctx := t.Context()
	keyFile := filepath.Join(t.TempDir(), "frozen-plan-keys.json")
	if err := os.WriteFile(keyFile, []byte(`{"active":"plan-fixture","keys":{"plan-fixture":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}`), 0600); err != nil {
		t.Fatal(err)
	}
	keys, err := storage.LoadContentKeys(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	resolveKeys := func() (*storage.ContentKeyring, error) { return keys, nil }
	writer.contentKeys, peer.contentKeys = resolveKeys, resolveKeys
	const checklist = "- [ ] 1.1 Replay the committed OpenSpec change\n"
	const proposal = "This file upload is pending.\n"
	proof := func(content string) storage.PlanStageFileProof {
		return storage.PlanStageFileProof{Size: len(content), SHA256: credentialDigest(content)}
	}
	manifest := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: project.Project, Change: "frozen-staged"},
		FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof(checklist), "proposal.md": proof(proposal)}, RequestID: "start-frozen-stage"}
	stage, err := writer.StartRuntimePlanStage(ctx, project, owner, manifest)
	if err != nil {
		t.Fatal(err)
	}
	ref := storage.PlanStageRef{Project: project.Project, Change: manifest.Bundle.Change, StageID: stage.StageID}
	if err := writer.PutRuntimePlanStageFile(ctx, project, owner, ref, "tasks.md", []byte(checklist), proof(checklist)); err != nil {
		t.Fatal(err)
	}
	compilations := 0
	compile := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compilations++
		entries, err := openspecfile.Parse([]byte(in.Files["tasks.md"]), false)
		if err != nil {
			return storage.RuntimePlanImport{}, nil, nil, err
		}
		entry := entries[0].Entry
		return storage.RuntimePlanImport{ProjectKey: project, Change: in.Change, Entries: []codec.Entry{entry}},
			[]storage.ImportFile{{Path: "tasks.md", Document: "tasks", SHA256: proof(checklist).SHA256}},
			[]storage.ImportTaskDiff{{Key: entry.Key, Title: entry.Title, Action: "create"}}, nil
	}
	input := storage.PlanBundleInput{Project: project.Project, Change: "frozen-published", RequestID: "frozen-preview",
		Files: map[string]string{"tasks.md": checklist}}
	preview, err := writer.PreviewRuntimePlanBundle(ctx, project, owner, input, compile)
	if err != nil {
		t.Fatal(err)
	}
	request := storage.ApplyPlanBundleInput{Project: project.Project, Change: input.Change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	published, err := writer.ApplyRuntimePlanBundle(ctx, project, owner, request, compile)
	if err != nil {
		t.Fatal(err)
	}
	return func(t *testing.T) {
		ctx := t.Context()
		replayed, err := peer.StartRuntimePlanStage(ctx, project, owner, manifest)
		if err != nil || replayed != stage {
			t.Fatalf("frozen stage receipt failed to replay: %+v %v", replayed, err)
		}
		if err := peer.PutRuntimePlanStageFile(ctx, project, owner, ref, "tasks.md", []byte(checklist), proof(checklist)); err != nil {
			t.Fatalf("frozen committed upload failed to replay: %v", err)
		}
		replayedPreview, err := peer.PreviewRuntimePlanBundle(ctx, project, owner, input, compile)
		if err != nil || !reflect.DeepEqual(replayedPreview, preview) {
			t.Fatalf("frozen preview did not return its original result: %v", err)
		}
		replayedPublication, err := peer.ApplyRuntimePlanBundle(ctx, project, owner, request, compile)
		if err != nil || !reflect.DeepEqual(replayedPublication, published) || compilations != 2 {
			t.Fatalf("frozen publication did not return its original result: %v", err)
		}

		err = peer.PutRuntimePlanStageFile(ctx, project, owner, ref, "proposal.md", []byte(proposal), proof(proposal))
		assertPostgresReviewFault(t, err, "STORAGE_FROZEN")
		err = peer.PutRuntimePlanStageFile(ctx, project, owner, ref, "tasks.md", []byte(proposal), proof(proposal))
		assertPostgresReviewFault(t, err, "CONFLICT")
		err = peer.PutRuntimePlanStageFile(ctx, project, "unrecognized-owner-token", ref, "tasks.md", []byte(checklist), proof(checklist))
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		newRequest := manifest
		newRequest.RequestID = "new-stage"
		_, err = peer.StartRuntimePlanStage(ctx, project, owner, newRequest)
		assertPostgresReviewFault(t, err, "STORAGE_FROZEN")
	}, keyFile
}
