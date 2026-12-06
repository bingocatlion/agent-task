// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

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
	replay, err := peer.PreviewRuntimePlanStage(ctx, project, owner, ref, compile)
	if err != nil || !reflect.DeepEqual(preview, replay) || compileCount != 2 {
		t.Fatalf("peer replay changed the original preview: %v", err)
	}
	if err := peer.PutRuntimePlanStageFile(ctx, project, owner, ref, "tasks.md", []byte(checklist), proof); err != nil {
		t.Fatal(err)
	}
	fileCount(0)
	wantFault(peer.PutRuntimePlanStageFile(ctx, project, owner, ref, "tasks.md", []byte("changed"), proof), "CONFLICT")
	t.Log("PostgreSQL recovered the immutable upload and original staged preview after real commit reply loss")
}
