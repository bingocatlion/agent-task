// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProtectedDocuments_EncryptsLegacyAndNewRevisionsWithoutChangingAPI(t *testing.T) {
	ctx := t.Context()
	filename := filepath.Join(t.TempDir(), "hub.sqlite")
	store, err := Open(filename, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.applyMigrations(ctx, scripts[:31]); err != nil {
		t.Fatal(err)
	}
	const historical = "Unique plaintext from an old project manual."
	if _, err := store.db.ExecContext(ctx, `INSERT INTO projects(id) VALUES('demo')`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `INSERT INTO documents(project,change_key,task_id,name,version,media_type,content,author,created)
		VALUES('demo','','','manual.md',1,'text/markdown',?,'owner',10)`, []byte(historical)); err != nil {
		t.Fatal(err)
	}
	const pendingProposal = "Unpublished proposal staged before the upgrade."
	legacyBundle := PlanBundleInput{Project: "demo", Change: "historical", RepositoryID: "repo-legacy", SourceCommit: strings.Repeat("a", 40),
		Files: map[string]string{"proposal.md": pendingProposal}}
	payload, err := json.Marshal(legacyBundle)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `INSERT INTO bundle_imports(id,project,change_key,expected_version,fingerprint,payload,preview,created)
		VALUES('import-old','demo','historical',0,?,?,'{}',10)`, hash(string(payload)), string(payload)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `INSERT INTO bundle_stages(id,project,change_key,expected_version,manifest)
		VALUES('stage-old','demo','historical',0,'{}')`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `INSERT INTO bundle_stage_files(stage_id,path,content)
		VALUES('stage-old','proposal.md',?)`, []byte(pendingProposal)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{filename, filename + "-wal"} {
		image, err := os.ReadFile(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		if bytes.Contains(image, []byte(historical)) || bytes.Contains(image, []byte(pendingProposal)) {
			t.Fatal("completed migration retained fixture plaintext in the live database image or WAL")
		}
	}
	owner := Actor{Owner: true, ID: "owner"}
	entries, err := store.PlanImportHistory(ctx, owner, PlanImportHistoryInput{Project: "demo", Change: "historical"})
	if err != nil || len(entries) != 1 || entries[0].RepositoryID != legacyBundle.RepositoryID || entries[0].SourceCommit != legacyBundle.SourceCommit {
		t.Fatalf("migration removed import history metadata: %v", err)
	}
	ref := DocumentRef{DocumentScope: DocumentScope{Project: "demo"}, Name: "manual.md"}
	const latest = "Unique plaintext from the new project manual."
	updated, err := store.PutDocument(ctx, owner, DocumentInput{DocumentRef: ref, Content: base64.StdEncoding.EncodeToString([]byte(latest))})
	if err != nil || updated.Version != 2 || updated.Size != len(latest) {
		t.Fatalf("new document revision: %+v, %v", updated, err)
	}
	reader, err := Open(filename, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reader.Close(); err != nil {
			t.Error(err)
		}
	})
	for i, want := range []string{historical, latest} {
		ref.Version = i + 1
		var stored []byte
		if err := reader.db.QueryRowContext(ctx, `SELECT content FROM documents WHERE project=? AND name=? AND version=?`,
			ref.Project, ref.Name, ref.Version).Scan(&stored); err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(stored, []byte(want)) {
			t.Errorf("document version %d is still stored as plaintext", ref.Version)
		}
		got, err := reader.GetDocument(ctx, owner, ref)
		if err != nil || string(got.Content) != want || got.Size != len(want) {
			t.Fatalf("version %d could not be decoded after reopening: %v", ref.Version, err)
		}
	}
	list, err := reader.ListDocuments(ctx, owner, ref.DocumentScope)
	if err != nil || len(list) != 1 || list[0].Version != 2 || list[0].Size != len(latest) {
		t.Fatalf("the catalog must report the decoded byte count: %+v, %v", list, err)
	}
}

func TestProtectedDocuments_BackupAndKeyRotationRetainReadability(t *testing.T) {
	ctx := t.Context()
	directory := t.TempDir()
	keyFile := filepath.Join(directory, "keys.json")
	keys := map[string]string{
		"older": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32)),
		"newer": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 32)),
	}
	writeKeyring := func(active string, keys map[string]string) {
		t.Helper()
		raw, err := json.Marshal(map[string]any{"active": active, "keys": keys})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keyFile, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	open := func(path string) *Store {
		t.Helper()
		s, err := Open(path, Options{ContentKeyFile: keyFile})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		})
		return s
	}
	writeKeyring("older", keys)
	store := open(filepath.Join(directory, "hub.sqlite"))
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{Owner: true, ID: "owner"}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	ref := DocumentRef{DocumentScope: DocumentScope{Project: "demo"}, Name: "handbook.md"}
	write := func(s *Store, body string) {
		t.Helper()
		if _, err := s.PutDocument(ctx, owner, DocumentInput{DocumentRef: ref, Content: base64.StdEncoding.EncodeToString([]byte(body))}); err != nil {
			t.Fatal(err)
		}
	}
	const first, second = "First doc revision stored separately", "Newer doc revision stored separately"
	write(store, first)
	backup := filepath.Join(directory, "backup")
	manifest, err := store.Backup(ctx, backup)
	if err != nil || len(manifest.Files) != 1 {
		t.Fatalf("encrypted backup unexpectedly contains recovery keys: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(backup, snapshotDatabase))
	if err != nil || bytes.Contains(raw, []byte(first)) {
		t.Fatalf("backup retained plaintext: %v", err)
	}
	restored := filepath.Join(directory, "restore")
	if _, err := RestoreSQLiteBundle(ctx, backup, restored); err != nil {
		t.Fatal(err)
	}
	writeKeyring("newer", keys)
	path := filepath.Join(restored, snapshotDatabase)
	rotated := open(path)
	if err := rotated.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	write(rotated, second)
	for i, want := range []string{first, second} {
		versioned := ref
		versioned.Version = i + 1
		got, err := rotated.GetDocument(ctx, owner, versioned)
		if err != nil || string(got.Content) != want {
			t.Fatalf("could not read version %d with both recovery keys: %v", i+1, err)
		}
	}
	rows, err := rotated.db.QueryContext(ctx, "SELECT id FROM hub_content_keys ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	var used []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		used = append(used, id)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil || len(used) != 2 || used[0] != "newer" || used[1] != "older" {
		t.Fatalf("both active key IDs were not recorded: %v, %v", used, err)
	}
	writeKeyring("newer", map[string]string{"newer": keys["newer"]})
	withoutRecovery := open(path)
	if err := withoutRecovery.Ready(ctx); err == nil {
		t.Fatal("missing archived key allowed the restored database to serve")
	}
	if _, err := withoutRecovery.Migrate(ctx); err == nil {
		t.Fatal("startup with incomplete recovery material was accepted")
	}
	if _, err := rotated.db.ExecContext(ctx, `UPDATE documents SET content=(SELECT content FROM documents WHERE version=1)
		WHERE version=2`); err != nil {
		t.Fatal(err)
	}
	if _, err := rotated.GetDocument(ctx, owner, ref); err == nil {
		t.Fatal("an envelope copied from a different version passed authentication")
	}
}

func TestProtectedDocuments_OpenSpecStageAndPreviewDoNotRetainPlaintext(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "hub.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{Owner: true, ID: "owner"}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	const checklist = "## 1 Work\n\n- [ ] 1.1 Verify the actual import\n"
	const proposal = "An independently identifiable proposal body."
	bundle := PlanBundleInput{Project: "demo", Change: "proposal"}
	files := map[string]string{"tasks.md": checklist, "proposal.md": proposal}
	proofs := make(map[string]PlanStageFileProof, len(files))
	for path, body := range files {
		proofs[path] = PlanStageFileProof{SHA256: hash(body), Size: len(body)}
	}
	stage, err := store.StartPlanStage(ctx, owner, PlanStageInput{Bundle: bundle, FileProofs: proofs})
	if err != nil {
		t.Fatal(err)
	}
	ref := PlanStageRef{Project: bundle.Project, Change: bundle.Change, StageID: stage.StageID}
	for path, body := range files {
		input := PutPlanStageFileInput{PlanStageRef: ref, Path: path, ContentBase64: base64.StdEncoding.EncodeToString([]byte(body))}
		if _, err := store.PutPlanStageFile(ctx, owner, input); err != nil {
			t.Fatal(err)
		}
	}
	var stored []byte
	if err := store.db.QueryRowContext(ctx, `SELECT content FROM bundle_stage_files WHERE stage_id=? AND path='proposal.md'`, stage.StageID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(stored, []byte(proposal)) {
		t.Error("staged proposal body remains plaintext")
	}
	preview, err := store.PreviewPlanStage(ctx, owner, ref)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT payload FROM bundle_imports WHERE id=?`, preview.ImportID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(stored, []byte(proposal)) {
		t.Error("preview payload retains the original proposal in plaintext")
	}
	input := ApplyPlanBundleInput{Project: bundle.Project, Change: bundle.Change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	if _, err := store.ApplyPlanBundle(ctx, owner, input); err != nil {
		t.Fatal(err)
	}
	meta := DocumentRef{DocumentScope: DocumentScope{Project: bundle.Project, Change: bundle.Change}, Name: "proposal.md"}
	got, err := store.GetDocument(ctx, owner, meta)
	if err != nil || string(got.Content) != proposal {
		t.Fatalf("staged proposal did not round-trip through publication: %v", err)
	}
}
