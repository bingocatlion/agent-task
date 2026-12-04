// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSQLitePlanPublicationReplaysWhilePeerWrites(t *testing.T) {
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "plan.sqlite")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *Store {
		t.Helper()
		store, err := Open(file, Options{})
		check(err)
		t.Cleanup(func() { check(store.Close()) })
		return store
	}
	writer, peer := open(), open()
	check(writer.Init(ctx))
	_, err := peer.db.ExecContext(ctx, "PRAGMA busy_timeout=100")
	check(err)
	owner := Actor{ID: "owner", Owner: true}
	const project, change = "demo", "review-plan"
	_, err = writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	preview, err := writer.PreviewPlanBundle(ctx, owner, PlanBundleInput{
		Project: project, Change: change, Files: map[string]string{"tasks.md": "- [ ] 1.1 Verify the release\n"},
	})
	check(err)
	apply := ApplyPlanBundleInput{Project: project, Change: change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	published, err := writer.ApplyPlanBundle(ctx, owner, apply)
	check(err)
	want, err := json.Marshal(published)
	check(err)

	writing, err := writer.db.BeginTx(ctx, nil)
	check(err)
	defer func() { _ = writing.Rollback() }()
	_, err = writing.ExecContext(ctx, "UPDATE plans SET import_version=import_version+1 WHERE project=? AND change_key=?", project, change)
	check(err)
	replayCtx, cancel := context.WithTimeout(ctx, time.Second)
	replayed, err := peer.ApplyPlanBundle(replayCtx, owner, apply)
	cancel()
	check(err)
	got, err := json.Marshal(replayed)
	check(err)
	if !bytes.Equal(got, want) {
		t.Fatalf("replay changed the committed response:\nwant %s\ngot  %s", want, got)
	}
}

func TestSQLitePlanPublicationRollsBackWhenReceiptWriteFails(t *testing.T) {
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "publication.sqlite")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *Store {
		t.Helper()
		store, err := Open(file, Options{})
		check(err)
		t.Cleanup(func() { check(store.Close()) })
		return store
	}
	writer, peer := open(), open()
	check(writer.Init(ctx))
	owner := Actor{ID: "owner", Owner: true}
	const project, change = "demo", "handoff-plan"
	_, err := writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	preview, err := writer.PreviewPlanBundle(ctx, owner, PlanBundleInput{
		Project: project, Change: change, Files: map[string]string{
			"tasks.md":    "- [ ] 1.1 Verify the release\n",
			"proposal.md": "# Plan handoff\n",
		},
	})
	check(err)
	request := ApplyPlanBundleInput{Project: project, Change: change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	_, err = writer.db.ExecContext(ctx, `CREATE TRIGGER fail_publication_receipt BEFORE UPDATE OF result ON bundle_imports
		WHEN NEW.result IS NOT NULL BEGIN SELECT RAISE(ABORT, 'injected publication receipt failure'); END`)
	check(err)
	if _, err := writer.ApplyPlanBundle(ctx, owner, request); err == nil || !strings.Contains(err.Error(), "injected publication receipt failure") {
		t.Fatalf("publication did not fail at the receipt write: %v", err)
	}
	var counts [5]int
	check(peer.db.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM plans), (SELECT count(*) FROM tasks), (SELECT count(*) FROM documents),
		(SELECT count(*) FROM events), (SELECT count(*) FROM bundle_imports WHERE result IS NOT NULL)`).
		Scan(&counts[0], &counts[1], &counts[2], &counts[3], &counts[4]))
	if counts != [5]int{} {
		t.Fatalf("publication left rows after rollback: %v", counts)
	}
	_, err = writer.db.ExecContext(ctx, "DROP TRIGGER fail_publication_receipt")
	check(err)
	published, err := peer.ApplyPlanBundle(ctx, owner, request)
	check(err)
	if published.PlanVersion != 1 || len(published.Tasks) != 1 || len(published.Documents) != 2 {
		t.Fatalf("unexpected publication after retry: %+v", published)
	}
	history, err := writer.PlanImportHistory(ctx, owner, PlanImportHistoryInput{Project: project, Change: change})
	check(err)
	if len(history) != 1 || history[0].ImportID != preview.ImportID || history[0].PublishedVersion != 1 {
		t.Fatalf("unexpected publication audit after retry: %+v", history)
	}
}
