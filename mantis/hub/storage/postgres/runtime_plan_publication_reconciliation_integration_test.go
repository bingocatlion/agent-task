//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile/codec"
)

func verifyPostgresPublicationRecovery(t *testing.T, writer, peer *Schema, key storage.ProjectKey, owner string) {
	// given
	t.Helper()
	ctx := t.Context()
	const change = "publication-commit-loss"
	const checklist = "- [ ] 1.1 Keep the original PostgreSQL task ID\n"
	input := storage.PlanBundleInput{Project: key.Project, Change: change, Files: map[string]string{
		"tasks.md": checklist, "design.md": "First design.\n",
	}}
	compilations := 0
	compile := func(bundle storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compilations++
		parsed, err := codec.Parse([]byte(bundle.Files["tasks.md"]), false)
		if err != nil || len(parsed) != 1 {
			t.Fatalf("invalid publication fixture: %v", err)
		}
		task := parsed[0].Entry
		files := make([]storage.ImportFile, 0, 2)
		for _, name := range []string{"tasks.md", "design.md"} {
			files = append(files, storage.ImportFile{Path: name, Document: name, SHA256: credentialDigest(bundle.Files[name])})
		}
		return storage.RuntimePlanImport{ProjectKey: key, Change: change, Entries: []codec.Entry{task}}, files,
			[]storage.ImportTaskDiff{{Key: task.Key, Line: parsed[0].Line, Title: task.Title, Action: "create"}}, nil
	}
	prepare := func(bundle storage.PlanBundleInput) storage.ApplyPlanBundleInput {
		t.Helper()
		preview, err := peer.PreviewRuntimePlanBundle(ctx, key, owner, bundle, compile)
		if err != nil {
			t.Fatal(err)
		}
		return storage.ApplyPlanBundleInput{Project: key.Project, Change: change, ImportID: preview.ImportID,
			ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	}
	request := prepare(input)
	unknown := runnerCommitLoss{transactionStarter: writer.pool}
	rejected, err := writer.applyRuntimePlanBundleOn(ctx, unknown, key, owner, request, compile)
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != "COMMIT_UNKNOWN" || rejected.ImportID != "" || compilations != 2 {
		t.Fatalf("failed commit exposed a result or recompiled: %+v (%d compilations, %v)", rejected, compilations, err)
	}
	eventsBefore := 0
	if err := peer.pool.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events
		WHERE tenant_id=$1 AND project_id=$2 AND kind='plan_imported'`, key.Tenant, key.Project).Scan(&eventsBefore); err != nil {
		t.Fatal(err)
	}
	var original, newer storage.RuntimePlanPublication
	var atRecovery int
	var projectWriter pgx.Tx
	committed := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		var err error
		original, err = peer.ApplyRuntimePlanBundle(ctx, key, owner, request, compile)
		if err != nil || original.PlanVersion != 1 || compilations != 3 {
			t.Fatalf("peer could not read the first committed response: %+v (%d compilations, %v)", original, compilations, err)
		}
		input.Files["design.md"] = "Second design.\n"
		newer, err = peer.ApplyRuntimePlanBundle(ctx, key, owner, prepare(input), compile)
		if err != nil || newer.PlanVersion != 2 || len(newer.Tasks) != 1 || newer.Tasks[0].ID != original.Tasks[0].ID {
			t.Fatalf("peer publication changed the task identity: %+v (%v)", newer, err)
		}
		atRecovery = compilations
		projectWriter, err = peer.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer cancel()
			_ = projectWriter.Rollback(rollbackCtx)
		})
		if _, _, err := lockTaskProject(ctx, projectWriter, key); err != nil {
			t.Fatal(err)
		}
	}}

	// when
	readbackCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	recovered, err := writer.applyRuntimePlanBundleOn(readbackCtx, committed, key, owner, request, compile)

	// then
	if err != nil || !reflect.DeepEqual(recovered, original) || compilations != atRecovery {
		t.Fatalf("lost publication reply did not recover the original result while the peer held the project write lock: %+v (%d compilations, %v)", recovered, compilations, err)
	}
	replayCtx, cancelReplay := context.WithTimeout(ctx, time.Second)
	defer cancelReplay()
	replayed, err := writer.ApplyRuntimePlanBundle(replayCtx, key, owner, request, compile)
	if err != nil || !reflect.DeepEqual(replayed, original) || compilations != atRecovery {
		t.Fatalf("explicit publication replay waited on the project writer or rebuilt the plan: %+v (%v)", replayed, err)
	}
	changed := request
	changed.ManifestSHA256 = credentialDigest("different manifest")
	_, err = writer.ApplyRuntimePlanBundle(replayCtx, key, owner, changed, compile)
	if !storage.IsReceiptParameterConflict(err) {
		t.Fatalf("changed publication replay was not classified as a receipt conflict: %v", err)
	}
	if err := projectWriter.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var eventCount, documentVersion int
	err = peer.pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2 AND kind='plan_imported'),
		(SELECT max(version) FROM mantis.plan_documents WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND name='design.md')`,
		key.Tenant, key.Project, change).Scan(&eventCount, &documentVersion)
	if err != nil || documentVersion != 2 || eventCount != eventsBefore+2 {
		t.Fatalf("expected document version 2 and two publication events: %d, %d additional events (%v)", documentVersion, eventCount-eventsBefore, err)
	}
	t.Log("PostgreSQL recovered the original plan publication while the peer held the project write lock after publishing the second version")

	input.Files["design.md"] = "Third design.\n"
	third := prepare(input)
	grant := func(isOwner bool) {
		t.Helper()
		if _, err := peer.pool.Exec(ctx, `UPDATE mantis.project_grants SET is_owner=$3
			WHERE tenant_id=$1 AND project_id=$2 AND agent_id='owner'`, key.Tenant, key.Project, isOwner); err != nil {
			t.Fatal(err)
		}
	}
	defer grant(true)
	revoked := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() { grant(false) }}
	denied, err := writer.applyRuntimePlanBundleOn(ctx, revoked, key, owner, third, compile)
	if !errors.As(err, &fault) || fault.Code != "FORBIDDEN" || denied.ImportID != "" {
		t.Fatalf("former Owner received a publication response after revocation: %+v (%v)", denied, err)
	}
	grant(true)
	authorized, err := peer.ApplyRuntimePlanBundle(ctx, key, owner, third, compile)
	if err != nil || authorized.PlanVersion != 3 || authorized.ImportID != third.ImportID {
		t.Fatalf("authorized peer could not read the already committed third version: %+v (%v)", authorized, err)
	}
	t.Log("PostgreSQL recovery rechecked Owner permission after commit reply loss")
}
