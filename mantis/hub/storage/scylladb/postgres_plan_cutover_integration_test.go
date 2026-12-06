//go:build postgres_integration && scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/postgres"
)

// TestLiveScyllaPostgresTransfersPlanWorkspace verifies a fenced transfer across two real databases.
func TestLiveScyllaPostgresTransfersPlanWorkspace(t *testing.T) {
	_, source, _ := liveRuntimeRaceStores(t)
	key, _ := setupRuntimeFixture(t, source)
	_, keys := testGraphStorage(t)
	source.contentKeys = keys
	file := filepath.Join(t.TempDir(), "postgres-content-keys.json")
	config, err := json.Marshal(map[string]any{"active": "postgres-fixture", "keys": map[string]string{
		"postgres-fixture": base64.StdEncoding.EncodeToString([]byte(strings.Repeat("b", 32))),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, config, 0o600); err != nil {
		t.Fatal(err)
	}
	query, target := postgresStageFixtureWithOptions(t, "MANTIS_POSTGRES_SCYLLA_PLAN_TEST_DSN", postgres.Options{
		InstanceID: "scylla-plan-cutover", ContentKeyFile: file,
	})
	ctx := t.Context()
	const change = "transfer-plan-workspace"
	const tasks = "- [ ] 1.1 Keep the original task ID\r\n"
	const design = "# Preserve the draft design\n"
	const nextDesign = "# Continue work after cutover\n"
	proof := func(body string) storage.PlanStageFileProof {
		return storage.PlanStageFileProof{Size: len(body), SHA256: contentRef([]byte(body))}
	}
	input := storage.PlanStageInput{Bundle: storage.PlanBundleInput{Project: key.Project, Change: change, Files: map[string]string{}},
		RequestID: "original-stage", FileProofs: map[string]storage.PlanStageFileProof{"tasks.md": proof(tasks), "design.md": proof(design)}}
	stage, err := source.StartRuntimePlanStage(ctx, key, testOwnerBearer, input)
	if err != nil {
		t.Fatal(err)
	}
	ref := storage.PlanStageRef{Project: key.Project, Change: change, StageID: stage.StageID}
	for path, body := range map[string]string{"tasks.md": tasks, "design.md": design} {
		if err := source.PutRuntimePlanStageFile(ctx, key, testOwnerBearer, ref, path, []byte(body), proof(body)); err != nil {
			t.Fatal(err)
		}
	}
	compile := fixturePlanCompiler(t, key)
	preview, err := source.PreviewRuntimePlanStage(ctx, key, testOwnerBearer, ref, compile)
	if err != nil {
		t.Fatal(err)
	}
	inline := storage.PlanBundleInput{Project: key.Project, Change: change, RequestID: "original-inline-preview",
		Files: map[string]string{"tasks.md": tasks, "design.md": "# A separate preview retained across migration\n"}}
	original, err := source.PreviewRuntimePlanBundle(ctx, key, testOwnerBearer, inline, compile)
	if err != nil || original.ImportID == preview.ImportID || original.ExpectedPlanVersion != 0 {
		t.Fatalf("could not create the original inline preview: %+v (%v)", original, err)
	}
	apply := storage.ApplyPlanBundleInput{Project: key.Project, Change: change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	published, err := source.ApplyRuntimePlanBundle(ctx, key, testOwnerBearer, apply, compile)
	if err != nil || published.PlanVersion != 1 {
		t.Fatalf("publish live ScyllaDB fixture: %v", err)
	}
	later := input
	later.RequestID = "stage-next-version"
	later.FileProofs = map[string]storage.PlanStageFileProof{"tasks.md": proof(tasks), "design.md": proof(nextDesign)}
	latest, err := source.StartRuntimePlanStage(ctx, key, testOwnerBearer, later)
	if err != nil || latest == stage {
		t.Fatalf("could not stage the next version: %+v %v", latest, err)
	}
	nextRef := storage.PlanStageRef{Project: key.Project, Change: change, StageID: latest.StageID}
	if err := source.PutRuntimePlanStageFile(ctx, key, testOwnerBearer, nextRef, "tasks.md", []byte(tasks), proof(tasks)); err != nil {
		t.Fatal(err)
	}
	conflict := storage.PlanImportConflict{ID: "plan-conflict", Phase: "apply", SourceID: preview.ImportID, Code: "CONFLICT", Message: "The manifest fingerprint changed."}
	review := storage.ReviewPlanImportConflictInput{PlanImportHistoryInput: storage.PlanImportHistoryInput{Project: key.Project, Change: change},
		ID: conflict.ID, RequestID: "original-review"}
	if err := source.RecordRuntimePlanConflict(ctx, key, testOwnerBearer, change, conflict); err != nil {
		t.Fatal(err)
	}
	if err := source.ReviewRuntimePlanConflict(ctx, key, testOwnerBearer, review); err != nil {
		t.Fatal(err)
	}
	if err := source.RecordRuntimePlanConflict(ctx, key, testOwnerBearer, change, conflict); err != nil {
		t.Fatal(err)
	}
	const recoveryRequest = "prepare-before-native-cutover"
	initialRecovery := sourceRecoveryFixture(t, source, key, testAgentBearer, recoveryRequest)
	fence, err := source.BeginTenantWriteFreeze(ctx, key.Tenant, "native-workspace-transfer")
	if err != nil {
		t.Fatal(err)
	}
	archive, err := source.ExportFrozenTenantArchive(ctx, fence)
	if err != nil {
		t.Fatal(err)
	}
	image, err := ProjectRuntimeArchiveWithContentKeys(ctx, archive, keys)
	if err != nil || len(image.Unmapped) != 0 {
		t.Fatalf("frozen plan archive could not be projected: %v %v", image.Unmapped, err)
	}
	staged, err := target.StageScyllaCutover(ctx, fence.ID, image)
	if err != nil || staged.Copied["plan_previews"] != 2 || staged.Copied["plan_stages"] != 2 || staged.Copied["plan_stage_files"] != 1 ||
		staged.Copied["plan_import_conflicts"] != 1 || staged.Copied["plan_control_receipts"] != 4 || staged.Copied["task_recovery_preparation_receipts"] != 1 {
		t.Fatalf("unexpected PostgreSQL stage coverage: %+v %v", staged.Copied, err)
	}
	repeated, err := target.StageScyllaCutover(ctx, fence.ID, image)
	assertSourceReplay(t, "the frozen PostgreSQL stage", repeated, staged, err)
	var encrypted bool
	if err := query.QueryRow(ctx, `SELECT substring(manifest FOR 4)=decode('4d484301','hex') FROM mantis.plan_stages WHERE id=$1`, stage.StageID).Scan(&encrypted); err != nil || !encrypted {
		t.Fatalf("PostgreSQL did not reencrypt the source manifest: %v", err)
	}
	coordinates, err := target.SealableScyllaCutover(ctx, key.Tenant, fence.ID, staged.TargetID, testOwnerBearer)
	if err != nil {
		t.Fatal(err)
	}
	seal, err := source.SealTenantCutover(ctx, fence, coordinates)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := target.ActivateScyllaCutover(ctx, seal, testOwnerBearer); err != nil {
		t.Fatal(err)
	}
	prepare := storage.TaskRecoveryPreparation{TaskAccess: initialRecovery.access,
		LeaseGeneration: initialRecovery.lease.LeaseGeneration, RequestID: recoveryRequest}
	recoveredTicket, err := target.TaskLeases().PrepareResumeWithReceipt(ctx, prepare)
	if err != nil || recoveredTicket.Token != initialRecovery.ticket.Token || !recoveredTicket.ExpiresAt.Equal(initialRecovery.ticket.ExpiresAt) {
		t.Fatalf("activated PostgreSQL did not recover the original live ScyllaDB ticket: %v", err)
	}
	if _, err := target.TaskLeases().Resume(ctx, prepare.TaskAccess, recoveredTicket.Token); err != nil {
		t.Fatal(err)
	}
	_, err = target.TaskLeases().PrepareResumeWithReceipt(ctx, prepare)
	assertRuntimeFault(t, err, "LEASE_LOST")
	recovered, err := target.StartRuntimePlanStage(ctx, key, testOwnerBearer, input)
	assertSourceReplay(t, "original stage", recovered, stage, err)
	oldPreview, err := target.PreviewRuntimePlanStage(ctx, key, testOwnerBearer, ref, compile)
	assertSourceReplay(t, "original preview", oldPreview, preview, err)
	inlineReplay, err := target.PreviewRuntimePlanBundle(ctx, key, testOwnerBearer, inline, compile)
	assertSourceReplay(t, "original keyed inline preview from ScyllaDB", inlineReplay, original, err)
	t.Log("ScyllaDB transferred the original keyed inline preview to PostgreSQL after the plan advanced")
	old, err := target.ApplyRuntimePlanBundle(ctx, key, testOwnerBearer, apply, compile)
	assertSourceReplay(t, "original publication", old, published, err)
	if err := target.ReviewRuntimePlanConflict(ctx, key, testOwnerBearer, review); err != nil {
		t.Fatal(err)
	}
	pending, err := target.ListRuntimePlanConflicts(ctx, key, testOwnerBearer, change)
	if err != nil || len(pending) != 1 || pending[0].ID != conflict.ID {
		t.Fatalf("review replay altered a recurring conflict: %+v %v", pending, err)
	}
	if err := target.PutRuntimePlanStageFile(ctx, key, testOwnerBearer, nextRef, "design.md", []byte(nextDesign), proof(nextDesign)); err != nil {
		t.Fatal(err)
	}
	next, err := target.PreviewRuntimePlanStage(ctx, key, testOwnerBearer, nextRef, compile)
	if err != nil || next.ExpectedPlanVersion != 1 {
		t.Fatalf("target did not continue the partially uploaded stage: %+v, %v", next, err)
	}
	updated, err := target.ApplyRuntimePlanBundle(ctx, key, testOwnerBearer,
		storage.ApplyPlanBundleInput{Project: key.Project, Change: change, ImportID: next.ImportID, ManifestSHA256: next.ManifestSHA256,
			ExpectedPlanVersion: &next.ExpectedPlanVersion}, compile)
	if err != nil || updated.PlanVersion != 2 || len(updated.Tasks) != 1 || updated.Tasks[0].ID != published.Tasks[0].ID {
		t.Fatalf("new publication changed the stable task identity: %+v, %v", updated, err)
	}
}
