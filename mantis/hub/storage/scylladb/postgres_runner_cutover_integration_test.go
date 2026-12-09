//go:build postgres_integration && scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaPostgresTransfersRunnerHistory(t *testing.T) {
	ctx := t.Context()
	backend, source, peer := liveRuntimeStores(t)
	const dsn = "MANTIS_POSTGRES_SCYLLA_RUNNER_TEST_DSN"
	const instance = "scylla-runner-cutover"
	query, target := postgresStageFixture(t, dsn, instance)
	key, neighbour := setupRuntimeFixture(t, source)
	binding, input := createScyllaRunnerPolicyFixture(t, source, key)
	bindingCommand := binding
	bindingCommand.ID, bindingCommand.Version, bindingCommand.RequestID = "", 0, "scylla-runner-settings"
	if original, err := source.PutRunnerBinding(ctx, key, testOwnerBearer, bindingCommand); err != nil || original != binding {
		t.Fatalf("save original binding receipt: %+v, %v", original, err)
	}
	policyCommand := input
	policyCommand.RequestID = "scylla-runner-policy"
	originalPolicy, err := source.PutRunnerAutoPolicy(ctx, key, testOwnerBearer, policyCommand)
	if err != nil {
		t.Fatal(err)
	}

	failedTask := createLeaseTask(t, source, key)
	failedRequest := runnerCutoverReservation(key, failedTask.ID, "failed-run", testAgentBearer, binding)
	failedRef := storage.RunnerDispatchRef{ProjectKey: key, RequestID: failedRequest.RequestID}
	original, err := source.ReserveRunnerDispatch(ctx, failedRequest)
	if err != nil || original == nil || !original.Start {
		t.Fatalf("reserve manual Runner attempt: %+v, %v", original, err)
	}
	failed := observeCutoverRun(t, peer, binding.BaseURL, failedRef,
		storage.RunnerObservation{RunID: "failed-platform-run", Status: "failed", Evidence: "original failure evidence"})
	failedAccess := storage.TaskAccess{ProjectKey: key, TaskID: failedTask.ID, Credential: testOwnerBearer}
	blocked, err := source.ReadRuntimeTask(ctx, failedAccess)
	if err != nil || blocked.Status != "blocked" || !blocked.RunnerRetry {
		t.Fatalf("source failed task is missing its retry guard: %+v, %v", blocked, err)
	}
	rename := "Title after the failed run"
	renamed, err := source.UpdateRuntimeTask(ctx, storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess: failedAccess, ExpectedVersion: blocked.Version}, Title: &rename})
	if err != nil {
		t.Fatal(err)
	}

	automaticRows, err := source.CreateRuntimeTasks(ctx, taskBatch(key, testOwnerBearer, "automatic-task"))
	if err != nil || len(automaticRows) != 1 {
		t.Fatalf("create automatic Runner task: %+v, %v", automaticRows, err)
	}
	automaticTask := automaticRows[0]
	job, err := source.AutomaticRunnerWork(ctx, key.Tenant, binding.BaseURL, "")
	if err != nil || len(job) != 1 {
		t.Fatalf("discover automatic Runner work: %+v, %v", job, err)
	}
	automaticRef, err := peer.ReserveAutomaticRunnerDispatch(ctx, job[0])
	if err != nil || automaticRef.RequestID == "" {
		t.Fatalf("reserve automatic Runner attempt: %+v, %v", automaticRef, err)
	}
	succeeded := observeCutoverRun(t, source, binding.BaseURL, automaticRef,
		storage.RunnerObservation{RunID: "automatic-platform-run", Status: "succeeded", Evidence: "original automatic evidence"})
	if succeeded.TaskID != automaticTask.ID || !succeeded.Automatic {
		t.Fatalf("unexpected automatic Runner origin: %+v", succeeded)
	}
	changed := binding
	changed.ID, changed.Version, changed.RunnerID = "", 0, "replacement-runner"
	current, err := peer.PutRunnerBinding(ctx, key, testOwnerBearer, changed)
	if err != nil || current.ID != binding.ID || current.Version != binding.Version+1 {
		t.Fatalf("update source binding: %+v, %v", current, err)
	}
	if _, err := source.CreateRuntimeTasks(ctx, taskBatch(key, testOwnerBearer, "waiting-automatic-task")); err != nil {
		t.Fatal(err)
	}
	second := storage.RuntimeAgentDraft{ProjectKey: neighbour, OwnerCredential: testOwnerBearer, Credential: "isolated-cutover-agent",
		ID: "isolated-agent", Name: "Isolated Worker", Scope: "write"}
	if _, _, err := source.CreateRuntimeAgent(ctx, second); err != nil {
		t.Fatal(err)
	}
	changed.Project = neighbour.Project
	other, err := source.PutRunnerBinding(ctx, neighbour, testOwnerBearer, changed)
	if err != nil {
		t.Fatal(err)
	}
	unsettledTask := createLeaseTask(t, source, neighbour)
	pendingInput := runnerCutoverReservation(neighbour, unsettledTask.ID, "unsettled-run", second.Credential, other)
	pendingRef := storage.RunnerDispatchRef{ProjectKey: neighbour, RequestID: pendingInput.RequestID}
	if pending, err := source.ReserveRunnerDispatch(ctx, pendingInput); err != nil || pending == nil {
		t.Fatalf("reserve unsettled Runner attempt: %+v, %v", pending, err)
	}
	assertUnsettled := func(operation string) {
		t.Helper()
		freeze, image := exportRunnerCutoverFixture(t, source, key.Tenant, operation)
		if image.Unmapped[storage.RuntimeArchiveUnsettledRunner] != 1 || len(image.Runner.Dispatches) != 2 {
			t.Fatalf("unsettled work was projected as settled history: %+v", image.Unmapped)
		}
		if _, err := target.StageScyllaCutover(ctx, freeze.ID, image); err == nil || !strings.Contains(err.Error(), "settle Runner executions") {
			t.Fatalf("PostgreSQL did not report the unsettled Runner barrier: %v", err)
		}
		var tenantCount int
		if err := query.QueryRow(ctx, "SELECT count(*) FROM mantis.tenants").Scan(&tenantCount); err != nil || tenantCount != 0 {
			t.Fatalf("rejected cutover left a target tenant: %d, %v", tenantCount, err)
		}
		if err := source.EndTenantWriteFreeze(ctx, freeze); err != nil {
			t.Fatal(err)
		}
	}
	assertUnsettled("runner-active-transfer")
	cancelCommand := storage.RunnerControlCommand{Project: pendingRef.Project, RequestID: pendingRef.RequestID,
		Action: "cancel", ControlRequestID: "original-runner-cancellation"}
	accepted, err := source.RequestRunnerCancellationWithReceipt(ctx, key.Tenant, testOwnerBearer, other.BaseURL, cancelCommand)
	if err != nil || !accepted.CancelRequested || accepted.Status != "submitting" {
		t.Fatalf("accept source cancellation: %+v, %v", accepted, err)
	}
	if err := source.RevokeRuntimeAgent(ctx, key.Tenant, testOwnerBearer, second.ID); err != nil {
		t.Fatal(err)
	}
	late := observeCutoverRun(t, peer, other.BaseURL, pendingRef,
		storage.RunnerObservation{RunID: "late-platform-run", Status: "failed", Evidence: "late Runner result"})
	if !late.ReleasePending {
		t.Fatal("late result lost the active task occupation")
	}
	assertUnsettled("runner-release-transfer")
	control := storage.RunnerControlCommand{Project: pendingRef.Project, RequestID: pendingRef.RequestID,
		Action: "release", ControlRequestID: "original-runner-release"}
	released, err := source.ApplySettledRunnerControlWithReceipt(ctx, key.Tenant, testOwnerBearer, control, late)
	if err != nil || released.ReleasePending {
		t.Fatalf("verify release before cutover: %+v, %v", released, err)
	}
	emptySelection := runnerCutoverReservation(key, "", "empty-before-cutover", testAgentBearer, current)
	emptySelection.Labels = []string{"after-runner-cutover"}
	if selected, err := source.ReserveRunnerDispatch(ctx, emptySelection); err != nil || selected != nil {
		t.Fatalf("expected an empty ScyllaDB Runner selection: %+v, %v", selected, err)
	}

	t.Setenv("MANTIS_POSTGRES_DSN", os.Getenv(dsn))
	t.Setenv("MANTIS_INSTANCE_ID", instance)
	t.Setenv("MANTIS_OWNER_TOKEN", testOwnerBearer)
	binary := buildGraphFixtureCLI(t)
	runCLI := func(args ...string) []byte {
		t.Helper()
		return runGraphBackupCLI(t, binary, backend.config, "", "", args...)
	}
	backupKey := filepath.Join(t.TempDir(), "backup-keys.json")
	if err := os.WriteFile(backupKey, []byte(`{"active":"runner-fixture","keys":{"runner-fixture":"YmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmI="}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	const operation = "runner-history-transfer"
	bundle := filepath.Join(t.TempDir(), "archive")
	runCLI("db-backup", "-driver", "scylladb", "-tenant", key.Tenant, "-operation", operation, "-backup-key-file", backupKey, "-out", bundle)
	if legacy := os.Getenv("MANTIS_SCYLLADB_LEGACY_HUB"); legacy != "" {
		cmd := exec.CommandContext(ctx, legacy, "db-scylla-inspect", "-tenant", key.Tenant, "-backup", bundle, "-backup-key-file", backupKey)
		output, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(output), "ScyllaDB tenant archive header is invalid") {
			t.Fatalf("the released Hub did not reject the packed archive format: %v\n%s", err, output)
		}
		t.Log("Released CQL 004 Hub rejected the packed archive while the compatible CLI could project it")
	}
	var inspected struct {
		Bindings   int            `json:"runner_bindings"`
		Policies   int            `json:"runner_policies"`
		Dispatches int            `json:"settled_runner_dispatches"`
		Unmapped   map[string]int `json:"unmapped"`
	}
	if err := json.Unmarshal(runCLI("db-scylla-inspect", "-tenant", key.Tenant, "-backup", bundle, "-backup-key-file", backupKey), &inspected); err != nil ||
		inspected.Bindings != 2 || inspected.Policies != 1 || inspected.Dispatches != 3 || len(inspected.Unmapped) != 0 {
		t.Fatalf("CLI preflight lost Runner counts: %+v, %v", inspected, err)
	}
	stageArgs := []string{"db-scylla-stage", "-tenant", key.Tenant, "-operation", operation, "-backup", bundle, "-backup-key-file", backupKey}
	var stage, again storage.CutoverStage
	if err := json.Unmarshal(runCLI(stageArgs...), &stage); err != nil || stage.Phase != "staged" || stage.Copied["runner_bindings"] != 2 ||
		stage.Copied["runner_auto_policies"] != 1 || stage.Copied["runner_dispatches"] != 3 || stage.Copied["runner_settings_receipts"] != 5 ||
		stage.Copied["runner_terminal_receipts"] != 3 {
		t.Fatalf("stage Runner source: %+v, %v", stage.Copied, err)
	}
	if err := json.Unmarshal(runCLI(stageArgs...), &again); err != nil || again.TargetID != stage.TargetID || !maps.Equal(again.Copied, stage.Copied) {
		t.Fatalf("repeating stage changed the original rows: %+v, %v", again.Copied, err)
	}
	freeze, err := peer.CurrentTenantWriteFreeze(ctx, key.Tenant)
	if err != nil || freeze == nil || freeze.ID != operation {
		t.Fatalf("independent source session did not see the CLI freeze: %+v, %v", freeze, err)
	}
	coords := []string{"-tenant", key.Tenant, "-operation", operation, "-generation", strconv.FormatInt(freeze.Generation, 10), "-target-id", stage.TargetID}
	runCLI(append([]string{"db-scylla-cutover", "seal"}, coords...)...)
	runCLI(append([]string{"db-scylla-cutover", "activate"}, coords...)...)

	for _, terminal := range []struct {
		ref      storage.RunnerDispatchRef
		expected storage.Dispatch
		evidence string
	}{
		{failedRef, failed, "original failure evidence"},
		{automaticRef, succeeded, "original automatic evidence"},
		{pendingRef, late, "late Runner result"},
	} {
		in := storage.RunnerObservation{RunID: terminal.expected.RunID, Status: terminal.expected.Status, Evidence: terminal.evidence}
		replay, err := target.ObserveRunnerDispatch(ctx, terminal.ref, "fixture_replay", in)
		if err != nil || !reflect.DeepEqual(replay, terminal.expected) {
			t.Fatalf("activated PostgreSQL lost the original terminal result: %+v (%v)", replay, err)
		}
		in.Evidence += " changed"
		_, err = target.ObserveRunnerDispatch(ctx, terminal.ref, "fixture_replay", in)
		assertRuntimeFault(t, err, "CONFLICT")
	}
	t.Log("ScyllaDB Runner first responses and evidence survived PostgreSQL activation for manual, automatic and released late results")

	controlReplay, found, err := target.ReadRunnerControlReceipt(ctx, key.Tenant, testOwnerBearer, control)
	if err != nil || !found {
		t.Fatalf("activated PostgreSQL did not find the source release receipt: %v", err)
	}
	assertSourceReplay(t, "original Runner release", controlReplay, released, err)
	changedControl := control
	changedControl.Action = "retry"
	_, _, err = target.ReadRunnerControlReceipt(ctx, key.Tenant, testOwnerBearer, changedControl)
	assertRuntimeFault(t, err, "CONFLICT")
	t.Log("ScyllaDB settled Runner release receipt survived PostgreSQL activation")
	cancelReplay, found, err := target.ReadRunnerControlReceipt(ctx, key.Tenant, testOwnerBearer, cancelCommand)
	if err != nil || !found {
		t.Fatalf("activated PostgreSQL did not find the source cancellation receipt: %v", err)
	}
	assertSourceReplay(t, "original Runner cancellation intent", cancelReplay, accepted, err)
	t.Log("ScyllaDB pending cancellation receipt survived PostgreSQL activation after settlement")
	prior, err := target.ReserveRunnerDispatch(ctx, failedRequest)
	if err != nil || prior == nil || prior.Start || prior.Title != original.Title || prior.Key != failed.Key || prior.RunID != failed.RunID ||
		prior.Input != original.Input || prior.InputDigest != original.InputDigest || *prior.Target != binding {
		t.Fatalf("manual replay lost its original association: %+v, %v", prior, err)
	}
	failedRequest.BindingVersion++
	_, err = target.ReserveRunnerDispatch(ctx, failedRequest)
	assertRuntimeFault(t, err, "CONFLICT")
	for _, expected := range []struct {
		task, request, run, evidence string
		automatic                    bool
	}{
		{failedTask.ID, failedRef.RequestID, failed.RunID, "original failure evidence", false},
		{automaticTask.ID, automaticRef.RequestID, succeeded.RunID, "original automatic evidence", true},
	} {
		view, err := target.ReadRunnerTaskDispatch(ctx, storage.TaskAccess{ProjectKey: key, TaskID: expected.task, Credential: testAgentBearer})
		if err != nil || view.Dispatch == nil || view.RequestID != expected.request || view.Dispatch.RunID != expected.run ||
			view.Evidence != expected.evidence || view.Dispatch.Automatic != expected.automatic ||
			view.CanResume || len(view.Targets) != 1 || view.Targets[0] != current {
			t.Fatalf("task dispatch lost evidence or current binding: %+v, %v", view, err)
		}
	}
	_, err = target.ResumeRunnerDispatch(ctx, automaticRef, testAgentBearer)
	assertRuntimeFault(t, err, "NOT_FOUND")
	if auto, err := target.ReadRunnerAutoPolicy(ctx, key, testOwnerBearer); err != nil || !auto.Enabled ||
		auto.BindingVersion != binding.Version || auto.BindingID != input.BindingID {
		t.Fatalf("target changed the pinned automatic policy: %+v, %v", auto, err)
	}
	if jobs, err := target.AutomaticRunnerWork(ctx, key.Tenant, binding.BaseURL, ""); err != nil || len(jobs) != 0 {
		t.Fatalf("superseded binding allowed scheduling after cutover: %+v, %v", jobs, err)
	}
	if _, err := target.PutRunnerAutoPolicy(ctx, key, testOwnerBearer, input); err != nil {
		t.Fatal(err)
	}
	if prior, err := target.PutRunnerBinding(ctx, key, testOwnerBearer, bindingCommand); err != nil || prior != binding {
		t.Fatalf("transferred Runner binding receipt changed: %+v, %v", prior, err)
	}
	if prior, err := target.PutRunnerAutoPolicy(ctx, key, testOwnerBearer, policyCommand); err != nil || prior != originalPolicy {
		t.Fatalf("transferred automatic policy receipt changed: %+v, %v", prior, err)
	}
	changedPolicy := policyCommand
	changedPolicy.Enabled = false
	_, err = target.PutRunnerAutoPolicy(ctx, key, testOwnerBearer, changedPolicy)
	assertRuntimeFault(t, err, "CONFLICT")
	if jobs, err := target.AutomaticRunnerWork(ctx, key.Tenant, binding.BaseURL, ""); err != nil || len(jobs) != 1 ||
		jobs[0].Target != current || jobs[0].PolicyVersion <= job[0].PolicyVersion {
		t.Fatalf("refreshed binding could not resume scheduling: %+v, %v", jobs, err)
	}
	laterBatch := taskBatch(key, testOwnerBearer, "task-after-empty-runner-cutover")
	laterBatch.Drafts[0].Labels = emptySelection.Labels
	laterTasks, err := target.CreateRuntimeTasks(ctx, laterBatch)
	if err != nil || len(laterTasks) != 1 {
		t.Fatalf("create a matching task after PostgreSQL activation: %+v, %v", laterTasks, err)
	}
	laterAccess := storage.TaskAccess{ProjectKey: key, TaskID: laterTasks[0].ID, Credential: testOwnerBearer}
	cursor := func() int64 {
		t.Helper()
		var value int64
		if err := query.QueryRow(ctx, `SELECT event_cursor FROM mantis.projects WHERE tenant_id=$1 AND id=$2`, key.Tenant, key.Project).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	beforeCursor := cursor()
	if selected, err := target.ReserveRunnerDispatch(ctx, emptySelection); err != nil || selected != nil {
		t.Fatalf("activated PostgreSQL changed the original empty selection: %+v, %v", selected, err)
	}
	changedSelection := emptySelection
	changedSelection.TaskID = laterAccess.TaskID
	_, err = target.ReserveRunnerDispatch(ctx, changedSelection)
	assertRuntimeFault(t, err, "CONFLICT")
	if task, err := target.ReadRuntimeTask(ctx, laterAccess); err != nil || task.Status != "todo" || task.Attempt != 0 ||
		task.Version != laterTasks[0].Version || cursor() != beforeCursor {
		t.Fatalf("replaying the empty selection changed the later task or project cursor: %+v, %v", task, err)
	}
	var outbox, occupancy int
	err = query.QueryRow(ctx, "SELECT (SELECT count(*) FROM mantis.runner_dispatch_outbox),(SELECT count(*) FROM mantis.task_dispatch_occupancy)").Scan(&outbox, &occupancy)
	if err != nil || outbox != 0 || occupancy != 0 {
		t.Fatalf("history created new executable work: outbox=%d occupancy=%d, %v", outbox, occupancy, err)
	}
	reopened := "todo"
	_, err = target.UpdateRuntimeTask(ctx, storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess: failedAccess, ExpectedVersion: renamed.Version}, Status: &reopened})
	assertRuntimeFault(t, err, "NOT_CLAIMABLE")
	retry := storage.RunnerControlCommand{Project: failedRef.Project, RequestID: failedRef.RequestID,
		Action: "retry", ControlRequestID: "retry-receipt-rollback"}
	countRetries := func() int {
		t.Helper()
		var count int
		if err := query.QueryRow(ctx, `SELECT count(*) FROM mantis.project_events
			WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND kind='dispatch_retry_enabled'`,
			key.Tenant, key.Project, failedTask.ID).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	beforeRetry := countRetries()
	if _, err := query.Exec(ctx, `ALTER TABLE mantis.command_receipts ADD CONSTRAINT fail_runner_control_receipt
		CHECK (request_id <> 'retry-receipt-rollback') NOT VALID`); err != nil {
		t.Fatal(err)
	}
	_, err = target.ApplySettledRunnerControlWithReceipt(ctx, key.Tenant, testOwnerBearer, retry, failed)
	var rejected *pgconn.PgError
	if !errors.As(err, &rejected) || rejected.Code != "23514" {
		t.Fatalf("expected the retry receipt constraint to reject the transaction: %v", err)
	}
	if task, err := target.ReadRuntimeTask(ctx, failedAccess); err != nil || task.Status != "blocked" || task.Version != renamed.Version || countRetries() != beforeRetry {
		t.Fatalf("a rejected receipt published a retry or its audit event: %v", err)
	}
	if _, err := query.Exec(ctx, `ALTER TABLE mantis.command_receipts DROP CONSTRAINT fail_runner_control_receipt`); err != nil {
		t.Fatal(err)
	}
	if _, err := target.ApplySettledRunnerControlWithReceipt(ctx, key.Tenant, testOwnerBearer, retry, failed); err != nil || countRetries() != beforeRetry+1 {
		t.Fatalf("retry did not commit once after the receipt constraint was removed: %v", err)
	}
	t.Log("PostgreSQL rolled back the Runner requeue and audit event after the receipt insert failed")
	if task, err := target.ReadRuntimeTask(ctx, failedAccess); err != nil || task.Status != reopened {
		t.Fatalf("verified retry failed after cutover: %+v, %v", task, err)
	}
	freshSelection := emptySelection
	freshSelection.RequestID = "fresh-after-empty-runner-cutover"
	if selected, err := target.ReserveRunnerDispatch(ctx, freshSelection); err != nil || selected == nil ||
		!selected.Start || selected.TaskID != laterAccess.TaskID {
		t.Fatalf("a fresh selection could not reserve the later task: %+v, %v", selected, err)
	}
	t.Log("ScyllaDB empty Runner selection survived PostgreSQL activation, while a fresh request reserved the later matching task")
}

func runnerCutoverReservation(key storage.ProjectKey, task, request, credential string, binding storage.DispatchBinding) storage.RunnerDispatchReservation {
	return storage.RunnerDispatchReservation{TaskClaimCommand: storage.TaskClaimCommand{ProjectKey: key, TaskID: task, RequestID: request,
		Credential: credential}, BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject,
		WorkflowID: binding.WorkflowID, BindingID: binding.ID, BindingVersion: binding.Version}
}

func observeCutoverRun(t *testing.T, store *TenantStore, base string, ref storage.RunnerDispatchRef, outcome storage.RunnerObservation) storage.Dispatch {
	t.Helper()
	work, err := store.ClaimRunnerDispatch(t.Context(), base, ref)
	if err != nil || work.ClaimID == "" {
		t.Fatalf("claim Runner result slot: %+v, %v", work, err)
	}
	result, err := store.ObserveRunnerDispatch(t.Context(), ref, work.ClaimID, outcome)
	if err != nil || result.Status != outcome.Status || result.RunID != outcome.RunID {
		t.Fatalf("submit Runner result: %+v, %v", result, err)
	}
	return result
}

func exportRunnerCutoverFixture(t *testing.T, source *TenantStore, tenant, operation string) (TenantPin, storage.RuntimeArchive) {
	t.Helper()
	freeze, err := source.BeginTenantWriteFreeze(t.Context(), tenant, operation)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := source.ExportFrozenTenantArchive(t.Context(), freeze)
	if err != nil {
		t.Fatal(err)
	}
	image, err := ProjectRuntimeArchive(t.Context(), archive)
	if err != nil {
		t.Fatal(err)
	}
	return freeze, image
}
