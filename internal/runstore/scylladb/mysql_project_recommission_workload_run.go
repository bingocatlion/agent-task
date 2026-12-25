// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"time"

	"agentflow/internal/domain"
)

// Bind the captured append to independent SERIAL reads. The ordinary command
// decoder checks the admission, claim, script and cleanup chains together.
func (target *mySQLScyllaTarget) validateRecommissionWorkloadRun(ctx context.Context, project string,
	expected MySQLScyllaRecommissionWorkload, delta scyllaRecommissionWorkloadRows, baseline *scyllaRecommissionBaseline,
) (runCommand, error) {
	var zero runCommand
	rows := delta.byTable[runCommandTable]
	if expected.Validate() != nil || project == "" || baseline == nil || !baseline.sealed || len(rows) != 1 {
		return zero, errors.New("ScyllaDB recommission requires one pinned Run and a sealed archive")
	}
	row := rows[0]
	id, err := RunIDForDispatch(project, row.text("dispatch_key"))
	if err != nil || id != expected.RunID || runIDPrefix+row.text("command_id") != id ||
		row.text("project_id") != project || row.text("fingerprint") != expected.Fingerprint {
		return zero, errors.New("ScyllaDB recommissioned Run differs from its pinned dispatch")
	}
	command, err := target.runs.readCommand(ctx, row.text("command_id"))
	if err != nil {
		return zero, err
	}
	run := command.run
	ec := run.ExecutionContext
	script, approval, err := fixedNativeWorkflowNodes(run)
	if err != nil || approval.ID != "" || len(script.ArtifactOutputs) != 0 || validateBoundedAdmission(command, ec.ExecutionRunnerID) != nil ||
		run.ID != id || command.projectID != project || command.key != row.text("dispatch_key") || command.fingerprint != expected.Fingerprint ||
		command.fixedAdmission.Queued == nil || !matchesRecommissionCommand(row, command) ||
		run.Kind != "" || run.WorkflowID == "" || run.WorkflowSnapshot.ID != run.WorkflowID || run.WorkflowSnapshot.ProjectID != project ||
		ec.RunID != id || ec.ProjectID != project || ec.ResponsibleUserID <= 0 || ec.IssueID != "" || ec.TaskID != "" ||
		ec.ParentRunID != "" || ec.ParentNodeID != "" || ec.WorkspaceRunID != "" || ec.ScheduleJobID != "" || ec.SharedScheduleID != "" ||
		run.ConcurrencyExempt || run.CancelRequested || run.PauseRequested || run.OwnerInstanceID != "" || !run.LeaseUntil.IsZero() ||
		run.ArtifactCount != 0 || len(run.Artifacts) != 0 || run.CreatedAt.IsZero() || !run.QueueEnteredAt.Equal(run.CreatedAt) ||
		!validRecommissionRunEvents(command) {
		return zero, errors.New("ScyllaDB recommissioned Run has inconsistent fixed native execution evidence")
	}
	key := recommissionCoordinate{table: runnerRegistryTable, key: reverseSourceRowDigest([]reverseSourceCell{{data: []byte(ec.ExecutionRunnerID)}})}
	archived := baseline.rows[key]
	runner, hasSession, err := readScyllaReconciliationDormantRunner(project, archived)
	sandbox := run.WorkflowSnapshot.SandboxSnapshot
	if err != nil || runner.ID != ec.ExecutionRunnerID || !hasSession ||
		!workerClaimTerminalOnline(runner) || !runner.SupportsBoundWorkspaceIdentity() || sandbox == nil ||
		!supportsFixedAdmissionSandbox(sandbox.Profile) || !runner.SupportsNativeSandbox(sandbox.Profile.Driver) {
		return zero, errors.New("ScyllaDB recommissioned Run requires its archived project Runner")
	}
	presence := archived
	if delta.runnerAfter != nil {
		presence = *delta.runnerAfter
		runner, err = target.recommissionRunnerPresence(ctx, command, archived, presence)
		if err != nil {
			return zero, err
		}
	} else if archived.text("runner_status") != domain.RunnerStatusOnline {
		return zero, errors.New("ScyllaDB recommissioned Run requires a verified heartbeat for the disconnected archived Runner")
	}
	// Confirm the restored membership and both accounts with the admission
	// reader. A completed receipt outlives the archived Runner session.
	keyspace := target.candidate.Administrator.Keyspace
	projects := ProjectsRepo{session: target.runs.session, projects: qualifiedTable(keyspace, projectTable)}
	owners := RunnersRepo{accounts: &AccountsRepo{session: target.runs.session, table: qualifiedTable(keyspace, accountsTable)}}
	reads := fixedAdmissionTargetReads{membership: projects.readMembership, accountActive: owners.runnerOwnerActive}
	if err := reads.checkProjectAndAccounts(ctx, project, ec.ResponsibleUserID, runner); err != nil {
		return zero, err
	}
	node := run.Nodes[script.ID]
	if node.Approval != nil || node.ReworkCount != 0 || node.Error != "" || node.GateResult != nil || node.Feedback != "" {
		return zero, ErrFixedNativeScriptConflict
	}
	switch run.Status {
	case "queued":
		expiry := presence.number("session_expires_ms")
		if expiry != 0 && expiry <= command.serverNow.UnixMilli() || run.AdmissionState != FixedAdmissionQueued || command.version != 2 || run.Generation != 0 || !run.WorkspaceCleanedAt.IsZero() ||
			command.workerClaim != nil || command.nativeScript != nil || command.workspaceCleanup != nil ||
			node.Status != "pending" || node.Attempt != 0 || !node.StartedAt.IsZero() || !node.FinishedAt.IsZero() || node.Output != "" ||
			len(delta.byTable[taskAuthorityTable]) != 0 || !matchesRecommissionTaskIndexes(delta, nil) {
			return zero, errors.New("ScyllaDB recommissioned queued Run already has execution evidence")
		}
	case "succeeded":
		item, err := readScyllaReconciliationRun(project, row, nil)
		if err != nil || len(item.spans) != 1 || item.approval != nil ||
			run.Generation != 1 || command.workerClaim == nil || command.workerClaim.Guard.Epoch != 1 || command.workerClaim.State != FixedWorkerClaimGranted ||
			item.script.Result.WorkerID != command.workerClaim.WorkerID || item.cleanup.RunRevision != run.Revision-1 ||
			runner.SupportsRecoverableWorkspaceCleanup() != (item.cleanup.RecoveryGeneration != 0) ||
			node.Provider != "terminal" || node.StartedAt.UnixMilli() != item.script.PreparedMS || node.FinishedAt.IsZero() {
			return zero, errors.New("ScyllaDB recommissioned Run lacks a single settled native script and cleanup")
		}
		tasks := RunnerTasksRepo{session: target.runs.session, authority: qualifiedTable(target.candidate.Administrator.Keyspace, taskAuthorityTable)}
		if err := tasks.validateRecommissionTasks(ctx, item, delta); err != nil {
			return zero, err
		}
	default:
		return zero, ErrFixedRunAdmissionConflict
	}
	return command, nil
}

func matchesRecommissionCommand(row ScyllaMySQLReverseNativeRow, command runCommand) bool {
	graph, err := encodeRunGraph(command.run)
	if err != nil || !bytes.Equal(graph, row.cell("run_payload")) {
		return false
	}
	header, err := encodeRunHeader(command.run)
	if err != nil || !bytes.Equal(header, row.cell("run_header")) || row.text("command_state") != commandActive ||
		row.number("command_version") != command.version || !bytes.Equal(row.cell("operation_id"), command.operation[:]) ||
		row.text("run_status") != command.run.Status || row.text("lease_owner") != "" || row.number("lease_until_ms") != 0 ||
		row.number("lease_generation") != int64(command.run.Generation) {
		return false
	}
	for _, field := range []string{"mysql_dispatch_origin", "project_auto_abandoned_ns", "native_approval", "native_checkpoint",
		"native_checkpoint_until_ms", "issue_deletion_id", "worker_takeover_id", "worker_surrender_id"} {
		if row.cell(field) != nil {
			return false
		}
	}
	if command.workerClaim == nil && row.cell("worker_claim_until_ms") != nil ||
		command.workerClaim != nil && row.number("worker_claim_until_ms") != command.workerClaim.DeadlineMS {
		return false
	}
	return matchesRecommissionEvidence(row.cell("fixed_admission"), command.fixedAdmission) &&
		matchesRecommissionEvidence(row.cell("worker_claim"), command.workerClaim) &&
		matchesRecommissionEvidence(row.cell("native_script"), command.nativeScript) &&
		matchesRecommissionEvidence(row.cell("native_cleanup"), command.workspaceCleanup)
}

func matchesRecommissionEvidence[T any](raw []byte, evidence *T) bool {
	if evidence == nil {
		return raw == nil
	}
	encoded, err := json.Marshal(evidence)
	return err == nil && bytes.Equal(encoded, raw)
}

// Native Run lifecycle events are part of the graph. Runner diagnostics
// have their own task-local cursors and are checked against their headers.
func validRecommissionRunEvents(command runCommand) bool {
	run, admission := command.run, command.fixedAdmission
	if admission == nil || admission.Queued == nil {
		return false
	}
	type event struct{ kind, id, node string }
	admitted := func(kind string, ticket *FixedAdmissionTicket) event {
		return event{kind, "admission:" + kind + ":" + ticket.OperationID.String(), ""}
	}
	want := []event{admitted("run.queue_ticket", admission.Queued)}
	if run.Status == "succeeded" {
		script := command.nativeScript
		if admission.Held == nil || admission.Settled == nil || script == nil || command.workspaceCleanup == nil {
			return false
		}
		want = append(want, admitted("run.admitted", admission.Held),
			event{"node.started", "node.started:" + script.TaskID, script.NodeID},
			event{"node.succeeded", "node.succeeded:" + script.TaskID, script.NodeID},
			admitted("run.admission_released", admission.Settled))
	}
	if len(run.Events) != len(want) || run.Revision != 1+len(want) {
		return false
	}
	previous := run.CreatedAt
	for i, expected := range want {
		actual := run.Events[i]
		if actual.Type != expected.kind || actual.ID != expected.id || actual.NodeID != expected.node || actual.RunID != run.ID ||
			actual.Timestamp.Before(previous) {
			return false
		}
		previous = actual.Timestamp
	}
	return previous.Equal(run.UpdatedAt)
}

func (tasks *RunnerTasksRepo) validateRecommissionTasks(ctx context.Context, item scyllaReconciliationRun, delta scyllaRecommissionWorkloadRows) error {
	var headers []ScyllaMySQLReverseNativeRow
	events := make(map[string][]ScyllaMySQLReverseNativeRow)
	for _, row := range delta.byTable[taskAuthorityTable] {
		id := row.text("task_id")
		if id != item.script.TaskID && id != item.cleanup.TaskID || len(row.cell("cursor")) != 8 {
			return ErrFixedNativeScriptConflict
		}
		if row.number("cursor") == 0 {
			headers = append(headers, row)
		} else {
			events[id] = append(events[id], row)
		}
	}
	if len(headers) != 2 {
		return errors.New("ScyllaDB recommission requires exactly the script and cleanup task headers")
	}
	states := make(map[string]scyllaTaskRow, 2)
	// Preparation, publication, claim, start and completion each write a
	// version. Lease renewals may add more before the receipt is sealed.
	for _, row := range headers {
		state, err := readScyllaReconciliationTask(row)
		if err != nil || row.cell("event_payload") != nil ||
			row.number("lease_until_ms") != 0 || state.desired != "" || state.status != domain.RunnerTaskSuccess ||
			state.attempt != 1 || state.version < 5 || state.started <= 0 || state.updated < state.completed ||
			state.run != item.run.ID || state.runner != item.script.RunnerID || states[state.id].id != "" {
			return ErrFixedNativeScriptConflict
		}
		live, err := tasks.readTask(ctx, state.id, true)
		if err != nil {
			return err
		}
		live.now = time.Time{}
		if !reflect.DeepEqual(live, state) {
			return errors.New("ScyllaDB recommissioned Runner task differs from its serial authority")
		}
		task, err := state.task()
		if err != nil || !validRecommissionTaskResult(state, task, item.cleanup.WorkspaceIdentity) {
			return ErrFixedNativeScriptConflict
		}
		if state.id == item.cleanup.TaskID && state.created != item.cleanup.PreparedMS {
			return ErrFixedAdmissionCleanupRequired
		}
		if state.id == item.script.TaskID {
			if state.created != item.script.PreparedMS || !item.spans[0].matchesTask(state) || task.Invocation == nil || !task.Invocation.RequireWorkspaceIdentity ||
				task.Outputs.WorkspaceCleanupWitness != "" || item.run.Nodes[state.node].Output != boundedNativeResult(task.Result, 8<<10) {
				return ErrFixedNativeScriptConflict
			}
		}
		if state.eventCursor > int64(len(events[state.id])/2) {
			return ErrFixedNativeScriptConflict
		}
		var ordered []domain.RunnerTaskEvent
		if state.eventCursor > 0 {
			ordered = tasks.RunnerTaskEventsAfter(state.id, 0)
		}
		if !matchesRecommissionTaskEvents(state, task, events[state.id], ordered) {
			return errors.New("ScyllaDB recommissioned Runner diagnostics differ from their task receipt")
		}
		states[state.id] = state
	}
	receipt, err := tasks.nativeWorkspaceCleanupReceipt(ctx, item.cleanup)
	if err != nil || receipt != *item.cleanup.Receipt || !matchesRecommissionTaskIndexes(delta, states) {
		return errors.New("ScyllaDB recommissioned task projections or workspace cleanup receipt differ")
	}
	return nil
}

func validRecommissionTaskResult(state scyllaTaskRow, task domain.RunnerTask, identity string) bool {
	out := task.Outputs
	if task.ExitCode == nil || *task.ExitCode != 0 || task.Error != "" || len(task.Artifacts) != 0 || out == nil ||
		out.WorkspaceIdentity != identity || len(out.Files)+len(out.TooLarge)+len(out.FileBlobs)+len(out.FileErrors)+len(out.Patches)+len(out.Recovered) != 0 {
		return false
	}
	// A native shell reports workspace detection even for an empty checkout.
	if facts := out.Facts; facts != nil && (task.Action != "" || facts.Frontend || len(facts.FrontendEvidence) > 512) {
		return false
	}
	encoded, err := encodeRunnerTaskCompletion(task.ExitCode, task.Result, task.Error, task.Artifacts, out)
	return err == nil && bytes.Equal(encoded, state.result)
}

const recommissionCleanupDiagnostic = "run sandbox and workspace removed"

// The first Runner attempt emits consecutive sequences. Its immutable positive
// events must have matching negative idempotency markers in the same partition.
// Compare by cursor because the captured full-table scan has no ordering contract.
func matchesRecommissionTaskEvents(state scyllaTaskRow, task domain.RunnerTask, rows []ScyllaMySQLReverseNativeRow,
	ordered []domain.RunnerTaskEvent,
) bool {
	if task.ID != state.id || state.attempt != 1 || state.eventCursor != int64(len(ordered)) ||
		len(rows) != 2*len(ordered) || state.version < 5+int64((len(ordered)+3)/4) {
		return false
	}
	payloads := make(map[int64][]byte, len(rows))
	for _, row := range rows {
		cursor := row.number("cursor")
		_, seen := payloads[cursor]
		if seen || row.text("task_id") != state.id || len(row.cell("cursor")) != 8 ||
			cursor == 0 || cursor < -state.eventCursor || cursor > state.eventCursor {
			return false
		}
		for i, column := range row.Columns {
			if column != `"cursor"` && column != `"task_id"` && !(cursor > 0 && column == `"event_payload"`) && row.Cells[i] != nil {
				return false
			}
		}
		payloads[cursor] = row.cell("event_payload")
	}
	var stdout []string
	for i, event := range ordered {
		seq := int64(i + 1)
		body := payloads[seq]
		decoded, err := decodeScyllaReverseTaskEvent(seq, body)
		if err != nil || decoded != event || !matchesRecommissionEvidence(body, &event) ||
			len(event.Data) > 64<<10 || event.Data == "" || i > 0 && event.Ts.Before(ordered[i-1].Ts) {
			return false
		}
		if task.Action == domain.RunnerTaskActionCleanupRun {
			if event.Type != "system" || event.Data != recommissionCleanupDiagnostic {
				return false
			}
			continue
		}
		timeline := nativeRunTimeline{task: state.id, node: state.node, attempt: state.attempt}
		if _, log := nativeRunnerLog(timeline, event); !log {
			if _, observation := nativeRunnerObservation(timeline, event); !observation {
				return false
			}
		}
		if event.Type == "stdout" {
			stdout = append(stdout, event.Data)
		}
	}
	if task.Action == domain.RunnerTaskActionCleanupRun {
		return len(ordered) == 0 && task.Result == "" || len(ordered) == 1 && task.Result == recommissionCleanupDiagnostic
	}
	output := strings.Join(stdout, "\n")
	return len(ordered) == 0 || task.Result == output || task.Result == output+"\n"
}

func matchesRecommissionTaskIndexes(delta scyllaRecommissionWorkloadRows, states map[string]scyllaTaskRow) bool {
	for _, table := range []string{taskByRunTable, taskCatalogTable} {
		rows := delta.byTable[table]
		if len(rows) != len(states) {
			return false
		}
		seen := make(map[string]bool, len(rows))
		for _, row := range rows {
			id := row.text("task_id")
			state, ok := states[id]
			if !ok || seen[id] || row.number("created_ms") != state.created ||
				table == taskByRunTable && row.text("run_id") != state.run ||
				table == taskCatalogTable && row.number("bucket") != int64(taskBucket(id)) {
				return false
			}
			seen[id] = true
		}
	}
	return true
}
