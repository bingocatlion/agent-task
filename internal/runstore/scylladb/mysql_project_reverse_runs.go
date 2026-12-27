// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"
	"unicode/utf8"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

type scyllaReverseCodec struct {
	target       *mySQLScyllaTarget
	original     executionstorage.MySQLMongoProjectSnapshot
	archive      scyllaReverseArchive
	accounts     map[int64]bool
	nativeIssues *scyllaReverseNativeIssueHistory
	runs         map[string]runCommand
	runIDs       []string
	rows         []executionstorage.MySQLReverseStageRow
	projection   map[string]int
	widening     map[string]int
	widths       map[string]int
	hasRework    bool
	hasChain     bool
	checkpoints  reverseCheckpointInventory
}

func newScyllaReverseCodec(target *mySQLScyllaTarget, original executionstorage.MySQLMongoProjectSnapshot, archive scyllaReverseArchive,
	baseline []executionstorage.MySQLReverseStageRow,
) *scyllaReverseCodec {
	codec := &scyllaReverseCodec{target: target, original: original, archive: archive, accounts: make(map[int64]bool),
		runs: make(map[string]runCommand), rows: slices.Clone(baseline), projection: make(map[string]int), widening: make(map[string]int), widths: make(map[string]int), runIDs: []string{}}
	for _, account := range original.Accounts {
		codec.accounts[account.ID] = account.Exists
	}
	return codec
}

func (codec *scyllaReverseCodec) add(table string, values map[string]any) error {
	row, err := executionstorage.NewMySQLReverseStageRow(table, values)
	if err != nil {
		return err
	}
	codec.rows = append(codec.rows, row)
	return nil
}

// Report identifiers that do not fit the existing MySQL runtime schema.
// The export retains the original value and requires a target width check
// during reconciliation before using any of its typed rows for import.
func (codec *scyllaReverseCodec) requiresTextWidth(field, value string, currentWidth int) {
	width := utf8.RuneCountInString(value)
	codec.widths[field] = max(codec.widths[field], width)
	if currentWidth > 0 && width > currentWidth {
		codec.widening[field] = max(codec.widening[field], width)
	}
}

// The SQL DATETIME(6) projection is explicit in the plan. The source graph
// and native task data carry the exact original times, bound to the same digest.
func (codec *scyllaReverseCodec) date(field string, value time.Time) any {
	if value.IsZero() {
		return nil
	}
	if value.Nanosecond()%1000 != 0 {
		codec.projection[field]++
	}
	return value.UTC().Truncate(time.Microsecond)
}

func (codec *scyllaReverseCodec) collect(ctx context.Context, imported map[string]string) error {
	if err := codec.checkAnchorShapes(imported); err != nil {
		return err
	}
	checkpoints, err := codec.archive.verifyCheckpoints(codec.original.Plan.ProjectID)
	if err != nil {
		return err
	}
	codec.checkpoints = checkpoints
	if err := codec.collectRunCommands(ctx, imported); err != nil {
		return err
	}
	if err := codec.collectRunnerEvidence(ctx); err != nil {
		return err
	}
	if err := codec.collectArtifacts(ctx); err != nil {
		return err
	}
	if codec.nativeIssues != nil {
		return codec.collectNativeIssueSQLRows()
	}
	return nil
}

func (codec *scyllaReverseCodec) checkAnchorShapes(imported map[string]string) error {
	project := codec.original.Plan.ProjectID
	var baselineProject json.RawMessage
	for _, row := range codec.rows {
		if row.Table == "projects" && row.Values[slices.Index(row.Columns, "id")] == project {
			baselineProject, _ = row.Values[slices.Index(row.Columns, "payload")].(json.RawMessage)
		}
	}
	projects := codec.archive.byTable[projectTable]
	if len(projects) != 1 || projects[0].text("project_id") != project || !sameMySQLScyllaJSON(projects[0].cell("settings"), baselineProject) {
		return errors.New("ScyllaDB reverse history cannot prove the project settings from the original MySQL payload")
	}
	for _, field := range []string{"worker_claim_guard", "join_requests", "credential_metadata", "credential_values", "repositories", "repository_transfer"} {
		if len(projects[0].cell(field)) != 0 {
			return fmt.Errorf("ScyllaDB reverse history has unsupported or unsettled project field %s", field)
		}
	}
	for _, account := range codec.archive.byTable[accountsTable] {
		if !codec.accounts[account.number("account_id")] || account.text("account_state") != accountActive {
			return errors.New("ScyllaDB reverse history has an account outside the original binding")
		}
	}
	var accounts int
	for _, active := range codec.accounts {
		if active {
			accounts++
		}
	}
	aliases := make(map[string]bool)
	for _, dispatch := range codec.original.Dispatches {
		if dispatch.RunID != "" {
			aliases[dispatch.RunID] = true
		}
	}
	counts := codec.original.Plan.Counts
	issues := 0
	if codec.original.IssueID != "" {
		issues++
	}
	if codec.archive.issueDispatch {
		for _, root := range codec.original.Roots {
			if root.Root == nil {
				return errors.New("ScyllaDB reverse history has an incomplete original Run roster")
			}
			aliases[root.Root.Run.ID] = true
		}
		for _, anchor := range codec.original.IssueDispatchAnchors {
			if anchor.Exists {
				issues++
			}
		}
		if err := codec.checkOriginalIssueDispatch(); err != nil {
			return err
		}
	}
	shapes := map[string]int{
		accountsTable: accounts, workflowTable: counts.WorkflowIDs + counts.WorkflowRevisions, issueContentTable: issues,
		mySQLStageClaimTable: 1, mySQLRunPublicationTable: 1, mySQLRunAliasTable: len(aliases),
		mySQLStageRowsTable: len(codec.original.ProofRows) + counts.Logs + counts.Telemetry,
	}
	if codec.nativeIssues != nil {
		delete(shapes, issueContentTable) // Native partition children were checked against every exact receipt.
	}
	for table, want := range shapes {
		if len(codec.archive.byTable[table]) != want {
			return fmt.Errorf("ScyllaDB reverse history has detached or missing original records in %s", table)
		}
	}
	if len(codec.archive.byTable[runCommandTable]) < len(imported) || len(codec.archive.byTable[taskActiveTable]) != 0 || len(codec.archive.byTable[taskQueueTable]) != 0 {
		return errors.New("ScyllaDB reverse history requires Runner task work and indexes to be fully settled")
	}
	return nil
}

func (codec *scyllaReverseCodec) collectRunCommands(ctx context.Context, imported map[string]string) error {
	project := codec.original.Plan.ProjectID
	indexes := reverseRunIndexes{rows: make(map[runIndexCandidate]bool), buckets: make(map[runIndexPartition]bool)}
	for _, row := range codec.archive.byTable[runCommandTable] {
		address := row.text("command_id")
		command, err := codec.target.runs.readCommand(ctx, address)
		if err != nil {
			return err
		}
		digest, historical := imported[address]
		if !codec.validOriginalOrNativeCoordinates(project, address, command, digest, historical) {
			return errors.New("ScyllaDB reverse history encountered a dispatch outside its exact project coordinates")
		}
		if !historical {
			if err := codec.collectNewRun(command, row); err != nil {
				return err
			}
		}
		if command.state == commandActive {
			if err := indexes.expect(command, historical); err != nil {
				return err
			}
		}
	}
	if err := indexes.verify(codec.archive); err != nil {
		return err
	}
	slices.Sort(codec.runIDs)
	return codec.checkRunTimeOrdering()
}

func (codec *scyllaReverseCodec) validOriginalOrNativeCoordinates(project, address string, command runCommand, digest string, historical bool) bool {
	if command.projectID != project {
		return false
	}
	if historical && codec.archive.issueDispatch {
		origin := command.mySQLOrigin
		if origin == nil || mySQLDispatchIdentityDigest(command) != digest {
			return false
		}
		if origin.Unkeyed {
			return command.key == "" && command.fingerprint == "" && command.state == commandActive &&
				command.run.ID == origin.OriginalRunID && address == mySQLUnkeyedRunAddress(project, origin.OriginalRunID)
		}
	}
	if receipt, found := codec.nativeIssueReceipt(command.run.ID); !historical && found {
		id, err := runIDForCommand(project, receipt.Intent.RunDispatchKey())
		return err == nil && id == runIDPrefix+address && validateScyllaReverseNativeIssueRun(receipt, command)
	}
	id, err := RunIDForDispatch(project, command.key)
	return err == nil && id == runIDPrefix+address
}

func (codec *scyllaReverseCodec) originalRoots() []executionstorage.MySQLMongoProjectRoot {
	if codec.archive.issueDispatch {
		return codec.original.Roots
	}
	return []executionstorage.MySQLMongoProjectRoot{{Root: codec.original.Root, Artifacts: codec.original.Artifacts}}
}

func (codec *scyllaReverseCodec) checkRunTimeOrdering() error {
	projected := make(map[time.Time]time.Time)
	for _, root := range codec.originalRoots() {
		if root.Root == nil {
			return errors.New("ScyllaDB reverse history has an incomplete original Run roster")
		}
		original := root.Root.Run.CreatedAt.Time.UTC()
		projected[original.Truncate(time.Microsecond)] = original
	}
	for _, command := range codec.runs {
		created := command.run.CreatedAt.UTC()
		at := created.Truncate(time.Microsecond)
		if prior, ok := projected[at]; ok && !prior.Equal(created) {
			return errors.New("ScyllaDB reverse history cannot preserve distinct native Run ordering at MySQL datetime precision")
		}
		projected[at] = created
	}
	return nil
}

func (codec *scyllaReverseCodec) collectNewRun(command runCommand, row ScyllaMySQLReverseNativeRow) error {
	run := command.run
	if command.mySQLOrigin != nil || command.state != commandActive || !validMySQLHistorySHA256(command.fingerprint) ||
		command.issueDeletionID != (gocql.UUID{}) || command.nativeCheckpoint != nil && !codec.checkpoints.runs[run.ID] || command.autoAbandonedNS != 0 {
		return errors.New("ScyllaDB reverse history has an unsupported native dispatch disposition")
	}
	if codec.checkpoints.runs[run.ID] {
		var current []byte
		if command.nativeCheckpoint != nil {
			var err error
			current, err = encodeNativeWorkspaceCheckpoint(*command.nativeCheckpoint)
			if err != nil {
				return err
			}
		}
		if !bytes.Equal(current, row.cell("native_checkpoint")) {
			return errScyllaReverseCheckpointHistory
		}
	}
	admission, cleanup, script := command.fixedAdmission, command.workspaceCleanup, command.nativeScript
	if !domain.TerminalRunStatus(run.Status) || admission == nil || admission.Auto != nil || admission.Settled == nil ||
		admission.Settled.State != FixedAdmissionReleased || run.AdmissionState != FixedAdmissionReleased ||
		script == nil || script.Result == nil || script.Result.RunnerLeaseExpired || run.OwnerInstanceID != "" || !run.LeaseUntil.IsZero() ||
		run.CancelRequested || run.PauseRequested || run.HasActiveNode() {
		return errors.New("ScyllaDB reverse history requires terminal Runs with released admission")
	}
	if cleanup == nil {
		if err := checkScyllaReverseCancellation(run, row); err != nil {
			return err
		}
	} else if cleanup.Receipt == nil || run.WorkspaceCleanedAt.IsZero() || script.Result.RunnerAttempt == 0 {
		return errors.New("ScyllaDB reverse history requires proved Runner cleanup after a Runner attempt")
	}
	scope := run.ExecutionContext
	receipt, nativeIssue := codec.nativeIssueReceipt(run.ID)
	if nativeIssue && !validateScyllaReverseNativeIssueRun(receipt, command) {
		return errors.New("ScyllaDB reverse history cannot bind a settled native Run to its Issue receipt")
	}
	if scope.RunID != run.ID || scope.ExecutionMode != domain.ExecutionModeRunner || !scope.ExecutionPinned ||
		scope.ExecutionRunnerID != admission.RunnerID || scope.ParentRunID != "" || scope.ParentNodeID != "" || scope.WorkspaceRunID != "" ||
		!nativeIssue && (scope.TaskID != "" || scope.IssueID != "" && scope.IssueID != codec.original.IssueID) || !codec.accounts[scope.ResponsibleUserID] ||
		run.IsWorkspace() || run.UsesConversationWorkspace() || run.WorkspaceHost != "" || run.WorkspaceRoot != "" || run.WorkspaceEditorID != 0 ||
		!run.WorkspaceEditUntil.IsZero() || !run.WorkspaceCleanupNotBefore.IsZero() || run.SandboxID != "" || len(run.RepositoryContexts()) != 0 ||
		run.Timing != nil || run.ArtifactCount != len(run.Artifacts) || run.CreatedAt.IsZero() || run.UpdatedAt.Before(run.CreatedAt) || run.ToolCalls < 0 {
		return errors.New("ScyllaDB reverse history has a Run outside the original account, issue, Runner or workspace scope")
	}
	if err := codec.checkWorkflow(run); err != nil {
		return err
	}
	if err := checkScyllaReverseRework(command, row.cell("native_script"), codec.checkpoints); err != nil {
		return err
	}
	if err := checkScyllaReverseChain(command, row.cell("native_script")); err != nil {
		return err
	}
	codec.hasRework = codec.hasRework || len(script.Reworks) != 0
	codec.hasChain = codec.hasChain || isChainTask(script.TaskID)
	graph, err := encodeRunGraph(run)
	if err != nil || !bytes.Equal(graph, row.cell("run_payload")) {
		return errors.New("ScyllaDB reverse history cannot account for all native Run graph fields")
	}
	header, err := encodeRunHeader(run)
	if err != nil || !bytes.Equal(header, row.cell("run_header")) {
		return errors.New("ScyllaDB reverse history cannot account for the native Run header")
	}
	bucket := runstore.PlatformAdmissionBucketKey
	if run.ConcurrencyExempt {
		bucket = runstore.RunnerAdmissionBucketKey(scope.ExecutionRunnerID)
	}
	// The live Scylla reader exposes one cursor for both event categories
	// across all script attempts. No row fills a sparse position.
	_, cursor, err := scyllaReverseScriptSpans(*script)
	if err != nil {
		return err
	}
	if err := codec.addRunRow(run, graph, bucket, "", cursor, cursor); err != nil {
		return err
	}
	// Scylla derives a native fixed dispatch's identity from its address
	// and uses the immutable first Run creation instant for its time index.
	if !nativeIssue {
		if err := codec.add("run_dispatch_keys", map[string]any{"project_id": command.projectID, "dispatch_key": command.key,
			"run_id": run.ID, "fingerprint": command.fingerprint, "created_at": codec.date("run_dispatch_keys.created_at", run.CreatedAt)}); err != nil {
			return err
		}
		codec.requiresTextWidth("run_dispatch_keys.run_id", run.ID, 64)
		codec.requiresTextWidth("run_dispatch_keys.project_id", command.projectID, 64)
		codec.requiresTextWidth("run_dispatch_keys.dispatch_key", command.key, 128)
		codec.requiresTextWidth("run_dispatch_keys.fingerprint", command.fingerprint, 64)
	}
	if err := codec.addRunGraphChildren(run); err != nil {
		return err
	}
	for _, table := range []string{"run_nodes", "run_events"} {
		codec.requiresTextWidth(table+".run_id", run.ID, 64)
	}
	codec.requiresTextWidth("runs.id", run.ID, 64)
	codec.requiresTextWidth("runs.quota_project_id", scope.ProjectID, 64)
	codec.requiresTextWidth("runs.workflow_id", run.WorkflowID, 64)
	codec.requiresTextWidth("runs.quota_bucket", bucket, 128)
	codec.runs[run.ID] = command
	codec.runIDs = append(codec.runIDs, run.ID)
	return nil
}

func (codec *scyllaReverseCodec) addRunRow(run domain.Run, graph []byte, bucket, parent string, telemetry, logs int64) error {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(graph, &payload); err != nil {
		return err
	}
	jsonField := func(name string) any {
		if value, ok := payload[name]; ok {
			return value
		}
		return nil
	}
	return codec.add("runs", map[string]any{
		"id": run.ID, "kind": run.Kind, "workflow_id": run.WorkflowID, "status": run.Status,
		"quota_bucket": bucket, "quota_project_id": run.ExecutionContext.ProjectID, "quota_parent_run_id": parent, "quota_exempt": run.ConcurrencyExempt,
		"admission_state": run.AdmissionState, "queue_entered_at": codec.date("runs.queue_entered_at", run.QueueEnteredAt),
		"revision": int64(run.Revision), "input": run.Input, "human_context": run.HumanContext,
		"cancel_requested": run.CancelRequested, "pause_requested": run.PauseRequested, "sandbox_id": run.SandboxID,
		"repositories": jsonField("repositories"), "repository": jsonField("repository"), "snapshot": jsonField("workflowSnapshot"),
		"execution_context": jsonField("executionContext"), "usage_json": jsonField("usage"), "tool_calls": int64(run.ToolCalls),
		"telemetry_sequence": telemetry, "log_sequence": logs, "owner_instance_id": run.OwnerInstanceID, "lease_until": nil,
		"execution_generation": int64(run.Generation), "workspace_host": run.WorkspaceHost, "workspace_root": run.WorkspaceRoot,
		"workspace_editor_id": run.WorkspaceEditorID, "workspace_edit_until": nil,
		"workspace_cleaned_at": codec.date("runs.workspace_cleaned_at", run.WorkspaceCleanedAt), "workspace_cleanup_not_before": nil,
		"created_at": codec.date("runs.created_at", run.CreatedAt), "updated_at": codec.date("runs.updated_at", run.UpdatedAt),
	})
}

func (codec *scyllaReverseCodec) checkWorkflow(run domain.Run) error {
	for _, workflow := range codec.original.Workflows {
		if workflow.Evidence.ID != run.WorkflowID || run.WorkflowSnapshot.ID != run.WorkflowID {
			continue
		}
		versions := [][]byte{workflow.Head}
		for _, revision := range workflow.Revisions {
			versions = append(versions, revision.Definition)
		}
		for _, raw := range versions {
			var candidate domain.WorkflowDefinition
			if json.Unmarshal(raw, &candidate) == nil && reflect.DeepEqual(candidate, run.WorkflowSnapshot) {
				return nil
			}
		}
	}
	return errors.New("ScyllaDB reverse history could not bind a new Run to an exact original MySQL workflow revision")
}

func (codec *scyllaReverseCodec) addRunGraphChildren(run domain.Run) error {
	return codec.addRunGraphTimeline(run, false)
}

func (codec *scyllaReverseCodec) addRunGraphTimeline(run domain.Run, family bool) error {
	for id, node := range run.Nodes {
		if node == nil || node.NodeID != id || node.Attempt < 0 || node.ChildRunID != "" && !family ||
			node.Status == "running" || node.Status == "waiting_approval" || node.Status == "pending_input" {
			return errors.New("ScyllaDB reverse history found an unsettled or detached node")
		}
		if node.Approval != nil && (family && node.Approval.UserID <= 0 || !family && !codec.accounts[node.Approval.UserID] ||
			node.Approval.Attempt != node.Attempt || node.Approval.ReworkCount != node.ReworkCount) {
			return errors.New("ScyllaDB reverse history found an approval outside its native actor or attempt")
		}
		codec.requiresTextWidth("run_nodes.node_id", id, 64)
		payload, err := json.Marshal(node)
		if err != nil {
			return err
		}
		if err := codec.add("run_nodes", map[string]any{"run_id": run.ID, "node_id": id, "status": node.Status,
			"attempt": int64(node.Attempt), "payload": json.RawMessage(payload)}); err != nil {
			return err
		}
	}
	for i, event := range run.Events {
		if event.ID == "" || event.RunID != run.ID || event.NodeID != "" && run.Nodes[event.NodeID] == nil || event.Type == "" || event.Timestamp.IsZero() {
			return errors.New("ScyllaDB reverse history found a detached native audit event")
		}
		codec.requiresTextWidth("run_events.event_id", event.ID, 64)
		codec.requiresTextWidth("run_events.node_id", event.NodeID, 64)
		codec.requiresTextWidth("run_events.type", event.Type, 64)
		payload, err := json.Marshal(event)
		if err != nil {
			return err
		}
		if err := codec.add("run_events", map[string]any{"run_id": run.ID, "seq": int64(i), "event_id": event.ID,
			"node_id": event.NodeID, "type": event.Type, "message": event.Message, "payload": json.RawMessage(payload),
			"ts": codec.date("run_events.ts", event.Timestamp)}); err != nil {
			return err
		}
	}
	return nil
}
