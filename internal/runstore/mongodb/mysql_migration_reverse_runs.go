// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type mongoReverseCodec struct {
	db           *mongo.Database
	original     executionstorage.MySQLMongoProjectSnapshot
	format       int
	accounts     map[int64]bool
	issues       map[string]bool
	issueHistory *mongoReverseIssueHistory
	family       *mysqlMongoNativeFamilyLineage
	history      map[string]*mongoReverseRun
	runs         []string
	dispatches   int
	rows         []executionstorage.MySQLReverseStageRow
}

type mongoReverseRun struct {
	snapshot runSnapshot
	run      domain.Run
	entries  []runEntry
	blobs    []artifactManifest
	chunks   map[bson.ObjectID][]artifactChunk
	key      string
}

func newMongoReverseCodec(db *mongo.Database, original executionstorage.MySQLMongoProjectSnapshot, format int) *mongoReverseCodec {
	accounts := make(map[int64]bool, len(original.Accounts))
	for _, original := range original.Accounts {
		accounts[original.ID] = original.Exists
	}
	issues := make(map[string]bool)
	if original.IssueID != "" {
		issues[original.IssueID] = true
	}
	for _, issue := range original.IssueDispatchAnchors {
		issues[issue.ID] = issue.Exists
	}
	for _, id := range original.FamilyIssues {
		issues[id] = true
	}
	return &mongoReverseCodec{db: db, original: original, format: format, accounts: accounts, issues: issues, history: make(map[string]*mongoReverseRun)}
}

func (codec *mongoReverseCodec) add(table string, fields map[string]any) error {
	row, err := executionstorage.NewMySQLReverseStageRowForFormat(codec.format, table, fields)
	if err == nil {
		codec.rows = append(codec.rows, row)
	}
	return err
}

func (codec *mongoReverseCodec) collect(ctx context.Context, catalogVersion int) error {
	if err := codec.checkCoverage(ctx, catalogVersion); err != nil {
		return err
	}
	if err := codec.collectRuns(ctx); err != nil {
		return err
	}
	if err := codec.collectCommands(ctx); err != nil {
		return err
	}
	if err := codec.collectRunChildren(ctx); err != nil {
		return err
	}
	for _, id := range codec.runs {
		run := codec.history[id]
		if run.key == "" && !codec.nativeFamilyChild(id) {
			return errors.New("MongoDB reverse export has a new Run without an exact native dispatch key")
		}
		if err := codec.collectRunTimeline(run); err != nil {
			return err
		}
	}
	if codec.issueHistory != nil {
		return codec.collectNativeIssueRunnerRevocations(ctx)
	}
	return nil
}

func (codec *mongoReverseCodec) checkCoverage(ctx context.Context, catalogVersion int) error {
	known, err := mysqlMongoCatalogCollections(catalogVersion)
	if err != nil {
		return err
	}
	protected := mysqlMongoNativeProofCollections(codec.original.Plan.Version)
	for _, collection := range slices.Sorted(maps.Keys(known)) {
		if codec.format == executionstorage.MongoMySQLReverseOriginalDeliveryFormat && collection == repositoryEntries {
			// The inverse source transaction already matched the entire
			// repository collection to the forward BSON authorization.
			continue
		}
		if codec.issueHistory != nil && (collection == issueDispatchReceipts || collection == runnerRegistryEntries) {
			continue
		}
		if codec.family != nil && (collection == runChildren || collection == runnerRegistryEntries) {
			continue
		}
		if collection == schemaHistory || collection == admissionGates || collection != issueDispatchReceipts && slices.Contains(protected, collection) {
			continue
		}
		if err := codec.db.Collection(collection).FindOne(ctx, bson.D{},
			options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err(); err == nil {
			return fmt.Errorf("MongoDB reverse export has unsupported records in %s", collection)
		} else if !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
	}
	// Mongo's gate counter serializes updates within this store. The MySQL
	// runtime creates its own row locks and has no corresponding historical epoch.
	return walkMongoReverseDocuments(ctx, codec.db, admissionGates, bson.D{}, func(raw bson.Raw) error {
		if err := requireMongoReverseFields(raw, "admission gate", "_id", "version"); err != nil {
			return err
		}
		bucket, _ := raw.Lookup("_id").StringValueOK()
		version, ok := raw.Lookup("version").AsInt64OK()
		if !ok || version <= 0 || (bucket != runstore.PlatformAdmissionBucketKey && !strings.HasPrefix(bucket, "runner:")) {
			return errors.New("MongoDB reverse export has an unsupported admission gate")
		}
		return nil
	})
}

func (codec *mongoReverseCodec) collectRuns(ctx context.Context) error {
	filter := reverseMongoRunFilter("_id", codec.original, false)
	return walkMongoReverseDocuments(ctx, codec.db, runSnapshots, filter, func(raw bson.Raw) error {
		if err := requireMongoReverseFields(raw, "Run snapshot", "_id", "status", "lease", "workspace_host", "workspace_root",
			"workspace_cleaned_at", "lease_read_at", "lease_command", "project_id", "parent_run_id", "workspace_run_id", "access",
			"admission_bucket", "admission_state", "fixed_first_claim", "issue_deletion_id", "payload", "has_node_map",
			"has_event_list", "node_count", "event_count", "artifact_count", "write_revision", "control", "queue_entered_at", "queue_kind", "timeline"); err != nil {
			return err
		}
		for _, item := range []struct {
			name   string
			fields []string
		}{
			{"lease", []string{"owner", "generation", "until"}},
			{"access", []string{"kind", "issue_id", "responsible_user_id", "version"}},
			{"control", []string{"cancel", "pause"}},
			{"timeline", []string{"revision", "log", "telemetry"}},
		} {
			doc, ok := raw.Lookup(item.name).DocumentOK()
			if !ok {
				return errors.New("MongoDB reverse export requires complete Run projections")
			}
			if err := requireMongoReverseFields(doc, item.name, item.fields...); err != nil {
				return err
			}
		}
		var snapshot runSnapshot
		if err := bson.Unmarshal(raw, &snapshot); err != nil {
			return err
		}
		if value, err := raw.LookupErr("lease_command"); err == nil {
			if command, ok := value.ObjectIDOK(); !ok || command.IsZero() {
				return errors.New("MongoDB reverse export has an invalid source-local lease command guard")
			}
		}
		run, err := snapshot.decodeHeader()
		if err != nil {
			return err
		}
		if err := codec.validateRun(snapshot, run); err != nil {
			return err
		}
		if err := codec.addRun(snapshot, run); err != nil {
			return err
		}
		if codec.nativeIssueReceipt(run.ID) != nil {
			if err := codec.archiveIssueEvidence("run_snapshot", run.ID, raw); err != nil {
				return err
			}
		}
		codec.history[run.ID] = &mongoReverseRun{snapshot: snapshot, run: run, chunks: make(map[bson.ObjectID][]artifactChunk)}
		codec.runs = append(codec.runs, run.ID)
		return nil
	})
}

func (codec *mongoReverseCodec) validateRun(snapshot runSnapshot, run domain.Run) error {
	ctx := run.ExecutionContext
	issueReceipt := codec.nativeIssueReceipt(run.ID)
	child := codec.nativeFamilyChild(run.ID)
	// A receipt-verified child intentionally has a pinned shared workspace.
	// Only the root path must exclude Runs borrowing another Run's workspace.
	foreignRootLineage := !child && (snapshot.ParentRunID != "" || snapshot.WorkspaceRunID != "" ||
		ctx.ParentRunID != "" || ctx.ParentNodeID != "" || ctx.WorkspaceRunID != "")
	if snapshot.ProjectID != codec.original.Plan.ProjectID || run.ID == "" || isNestedRunID(run.ID) != child ||
		foreignRootLineage || run.IsWorkspace() || (ctx.TaskID != "") != (issueReceipt != nil) || snapshot.IssueDeletionID != "" {
		return errors.New("MongoDB reverse export has a foreign, nested, deletion-fenced or task-linked Run")
	}
	wantAdmission := "released"
	if child {
		wantAdmission = ""
	}
	if !domain.TerminalRunStatus(run.Status) || run.AdmissionState != wantAdmission || snapshot.FixedFirstClaim || snapshot.QueueKind != "" ||
		run.OwnerInstanceID != "" || !run.LeaseUntil.IsZero() || run.WorkspaceHost != "" || run.WorkspaceRoot != "" ||
		run.WorkspaceEditorID != 0 || !run.WorkspaceEditUntil.IsZero() || !run.WorkspaceCleanupNotBefore.IsZero() || run.SandboxID != "" {
		return errors.New("MongoDB reverse export has a Run with unsettled admission, lease, sandbox or workspace state")
	}
	if run.Revision <= 0 || run.CreatedAt.IsZero() || run.UpdatedAt.Before(run.CreatedAt) || run.Generation < 0 ||
		snapshot.WriteRevision != run.Revision || snapshot.Timeline != timelineCountersFor(run) || !run.QueueEnteredAt.Equal(snapshot.QueueEnteredAt) ||
		snapshot.NodeCount < 0 || snapshot.EventCount < 0 || snapshot.ArtifactCount < 0 ||
		run.ToolCalls < 0 || run.LogSequence < 0 || run.TelemetrySequence < 0 || !reflect.DeepEqual(snapshot.Access, accessFieldsForRun(run.Kind, ctx.IssueID, ctx.ResponsibleUserID)) {
		return errors.New("MongoDB reverse export found inconsistent Run timestamps, revisions, access or cursors")
	}
	if ctx.ResponsibleUserID <= 0 || !codec.accounts[ctx.ResponsibleUserID] || ctx.IssueID != "" && !codec.issues[ctx.IssueID] {
		return errors.New("MongoDB reverse export has a Run outside the recorded account or Issue bindings")
	}
	if len(run.Nodes) != 0 || len(run.Events) != 0 || len(run.Artifacts) != 0 || len(run.Logs) != 0 || len(run.Telemetry) != 0 ||
		run.ArtifactCount != 0 && run.ArtifactCount != snapshot.ArtifactCount || run.Timing != nil {
		return errors.New("MongoDB reverse export found unsupported embedded Run history")
	}
	bucket := runstore.PlatformAdmissionBucketKey
	if run.ConcurrencyExempt {
		bucket = runstore.RunnerAdmissionBucketKey(ctx.ExecutionRunnerID)
	}
	if child {
		bucket = ""
	}
	if snapshot.AdmissionBucket != bucket || ctx.ExecutionRunnerID == "" || ctx.ExecutionPool == domain.ExecutionPoolProjectAuto {
		return errors.New("MongoDB reverse export has an unsupported Run admission bucket or execution target")
	}
	if codec.family != nil && run.WorkspaceCleanedAt.IsZero() != child {
		return errors.New("MongoDB native family must settle cleanup only on its workspace-owning root")
	}
	if err := validateMongoReverseNativeIssueRun(run, issueReceipt); err != nil {
		return err
	}
	return codec.checkRunWorkflow(run)
}

func (codec *mongoReverseCodec) nativeFamilyChild(id string) bool {
	return id != "" && codec.family != nil && codec.family.attempts[id].ChildID == id
}

func (codec *mongoReverseCodec) checkRunWorkflow(run domain.Run) error {
	for _, workflow := range codec.original.Workflows {
		if workflow.Evidence.ID != run.WorkflowID || run.WorkflowSnapshot.ID != run.WorkflowID {
			continue
		}
		definitions := [][]byte{workflow.Head}
		for _, revision := range workflow.Revisions {
			definitions = append(definitions, revision.Definition)
		}
		for _, raw := range definitions {
			var definition domain.WorkflowDefinition
			if json.Unmarshal(raw, &definition) != nil {
				continue
			}
			if reflect.DeepEqual(definition, run.WorkflowSnapshot) {
				return nil
			}
			// The audited workflow read path normalizes the frozen source
			// definition before the native Issue dispatcher takes its snapshot.
			if (codec.nativeIssueReceipt(run.ID) != nil || codec.family != nil) && !definition.Generic &&
				reflect.DeepEqual(workflowstore.NormalizeDefinition(definition), run.WorkflowSnapshot) {
				return nil
			}
		}
	}
	return errors.New("MongoDB reverse export cannot bind a new Run to an exact original workflow revision")
}

func (codec *mongoReverseCodec) addRun(snapshot runSnapshot, run domain.Run) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(snapshot.Payload, &fields); err != nil {
		return err
	}
	var original domain.Run
	decoder := json.NewDecoder(bytes.NewReader(snapshot.Payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&original); err != nil {
		return errors.New("MongoDB reverse export has unknown Run payload fields")
	}
	cell := func(name string) any {
		if raw, ok := fields[name]; ok {
			return raw
		}
		return nil
	}
	bucket, parent := snapshot.AdmissionBucket, snapshot.ParentRunID
	if codec.nativeFamilyChild(run.ID) {
		bucket = runstore.PlatformAdmissionBucketKey
		if run.ConcurrencyExempt {
			bucket = runstore.RunnerAdmissionBucketKey(run.ExecutionContext.ExecutionRunnerID)
		}
	}
	return codec.add("runs", map[string]any{
		"id": run.ID, "kind": run.Kind, "workflow_id": run.WorkflowID, "status": run.Status,
		"quota_bucket": bucket, "quota_project_id": snapshot.ProjectID, "quota_parent_run_id": parent,
		"quota_exempt": run.ConcurrencyExempt, "admission_state": run.AdmissionState, "queue_entered_at": codec.nativeIssueRunTime(run.ID, run.QueueEnteredAt),
		"revision": int64(run.Revision), "input": run.Input, "human_context": run.HumanContext,
		"cancel_requested": run.CancelRequested, "pause_requested": run.PauseRequested, "sandbox_id": run.SandboxID,
		"repositories": cell("repositories"), "repository": cell("repository"), "snapshot": cell("workflowSnapshot"),
		"execution_context": cell("executionContext"), "usage_json": cell("usage"), "tool_calls": int64(run.ToolCalls),
		"telemetry_sequence": run.TelemetrySequence, "log_sequence": run.LogSequence,
		"owner_instance_id": run.OwnerInstanceID, "lease_until": nil, "execution_generation": int64(run.Generation),
		"workspace_host": run.WorkspaceHost, "workspace_root": run.WorkspaceRoot, "workspace_editor_id": run.WorkspaceEditorID,
		"workspace_edit_until": nil, "workspace_cleaned_at": codec.nativeIssueRunTime(run.ID, run.WorkspaceCleanedAt), "workspace_cleanup_not_before": nil,
		"created_at": codec.nativeIssueRunTime(run.ID, run.CreatedAt), "updated_at": codec.nativeIssueRunTime(run.ID, run.UpdatedAt),
	})
}

func (codec *mongoReverseCodec) collectCommands(ctx context.Context) error {
	filter := bson.D{{Key: "$nor", Value: bson.A{reverseOriginalMongoFilter(dispatchCommands, codec.original)}}}
	count, err := codec.db.Collection(dispatchKeys).CountDocuments(ctx, filter)
	if err != nil {
		return err
	}
	if err := walkMongoReverseDocuments(ctx, codec.db, dispatchCommands, filter, func(raw bson.Raw) error {
		if err := requireMongoReverseFields(raw, "dispatch command", "_id", "run_id", "fingerprint", "applied_at"); err != nil {
			return err
		}
		id, ok := raw.Lookup("_id").DocumentOK()
		if !ok {
			return errors.New("MongoDB reverse export has an invalid dispatch ID")
		}
		if err := requireMongoReverseFields(id, "dispatch ID", "project_id", "key"); err != nil {
			return err
		}
		var command dispatchCommand
		if err := bson.Unmarshal(raw, &command); err != nil {
			return err
		}
		if command.ID.ProjectID != codec.original.Plan.ProjectID || command.ID.Key == "" || command.AppliedAt.IsZero() {
			return errors.New("MongoDB reverse export has a dispatch outside its exact project scope")
		}
		var key bson.Raw
		if err := codec.db.Collection(dispatchKeys).FindOne(ctx, idFilter(command.ID)).Decode(&key); err != nil || !bytes.Equal(key, raw) {
			return errors.New("MongoDB reverse export has a missing or changed native dispatch key projection")
		}
		if command.RunID == "" {
			if command.Fingerprint != "" {
				return errors.New("MongoDB reverse export has an inconsistent sealed dispatch key")
			}
		} else {
			run, ok := codec.history[command.RunID]
			if !ok || run.key != "" || codec.nativeFamilyChild(command.RunID) || !mongoMigrationSHA(command.Fingerprint) {
				return errors.New("MongoDB reverse export cannot reconcile a missing, deleted or multiply bound native Run")
			}
			run.key = command.ID.Key
		}
		codec.dispatches++
		if native := codec.nativeIssueReceipt(command.RunID); native != nil {
			if command.ID.Key != native.intent.RunDispatchKey() || command.Fingerprint != native.intent.Fingerprint {
				return errors.New("MongoDB reverse export native Issue Run does not match its exact private dispatch command")
			}
			if err := codec.archiveIssueEvidence("dispatch_command", command.RunID, raw); err != nil {
				return err
			}
			return codec.archiveIssueEvidence("dispatch_key", command.RunID, key)
		}
		if codec.issueHistory != nil && strings.HasPrefix(command.ID.Key, "issue:") {
			return errors.New("MongoDB reverse export has a private dispatch key without its native Issue receipt")
		}
		return codec.add("run_dispatch_keys", map[string]any{"project_id": command.ID.ProjectID, "dispatch_key": command.ID.Key,
			"run_id": command.RunID, "fingerprint": command.Fingerprint, "created_at": command.AppliedAt.UTC()})
	}); err != nil {
		return err
	}
	if count != int64(codec.dispatches) {
		return errors.New("MongoDB reverse export has detached native dispatch key projections")
	}
	return nil
}
