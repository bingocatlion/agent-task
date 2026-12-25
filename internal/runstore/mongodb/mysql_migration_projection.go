// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type mysqlMongoNativeProject struct {
	runs          []runSnapshot
	entries       []runEntry
	dispatches    []dispatchCommand
	blobs         []artifactManifest
	chunks        []artifactChunk
	issueDispatch mysqlMongoNativeIssueDispatch
}

func projectMySQLMongoSnapshot(source executionstorage.MySQLMongoProjectSnapshot) (mysqlMongoNativeProject, error) {
	var native mysqlMongoNativeProject
	roots, err := mysqlMongoProjectRoots(source)
	if err != nil {
		return native, err
	}
	byID := make(map[string]domain.Run, len(roots))
	families := source.Plan.Version == executionstorage.MySQLMongoSettledFamilyExportVersion
	for _, sourceRoot := range roots {
		run, err := native.projectRoot(sourceRoot, source.Plan.ProjectID, families)
		if err != nil {
			return mysqlMongoNativeProject{}, err
		}
		if _, exists := byID[run.ID]; exists || run.ExecutionContext.ProjectID != source.Plan.ProjectID {
			return mysqlMongoNativeProject{}, errors.New("MongoDB migration has a repeated or out-of-scope original Run")
		}
		byID[run.ID] = run
	}
	for _, dispatch := range source.Dispatches {
		if !exactMongoDate(dispatch.CreatedAt) {
			return mysqlMongoNativeProject{}, errors.New("original MySQL dispatch timestamp exceeds MongoDB time precision")
		}
		native.dispatches = append(native.dispatches, dispatchCommand{ID: dispatchID{ProjectID: source.Plan.ProjectID, Key: dispatch.Key},
			Fingerprint: dispatch.Fingerprint, RunID: dispatch.RunID, AppliedAt: dispatch.CreatedAt})
	}
	native.issueDispatch, err = projectMySQLMongoIssueDispatch(source.Plan.ProjectID, source.IssueDispatch)
	if err != nil {
		return mysqlMongoNativeProject{}, err
	}
	for _, task := range native.issueDispatch.tasks {
		if task.RunID != "" && !task.matchesRun(byID[task.RunID]) {
			return mysqlMongoNativeProject{}, errors.New("MongoDB migration Issue dispatch Task is missing its exact original Run")
		}
	}
	return native, nil
}

func mysqlMongoProjectRoots(source executionstorage.MySQLMongoProjectSnapshot) ([]executionstorage.MySQLMongoProjectRoot, error) {
	if source.Plan.Version == executionstorage.MySQLMongoProjectExportVersion {
		if source.Root == nil || source.Plan.OriginalRunID == "" || source.Plan.OriginalRunID != source.Root.Run.ID ||
			len(source.IssueDispatch.Attempts) != 0 || len(source.IssueDispatch.Tasks) != 0 || len(source.IssueDispatchAnchors) != 0 {
			return nil, errors.New("MongoDB migration v1 requires its verified original Run and an empty Issue dispatch ledger")
		}
		return []executionstorage.MySQLMongoProjectRoot{{Root: source.Root, Logs: source.Logs, Artifacts: source.Artifacts}}, nil
	}
	if source.Plan.Version == executionstorage.MySQLMongoSettledFamilyExportVersion {
		counts := source.Plan.Counts
		if counts.RootRuns <= 0 || counts.ChildRuns <= 0 || source.Plan.OriginalRunID == "" ||
			len(source.Roots)-counts.RootRuns != counts.ChildRuns || len(source.IssueDispatch.Attempts) != 0 ||
			len(source.IssueDispatch.Tasks) != 0 || len(source.IssueDispatchAnchors) != 0 {
			return nil, errors.New("MongoDB migration has inconsistent settled family coverage")
		}
		return source.Roots, nil
	}
	if source.Plan.Version != executionstorage.MySQLMongoIssueDispatchExportVersion || len(source.Roots) != source.Plan.Counts.RootRuns ||
		len(source.Roots) == 0 && source.Plan.OriginalRunID != "" || len(source.IssueDispatch.Attempts) == 0 {
		return nil, errors.New("MongoDB migration has inconsistent original Run or Issue dispatch coverage")
	}
	for i, sourceRoot := range source.Roots {
		if sourceRoot.Root == nil || sourceRoot.Root.Run.ID == "" || i == 0 && sourceRoot.Root.Run.ID != source.Plan.OriginalRunID {
			return nil, errors.New("MongoDB migration lacks an exact original Run in its verified source roster")
		}
	}
	return source.Roots, nil
}

func (native *mysqlMongoNativeProject) projectRoot(source executionstorage.MySQLMongoProjectRoot, projectID string, families bool) (domain.Run, error) {
	run, err := decodeMySQLMongoRun(source.Root.Run)
	if err != nil {
		return domain.Run{}, err
	}
	if !families && (run.ExecutionContext.ParentRunID != "" || run.ExecutionContext.ParentNodeID != "" ||
		run.ExecutionContext.WorkspaceRunID != "" || source.Root.Run.QuotaParentRunID.String != "" || isNestedRunID(run.ID)) {
		return domain.Run{}, errors.New("MongoDB migration requires settled roots with no parent or workspace linkage")
	}
	if families && run.ExecutionContext.ProjectID == "" && run.ExecutionContext.IssueID != "" {
		// MySQL permits the linked Issue to establish project ownership.
		// The verified original context remains available in the source proof.
		run.ExecutionContext.ProjectID = projectID
	}
	payload, err := encodeRunHeader(run)
	if err != nil {
		return domain.Run{}, errors.New("could not project the original Run header")
	}
	native.runs = append(native.runs, runSnapshot{
		ID: run.ID, ProjectID: run.ExecutionContext.ProjectID, AdmissionBucket: source.Root.Run.QuotaBucket.String,
		ParentRunID: run.ExecutionContext.ParentRunID, WorkspaceRunID: run.ExecutionContext.WorkspaceRunID,
		AdmissionState: run.AdmissionState, Access: accessFieldsForRun(run.Kind, run.ExecutionContext.IssueID, run.ExecutionContext.ResponsibleUserID),
		LeaseState: runLeaseState{Status: run.Status, Lease: persistedLease{Generation: run.Generation},
			WorkspaceCleanedAt: run.WorkspaceCleanedAt},
		Payload: payload, HasNodeMap: true, HasEventList: true,
		NodeCount: len(source.Root.Nodes), EventCount: len(source.Root.Events), ArtifactCount: len(source.Artifacts),
		WriteRevision: run.Revision, Control: &runControl{Cancel: run.CancelRequested, Pause: run.PauseRequested},
		QueueEnteredAt: run.QueueEnteredAt, Timeline: timelineCountersFor(run),
	})
	if err := native.projectTimeline(source); err != nil {
		return domain.Run{}, err
	}
	if err := native.projectArtifacts(run.ID, source.Artifacts); err != nil {
		return domain.Run{}, err
	}
	return run, nil
}

func exactMongoDate(value time.Time) bool {
	return value.Equal(value.Truncate(time.Millisecond))
}

func decodeMySQLMongoRun(raw executionstorage.MySQLMigrationRootRun) (domain.Run, error) {
	run := domain.Run{
		ID: raw.ID, Kind: raw.Kind.String, WorkflowID: raw.WorkflowID, Status: raw.Status,
		SandboxID: raw.SandboxID.String, AdmissionState: raw.AdmissionState.String,
		Revision: int(raw.Revision.Int64), Generation: int(raw.Generation.Int64),
		QueueEnteredAt: raw.QueueEnteredAt.Time.UTC(), WorkspaceCleanedAt: raw.WorkspaceCleanedAt.Time.UTC(),
		CreatedAt: raw.CreatedAt.Time.UTC(), UpdatedAt: raw.UpdatedAt.Time.UTC(),
		Input: raw.Input.String, HumanContext: raw.HumanContext.String, ConcurrencyExempt: raw.QuotaExempt.Bool,
		CancelRequested: raw.CancelRequested.Bool, PauseRequested: raw.PauseRequested.Bool,
		ToolCalls: int(raw.ToolCalls.Int64), TelemetrySequence: raw.TelemetrySequence.Int64, LogSequence: raw.LogSequence.Int64,
	}
	if !exactMongoDate(run.QueueEnteredAt) || !exactMongoDate(run.WorkspaceCleanedAt) {
		return domain.Run{}, errors.New("original MySQL queue or workspace timestamp exceeds MongoDB time precision")
	}
	if int64(run.Revision) != raw.Revision.Int64 || int64(run.Generation) != raw.Generation.Int64 ||
		int64(run.ToolCalls) != raw.ToolCalls.Int64 {
		return domain.Run{}, errors.New("original MySQL Run counters exceed the MongoDB application representation")
	}
	for _, item := range []struct {
		data []byte
		out  any
	}{
		{raw.Snapshot, &run.WorkflowSnapshot}, {raw.ExecutionContext, &run.ExecutionContext},
		{raw.Repository, &run.Repository}, {raw.Repositories, &run.Repositories}, {raw.Usage, &run.Usage},
	} {
		if len(item.data) != 0 && json.Unmarshal(item.data, item.out) != nil {
			return domain.Run{}, errors.New("original MySQL Run contains an unrepresentable MongoDB application payload")
		}
	}
	return run, nil
}

func (native *mysqlMongoNativeProject) projectTimeline(snapshot executionstorage.MySQLMongoProjectRoot) error {
	run := snapshot.Root.Run.ID
	for index, node := range snapshot.Root.Nodes {
		var value domain.NodeRun
		if err := json.Unmarshal(node.Payload, &value); err != nil {
			return errors.New("could not project the original MySQL run node")
		}
		entry, err := encodeNode(run, node.NodeID, int64(index), &value)
		if err != nil {
			return err
		}
		entry.Payload = node.Payload
		native.entries = append(native.entries, entry)
	}
	for index, event := range snapshot.Root.Events {
		value := domain.RunEvent{ID: event.ID, RunID: run, NodeID: event.NodeID.String, Type: event.Type,
			Message: event.Message.String, Timestamp: event.Timestamp.Time.UTC()}
		packed := len(event.Payload) != 0 && string(event.Payload) != "null"
		if packed && json.Unmarshal(event.Payload, &value) != nil {
			return errors.New("could not project the original MySQL event")
		}
		if date := value.Timestamp; !date.IsZero() && !time.Unix(0, date.UnixNano()).Equal(date) {
			return errors.New("original MySQL event timestamp exceeds MongoDB timeline precision")
		}
		entry, err := encodeEntry(run, eventEntry, int64(index), event.ID, value)
		if err != nil {
			return err
		}
		if packed {
			entry.Payload = event.Payload
		}
		native.entries = append(native.entries, entry)
	}
	for _, log := range snapshot.Logs {
		var value domain.LogRecord
		if err := json.Unmarshal(log.Payload, &value); err != nil {
			return errors.New("could not project the original MySQL log")
		}
		native.entries = append(native.entries, runEntry{RunID: run, Kind: logEntry, Position: log.Sequence,
			Key: value.ID, Payload: log.Payload, Timeline: timelineFor(value)})
	}
	for _, raw := range snapshot.Root.Telemetry {
		var value domain.TelemetryEvent
		if err := json.Unmarshal(raw.Payload, &value); err != nil {
			return errors.New("could not project the original MySQL telemetry")
		}
		native.entries = append(native.entries, runEntry{RunID: run, Kind: telemetryEntry, Position: raw.Sequence,
			Key: value.ID, Payload: raw.Payload, Timeline: timelineFor(value)})
	}
	return nil
}

func (native *mysqlMongoNativeProject) projectArtifacts(runID string, artifacts []executionstorage.MySQLMongoArtifact) error {
	blobs := make(map[string]artifactManifest)
	for index, artifact := range artifacts {
		header, proof := artifact.Header, artifact.Header.Verified
		value := domain.Artifact{ID: proof.ID, RunID: runID, NodeID: proof.NodeID, Attempt: proof.Attempt,
			BlobID: proof.BlobID, Size: proof.SizeBytes, SHA256: proof.SHA256, Name: header.Name.String,
			Path: header.Path.String, MediaType: header.MediaType.String, RepositoryDir: header.RepositoryDir.String,
			CreatedAt: header.CreatedAt.Time.UTC()}
		entry, err := encodeEntry(runID, artifactEntry, int64(index), proof.ID, value)
		if err != nil {
			return err
		}
		entry.BlobID = proof.BlobID
		if proof.BlobID == "" {
			if proof.SizeBytes > domain.MaxInlineRunnerArtifactBytes || len(artifact.Chunks) > 1 {
				return errors.New("original MySQL inline artifact exceeds MongoDB native inline limits")
			}
			if len(artifact.Chunks) == 1 {
				entry.Body = artifact.Chunks[0]
			}
		} else if manifest, exists := blobs[proof.BlobID]; exists {
			if manifest.Size != proof.SizeBytes || manifest.Digest != proof.SHA256 || manifest.Chunks != int64(len(artifact.Chunks)) {
				return errors.New("original MySQL artifact references conflict on the same MongoDB blob identity")
			}
		} else {
			manifest := artifactManifest{ID: artifactBlobID{RunID: runID, BlobID: proof.BlobID}, Upload: bson.NewObjectID(),
				Chunks: int64(len(artifact.Chunks)), Size: proof.SizeBytes, Digest: proof.SHA256}
			blobs[proof.BlobID] = manifest
			native.blobs = append(native.blobs, manifest)
			for seq, body := range artifact.Chunks {
				native.chunks = append(native.chunks, artifactChunk{ID: artifactChunkID{Upload: manifest.Upload, Sequence: int64(seq)},
					RunID: runID, Data: body, Digest: digestBytes(body)})
			}
		}
		native.entries = append(native.entries, entry)
	}
	return nil
}

func verifyMySQLMongoAnchors(ctx context.Context, db *mongo.Database, source executionstorage.MySQLMongoProjectSnapshot) error {
	var doc projectDoc
	if err := db.Collection(projectEntries).FindOne(ctx, idFilter(source.Project.ID)).Decode(&doc); err != nil {
		return errors.New("MongoDB migration candidate is missing the exact project")
	}
	project, err := doc.fullProject()
	wantOwner := int64(0)
	if source.Project.OwnerUserID != nil {
		wantOwner = *source.Project.OwnerUserID
	}
	if err != nil || doc.OwnerID != wantOwner || len(doc.Members) != len(source.Project.Members) ||
		doc.MemberCount != len(doc.Members) || (project.ArchivedAt != nil) != source.Project.Archived {
		return errors.New("MongoDB migration candidate project owner, archive or membership differs from MySQL")
	}
	for i, member := range source.Project.Members {
		if doc.Members[i].UserID != member.UserID || doc.Members[i].Role != member.Role {
			return errors.New("MongoDB migration candidate project grants differ from MySQL")
		}
	}
	references, err := json.Marshal(map[string]any{"id": project.ID, "archivedAt": project.ArchivedAt,
		"workflowId": mysqlMongoOptionalString(project.WorkflowID), "sopBindings": project.SOPBindings, "sopPlaybooks": project.SOPPlaybooks})
	if err != nil || !sameMySQLMongoJSON(source.ProjectReferences, references) {
		return errors.New("MongoDB migration candidate project workflow bindings differ from MySQL")
	}
	if err := verifyMySQLMongoAccountAnchors(ctx, db, source.Accounts); err != nil {
		return err
	}
	if err := verifyMySQLMongoWorkflowAnchors(ctx, db, source.Workflows); err != nil {
		return err
	}
	ids := source.FamilyIssues
	if source.Plan.Version == executionstorage.MySQLMongoProjectExportVersion && source.IssueID != "" {
		ids = []string{source.IssueID}
	}
	for _, id := range ids {
		if err := verifyMySQLMongoLinkedIssue(ctx, db, source.Project.ID, id); err != nil {
			return err
		}
	}
	return nil
}

func verifyMySQLMongoLinkedIssue(ctx context.Context, db *mongo.Database, projectID, id string) error {
	var issue issueDoc
	if err := db.Collection(issueEntries).FindOne(ctx, idFilter(id)).Decode(&issue); err != nil ||
		issue.Deleting || issue.ProjectID != projectID {
		return errors.New("MongoDB migration candidate Issue scope differs from MySQL")
	}
	if _, err := issue.issue(); err != nil {
		return errors.New("MongoDB migration candidate has an inconsistent Issue anchor")
	}
	return nil
}

func mysqlMongoOptionalString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func sameMySQLMongoJSON(first, second []byte) bool {
	canonical := func(data []byte) ([]byte, error) {
		var value any
		reader := json.NewDecoder(bytes.NewReader(data))
		reader.UseNumber()
		if err := reader.Decode(&value); err != nil || !json.Valid(data) {
			return nil, errors.New("invalid JSON anchor")
		}
		return json.Marshal(value)
	}
	a, errA := canonical(first)
	b, errB := canonical(second)
	return errA == nil && errB == nil && bytes.Equal(a, b)
}

func verifyMySQLMongoAccountAnchors(ctx context.Context, db *mongo.Database, accounts []executionstorage.MySQLMongoAccountAnchor) error {
	for _, account := range accounts {
		var doc accountDoc
		err := db.Collection(accountEntries).FindOne(ctx, idFilter(account.ID)).Decode(&doc)
		if !account.Exists && errors.Is(err, mongo.ErrNoDocuments) {
			continue
		}
		if err != nil || !account.Exists || doc.CanonicalLogin == "" || doc.CanonicalLogin != accountstore.CanonicalLogin(doc.LoginName) ||
			digestBytes([]byte(doc.LoginName)) != account.LoginSHA256 || doc.PlatformRole != account.PlatformRole.String {
			return errors.New("MongoDB migration candidate account identity or role differs from MySQL")
		}
	}
	return nil
}

func verifyMySQLMongoWorkflowAnchors(ctx context.Context, db *mongo.Database, workflows []executionstorage.MySQLMongoWorkflowAnchor) error {
	repo := WorkflowsRepo{db: db}
	for _, workflow := range workflows {
		evidence := workflow.Evidence
		head, err := repo.resolveWorkflowDoc(ctx, evidence.ID)
		if err != nil || head.ID.Generic || head.Deleted || !sameMySQLMongoJSON(head.Payload, workflow.Head) {
			return errors.New("MongoDB migration candidate workflow head differs from MySQL")
		}
		definition, err := head.definition()
		if err != nil || definition.Version != evidence.Head.Version || definition.Revision != evidence.Head.Revision {
			return errors.New("MongoDB migration candidate workflow version differs from MySQL")
		}
		filter := workflowHistoryScope(head, definition.ProjectID)
		count, err := db.Collection(workflowRevisions).CountDocuments(ctx, filter)
		if err != nil || count != int64(len(workflow.Revisions)) {
			return errors.New("MongoDB migration candidate workflow revision roster differs from MySQL")
		}
		for _, original := range workflow.Revisions {
			var revision workflowRevisionDoc
			if err := db.Collection(workflowRevisions).FindOne(ctx, append(slices.Clone(filter), idFilter(original.ID)...)).Decode(&revision); err != nil ||
				!sameMySQLMongoJSON(revision.Payload, original.Definition) || !revision.revision().CreatedAt.Equal(original.CreatedAt) {
				return errors.New("MongoDB migration candidate original workflow revision differs from MySQL")
			}
			if _, err := revision.definition(); err != nil {
				return errors.New("MongoDB migration candidate cannot read its original workflow revision")
			}
		}
	}
	return nil
}
