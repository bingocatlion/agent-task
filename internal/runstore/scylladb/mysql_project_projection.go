// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const mySQLStageMaxRows = 10000

type mySQLStageArtifact struct {
	Key, BlobID, SHA256 string
	Size                int64
	Upload              gocql.UUID
	Chunks              [][]byte `json:"-"`
}

type mySQLStageProjection struct {
	commands  []runCommand
	root      domain.Run
	artifacts []mySQLStageArtifact
}

func mySQLStageUUID(batch string, digest string, fields ...string) gocql.UUID {
	frame := append([]string{"mysql-scylla-stage-v1", batch, digest}, fields...)
	encoded, _ := json.Marshal(frame)
	sum := sha256.Sum256(encoded)
	var id gocql.UUID
	copy(id[:], sum[:len(id)])
	id[6], id[8] = id[6]&0x0f|0x40, id[8]&0x3f|0x80
	return id
}

func (intent MySQLScyllaProjectMigration) batchUUID() gocql.UUID {
	return mySQLStageUUID(intent.BatchID, intent.TargetIdentitySHA256, intent.ProjectID, intent.SourceIdentitySHA256, intent.SourceSHA256)
}

func projectMySQLScyllaRun(source executionstorage.MySQLMongoProjectSnapshot) (domain.Run, error) {
	if source.Root == nil || source.Plan.OriginalRunID != source.Root.Run.ID || !validMySQLRunID(source.Plan.OriginalRunID) {
		return domain.Run{}, errors.New("ScyllaDB import requires an exact original MySQL Run ID")
	}
	raw := source.Root.Run
	run := domain.Run{ID: raw.ID, Kind: raw.Kind.String, WorkflowID: raw.WorkflowID, Status: raw.Status,
		SandboxID: raw.SandboxID.String, AdmissionState: raw.AdmissionState.String,
		Revision: int(raw.Revision.Int64), Generation: int(raw.Generation.Int64),
		QueueEnteredAt: raw.QueueEnteredAt.Time.UTC(), WorkspaceCleanedAt: raw.WorkspaceCleanedAt.Time.UTC(),
		CreatedAt: raw.CreatedAt.Time.UTC(), UpdatedAt: raw.UpdatedAt.Time.UTC(),
		Input: raw.Input.String, HumanContext: raw.HumanContext.String, ConcurrencyExempt: raw.QuotaExempt.Bool,
		CancelRequested: raw.CancelRequested.Bool, PauseRequested: raw.PauseRequested.Bool,
		ToolCalls: int(raw.ToolCalls.Int64), TelemetrySequence: raw.TelemetrySequence.Int64, LogSequence: raw.LogSequence.Int64}
	if int64(run.Revision) != raw.Revision.Int64 || run.Revision <= 0 || int64(run.Generation) != raw.Generation.Int64 || run.Generation < 0 ||
		int64(run.ToolCalls) != raw.ToolCalls.Int64 || run.ToolCalls < 0 || run.LogSequence < 0 || run.TelemetrySequence < 0 ||
		!domain.TerminalRunStatus(run.Status) {
		return domain.Run{}, errors.New("MySQL Run counters or status cannot be represented by ScyllaDB history")
	}
	for _, item := range []struct {
		raw []byte
		out any
	}{
		{raw.Snapshot, &run.WorkflowSnapshot}, {raw.ExecutionContext, &run.ExecutionContext},
		{raw.Repository, &run.Repository}, {raw.Repositories, &run.Repositories}, {raw.Usage, &run.Usage},
	} {
		if len(item.raw) != 0 && json.Unmarshal(item.raw, item.out) != nil {
			return domain.Run{}, errors.New("MySQL Run contains unrepresentable ScyllaDB graph fields")
		}
	}
	if run.ExecutionContext.RunID == "" {
		run.ExecutionContext.RunID = run.ID
	}
	scope := run.ExecutionContext
	if scope.ProjectID != source.Plan.ProjectID || scope.RunID != run.ID || scope.IssueID != source.IssueID ||
		scope.ParentRunID != "" || scope.ParentNodeID != "" || scope.WorkspaceRunID != "" {
		return domain.Run{}, errors.New("MySQL Run does not match the exact ScyllaDB project root scope")
	}
	run.Nodes = make(map[string]*domain.NodeRun, len(source.Root.Nodes))
	for _, raw := range source.Root.Nodes {
		var node domain.NodeRun
		if json.Unmarshal(raw.Payload, &node) != nil || raw.RunID != run.ID || node.NodeID != raw.NodeID ||
			node.Status != raw.Status || node.Attempt != raw.Attempt || run.Nodes[raw.NodeID] != nil {
			return domain.Run{}, errors.New("MySQL Run has a conflicting node or approval")
		}
		run.Nodes[node.NodeID] = &node
	}
	if run.HasActiveNode() {
		return domain.Run{}, errors.New("MySQL Run contains unsettled node execution")
	}
	for _, raw := range source.Root.Events {
		event := domain.RunEvent{ID: raw.ID, RunID: run.ID, NodeID: raw.NodeID.String, Type: raw.Type,
			Message: raw.Message.String, Timestamp: raw.Timestamp.Time.UTC()}
		if len(raw.Payload) > 0 && string(raw.Payload) != "null" && json.Unmarshal(raw.Payload, &event) != nil {
			return domain.Run{}, errors.New("MySQL Run contains an unrepresentable audit event")
		}
		if raw.RunID != run.ID || event.ID != raw.ID || event.RunID != run.ID || event.Type != raw.Type {
			return domain.Run{}, errors.New("MySQL Run has conflicting audit event coordinates")
		}
		run.Events = append(run.Events, event)
	}
	return run, nil
}

func projectMySQLScyllaStage(intent MySQLScyllaProjectMigration, source executionstorage.MySQLMongoProjectSnapshot) (mySQLStageProjection, error) {
	if source.Plan.ProjectID != intent.ProjectID || source.Plan.SourceIdentitySHA256 != intent.SourceIdentitySHA256 ||
		source.Plan.SourceSHA256 != intent.SourceSHA256 || len(source.ProofRows) == 0 || len(source.ProofRows) > mySQLStageMaxRows ||
		len(source.Dispatches) == 0 || len(source.Dispatches) > mySQLStageMaxRows {
		return mySQLStageProjection{}, errors.New("MySQL source proof exceeds or conflicts with the approved ScyllaDB batch")
	}
	root, err := projectMySQLScyllaRun(source)
	if err != nil {
		return mySQLStageProjection{}, err
	}
	out := mySQLStageProjection{root: root}
	if err := out.projectArtifacts(intent, source.Artifacts); err != nil {
		return mySQLStageProjection{}, err
	}
	seenKeys, seenIDs := make(map[string]bool), make(map[string]bool)
	present := 0
	batch := intent.batchUUID()
	for _, item := range source.Dispatches {
		id, err := RunIDForDispatch(intent.ProjectID, item.Key)
		ns := item.CreatedAt.UnixNano()
		if err != nil || seenKeys[item.Key] || item.RunID != "" && seenIDs[item.RunID] || ns <= 0 ||
			!item.CreatedAt.Equal(time.Unix(0, ns)) {
			return mySQLStageProjection{}, errors.New("MySQL dispatch identity cannot be represented exactly in ScyllaDB")
		}
		seenKeys[item.Key], seenIDs[item.RunID] = true, true
		command := runCommand{address: strings.TrimPrefix(id, runIDPrefix), projectID: intent.ProjectID, key: item.Key,
			fingerprint: item.Fingerprint, version: 1, operation: mySQLStageUUID(batch.String(), intent.SourceSHA256, "dispatch", item.Key),
			mySQLOrigin: &mySQLDispatchOrigin{Version: mySQLDispatchOriginVersion, OriginalRunID: item.RunID,
				CreatedAtNS: ns, BatchID: batch, SourceIdentitySHA256: intent.SourceIdentitySHA256, SourceSHA256: intent.SourceSHA256}}
		switch item.Disposition {
		case "present":
			present++
			if item.RunID != root.ID {
				return mySQLStageProjection{}, errors.New("MySQL live receipt does not own the original project Run")
			}
			command.state, command.run = commandActive, out.root
		case "sealed":
			command.state = commandSealed
		case "deleted":
			command.state = commandDeleted
			command.run.ID = item.RunID
		default:
			return mySQLStageProjection{}, errors.New("unsupported MySQL dispatch disposition")
		}
		provenance, err := json.Marshal(command.mySQLOrigin)
		if err != nil {
			return mySQLStageProjection{}, err
		}
		if _, err := decodeMySQLDispatchOrigin(provenance, command); err != nil {
			return mySQLStageProjection{}, err
		}
		out.commands = append(out.commands, command)
	}
	if present != 1 {
		return mySQLStageProjection{}, errors.New("ScyllaDB import requires exactly one settled keyed root")
	}
	return out, nil
}

func mySQLInlineArtifactAddress(runID, artifactID string) string {
	// Ordinary blob addresses hash a four-byte run ID length as their prefix.
	// The leading tag is disjoint from every supported native blob address.
	frame, _ := json.Marshal([]string{"mysql-inline-artifact-v1", runID, artifactID})
	return artifactDigest(frame)
}

func (out *mySQLStageProjection) projectArtifacts(intent MySQLScyllaProjectMigration, input []executionstorage.MySQLMongoArtifact) error {
	seen := map[string]mySQLStageArtifact{}
	for _, item := range input {
		header, proof := item.Header, item.Header.Verified
		id, blobID := proof.ID, proof.BlobID
		key := artifactAddress(out.root.ID, blobID)
		if blobID == "" {
			key = mySQLInlineArtifactAddress(out.root.ID, id)
		}
		body := bytes.Join(item.Chunks, nil)
		if int64(len(body)) != proof.SizeBytes || artifactDigest(body) != proof.SHA256 || proof.SizeBytes > domain.MaxSOPArtifactBytes {
			return errors.New("MySQL artifact differs from its original byte evidence")
		}
		artifact := mySQLStageArtifact{Key: key, BlobID: blobID, SHA256: proof.SHA256, Size: proof.SizeBytes,
			Upload: mySQLStageUUID(intent.batchUUID().String(), intent.SourceSHA256, "artifact", key)}
		if previous, exists := seen[key]; exists {
			if previous.SHA256 != artifact.SHA256 || previous.Size != artifact.Size || previous.BlobID != artifact.BlobID {
				return errors.New("MySQL artifacts conflict on the same ScyllaDB blob identity")
			}
		} else {
			for start := 0; start < len(body); start += runstore.ArtifactChunkBytes {
				artifact.Chunks = append(artifact.Chunks, body[start:min(start+runstore.ArtifactChunkBytes, len(body))])
			}
			seen[key] = artifact
			out.artifacts = append(out.artifacts, artifact)
		}
		out.root.Artifacts = append(out.root.Artifacts, domain.Artifact{ID: id, RunID: out.root.ID, NodeID: proof.NodeID,
			Attempt: proof.Attempt, BlobID: blobID, Size: proof.SizeBytes, SHA256: proof.SHA256, Name: header.Name.String,
			Path: header.Path.String, MediaType: header.MediaType.String, RepositoryDir: header.RepositoryDir.String,
			CreatedAt: header.CreatedAt.Time.UTC()})
	}
	if _, err := encodeRunGraphProjection(out.root, true); err != nil {
		return fmt.Errorf("project original MySQL graph: %w", err)
	}
	return nil
}
