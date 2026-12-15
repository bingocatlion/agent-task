// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func (codec *mongoReverseCodec) collectRunChildren(ctx context.Context) error {
	for _, collection := range []struct {
		name, runKey string
		fields       []string
		add          func(*mongoReverseRun, bson.Raw) error
	}{
		{runEntries, "run_id", []string{"_id", "run_id", "kind", "position", "key", "payload", "body", "blob_id", "timeline", "stream_node"}, addMongoReverseEntry},
		{artifactBlobs, "_id.run_id", []string{"_id", "upload_id", "chunks", "size", "digest"}, addMongoReverseBlob},
		{artifactChunks, "run_id", []string{"_id", "run_id", "data", "digest", "expires_at"}, addMongoReverseChunk},
	} {
		filter := reverseMongoRunFilter(collection.runKey, codec.original, false)
		if err := walkMongoReverseDocuments(ctx, codec.db, collection.name, filter, func(raw bson.Raw) error {
			if err := requireMongoReverseFields(raw, collection.name, collection.fields...); err != nil {
				return err
			}
			var runID string
			if collection.name == artifactBlobs {
				runID, _ = raw.Lookup("_id", "run_id").StringValueOK()
			} else {
				runID, _ = raw.Lookup("run_id").StringValueOK()
			}
			run, ok := codec.history[runID]
			if !ok {
				return errors.New("MongoDB reverse export has timeline or artifact data with no known native Run")
			}
			if codec.nativeIssueReceipt(runID) != nil {
				id, err := raw.LookupErr("_id")
				if err != nil {
					return errors.New("MongoDB reverse export requires an exact native timeline identity")
				}
				identity := digestBytes(append([]byte{byte(id.Type)}, id.Value...))
				if err := codec.archiveIssueEvidence(collection.name, identity, raw); err != nil {
					return err
				}
			}
			return collection.add(run, raw)
		}); err != nil {
			return err
		}
	}
	return nil
}

func addMongoReverseEntry(run *mongoReverseRun, raw bson.Raw) error {
	if timeline, ok := raw.Lookup("timeline").DocumentOK(); ok {
		if err := requireMongoReverseFields(timeline, "entry timeline", "node_id", "adapter", "category", "event_type", "event_ns"); err != nil {
			return err
		}
	}
	var entry runEntry
	if err := bson.Unmarshal(raw, &entry); err != nil {
		return err
	}
	run.entries = append(run.entries, entry)
	return nil
}

func addMongoReverseBlob(run *mongoReverseRun, raw bson.Raw) error {
	id, ok := raw.Lookup("_id").DocumentOK()
	if !ok {
		return errors.New("MongoDB reverse export has an invalid artifact blob identity")
	}
	if err := requireMongoReverseFields(id, "blob identity", "run_id", "blob_id"); err != nil {
		return err
	}
	var blob artifactManifest
	if err := bson.Unmarshal(raw, &blob); err != nil {
		return err
	}
	run.blobs = append(run.blobs, blob)
	return nil
}

func addMongoReverseChunk(run *mongoReverseRun, raw bson.Raw) error {
	id, ok := raw.Lookup("_id").DocumentOK()
	if !ok {
		return errors.New("MongoDB reverse export has an invalid artifact chunk identity")
	}
	if err := requireMongoReverseFields(id, "chunk identity", "upload_id", "sequence"); err != nil {
		return err
	}
	var chunk artifactChunk
	if err := bson.Unmarshal(raw, &chunk); err != nil {
		return err
	}
	if !chunk.ExpiresAt.IsZero() {
		return errors.New("MongoDB reverse export has an unpublished or expiring artifact chunk")
	}
	run.chunks[chunk.ID.Upload] = append(run.chunks[chunk.ID.Upload], chunk)
	return nil
}

func (codec *mongoReverseCodec) collectRunTimeline(run *mongoReverseRun) error {
	slices.SortFunc(run.entries, func(a, b runEntry) int {
		if byKind := cmp.Compare(a.Kind, b.Kind); byKind != 0 {
			return byKind
		}
		return cmp.Compare(a.Position, b.Position)
	})
	nodes := make(map[string]int)
	kinds := make(map[string][]runEntry)
	for _, entry := range run.entries {
		previous := kinds[entry.Kind]
		if entry.Position < 0 || entry.Key == "" || entry.RunID != run.run.ID ||
			len(previous) != 0 && previous[len(previous)-1].Position == entry.Position {
			return errors.New("MongoDB reverse export has an invalid or repeated native timeline position")
		}
		kinds[entry.Kind] = append(previous, entry)
	}
	if len(kinds[nodeEntry]) != run.snapshot.NodeCount || len(kinds[eventEntry]) != run.snapshot.EventCount ||
		len(kinds[artifactEntry]) != run.snapshot.ArtifactCount || !run.snapshot.HasNodeMap && run.snapshot.NodeCount != 0 ||
		!run.snapshot.HasEventList && run.snapshot.EventCount != 0 {
		return errors.New("MongoDB reverse export has an incomplete native Run timeline projection")
	}
	for i, entry := range kinds[nodeEntry] {
		if entry.Position != int64(i) || nodes[entry.Key] != 0 {
			return errors.New("MongoDB reverse export has an invalid or repeated native node position")
		}
		if err := codec.addNode(entry, nodes); err != nil {
			return err
		}
	}
	delete(kinds, nodeEntry)
	if err := codec.addArtifacts(run, kinds[artifactEntry], nodes); err != nil {
		return err
	}
	delete(kinds, artifactEntry)
	for _, kind := range []string{eventEntry, logEntry, telemetryEntry} {
		seen := make(map[string]bool)
		for i, entry := range kinds[kind] {
			if seen[entry.Key] || len(entry.Body) != 0 || entry.BlobID != "" || len(entry.StreamNode) != 0 {
				return errors.New("MongoDB reverse export has repeated or inconsistent timeline entries")
			}
			seen[entry.Key] = true
			if err := codec.addTimelineEntry(run, entry, i, nodes); err != nil {
				return err
			}
		}
		delete(kinds, kind)
	}
	if len(kinds) != 0 {
		return errors.New("MongoDB reverse export has an unsupported native Run entry type")
	}
	return nil
}

func (codec *mongoReverseCodec) addNode(entry runEntry, nodes map[string]int) error {
	var node domain.NodeRun
	if err := json.Unmarshal(entry.Payload, &node); err != nil || node.NodeID != entry.Key || node.Attempt <= 0 ||
		node.Status == "running" || node.Status == "pending_input" || node.Status == "waiting" ||
		entry.Timeline != nil || entry.BlobID != "" || len(entry.Body) != 0 {
		return errors.New("MongoDB reverse export has a live or inconsistent native Run node")
	}
	if node.Approval != nil && (node.Approval.UserID <= 0 || !codec.accounts[node.Approval.UserID] ||
		node.Approval.Attempt != node.Attempt || node.Approval.ReworkCount != node.ReworkCount) {
		return errors.New("MongoDB reverse export has an approval outside the bound account or attempt")
	}
	stream, err := streamNodePayload(&node)
	if err != nil || !sameMySQLMongoJSON(stream, entry.StreamNode) {
		return errors.New("MongoDB reverse export has an inconsistent native node stream projection")
	}
	nodes[node.NodeID] = node.Attempt
	return codec.add("run_nodes", map[string]any{"run_id": entry.RunID, "node_id": entry.Key, "status": node.Status,
		"attempt": int64(node.Attempt), "payload": json.RawMessage(entry.Payload)})
}

func (codec *mongoReverseCodec) addTimelineEntry(run *mongoReverseRun, entry runEntry, index int, nodes map[string]int) error {
	validNode := func(id string) bool { return id == "" || nodes[id] != 0 }
	row := map[string]any{"run_id": entry.RunID, "seq": entry.Position, "payload": json.RawMessage(entry.Payload)}
	switch entry.Kind {
	case eventEntry:
		var event domain.RunEvent
		if err := json.Unmarshal(entry.Payload, &event); err != nil || event.RunID != entry.RunID || event.ID != entry.Key ||
			!validNode(event.NodeID) || event.Type == "" || entry.Position != int64(index) || !reflect.DeepEqual(timelineFor(event), entry.Timeline) {
			return errors.New("MongoDB reverse export has a detached or noncontiguous native event")
		}
		row["event_id"], row["node_id"], row["type"], row["message"], row["ts"] = event.ID, event.NodeID, event.Type, event.Message, codec.nativeIssueRunTime(entry.RunID, event.Timestamp)
		return codec.add("run_events", row)
	case logEntry:
		var log domain.LogRecord
		if err := json.Unmarshal(entry.Payload, &log); err != nil || log.ID != entry.Key || log.Sequence != entry.Position ||
			log.Sequence <= 0 || log.Sequence > run.run.LogSequence || !validNode(log.Context.NodeID) ||
			log.Context.RunID != "" && log.Context.RunID != entry.RunID || !reflect.DeepEqual(timelineFor(log), entry.Timeline) {
			return errors.New("MongoDB reverse export has an inconsistent native log cursor")
		}
		return codec.add("run_logs", row)
	default:
		var telemetry domain.TelemetryEvent
		if err := json.Unmarshal(entry.Payload, &telemetry); err != nil || telemetry.RunID != entry.RunID || telemetry.ID != entry.Key ||
			telemetry.Sequence != entry.Position || telemetry.Sequence <= 0 || telemetry.Sequence > run.run.TelemetrySequence ||
			!validNode(telemetry.NodeID) || !reflect.DeepEqual(timelineFor(telemetry), entry.Timeline) {
			return errors.New("MongoDB reverse export has an inconsistent native telemetry cursor")
		}
		return codec.add("run_telemetry", row)
	}
}

func (codec *mongoReverseCodec) addArtifacts(run *mongoReverseRun, entries []runEntry, nodes map[string]int) error {
	manifests := make(map[string]artifactManifest, len(run.blobs))
	for _, blob := range run.blobs {
		if _, duplicate := manifests[blob.ID.BlobID]; duplicate || blob.ID.RunID != run.run.ID || blob.ID.BlobID == "" || blob.Upload.IsZero() ||
			blob.Chunks < 0 || blob.Size < 0 || blob.Size > domain.MaxSOPArtifactBytes || !mongoMigrationSHA(blob.Digest) {
			return errors.New("MongoDB reverse export has an invalid or repeated artifact manifest")
		}
		manifests[blob.ID.BlobID] = blob
	}
	verified := make(map[string]bool)
	var previous domain.Artifact
	for i, entry := range entries {
		artifact, err := decodeArtifact(entry)
		var payload domain.Artifact
		decoder := json.NewDecoder(bytes.NewReader(entry.Payload))
		decoder.DisallowUnknownFields()
		if err != nil || decoder.Decode(&payload) != nil || payload.Content != "" || artifact.Attempt <= 0 ||
			artifact.Attempt > nodes[artifact.NodeID] || entry.Position != int64(i) || len(entry.StreamNode) != 0 || entry.Timeline != nil {
			return errors.New("MongoDB reverse export has an artifact outside its native node, attempt or projection")
		}
		// MySQL has no artifact position column. Require the native order
		// to match the stable primary-key order used by stage readback.
		if i > 0 && artifact.ID <= previous.ID {
			return errors.New("MongoDB reverse export cannot preserve the native artifact order in MySQL")
		}
		previous = artifact
		if artifact.BlobID == "" {
			if artifact.Size != int64(len(entry.Body)) || artifact.SHA256 != digestBytes(entry.Body) {
				return errors.New("MongoDB reverse export has inconsistent inline artifact bytes")
			}
		} else {
			blob, exists := manifests[artifact.BlobID]
			if !exists || len(entry.Body) != 0 || artifact.Size != blob.Size || artifact.SHA256 != blob.Digest {
				return errors.New("MongoDB reverse export has an incomplete native artifact manifest reference")
			}
			if !verified[artifact.BlobID] {
				if err := codec.addArtifactBlob(run, blob); err != nil {
					return err
				}
				verified[artifact.BlobID] = true
			}
		}
		if err := codec.add("run_artifacts", map[string]any{"id": artifact.ID, "run_id": artifact.RunID,
			"node_id": artifact.NodeID, "attempt": int64(artifact.Attempt), "name": artifact.Name, "path": artifact.Path,
			"media_type": artifact.MediaType, "size_bytes": artifact.Size, "sha256": artifact.SHA256,
			"repository_dir": artifact.RepositoryDir, "content": artifact.Content, "blob_id": artifact.BlobID,
			"created_at": codec.nativeIssueRunTime(entry.RunID, artifact.CreatedAt)}); err != nil {
			return err
		}
	}
	if len(verified) != len(manifests) || len(run.chunks) != 0 {
		return errors.New("MongoDB reverse export has detached artifact manifests or chunks")
	}
	return nil
}

func (codec *mongoReverseCodec) addArtifactBlob(run *mongoReverseRun, blob artifactManifest) error {
	chunks := run.chunks[blob.Upload]
	delete(run.chunks, blob.Upload)
	if int64(len(chunks)) != blob.Chunks {
		return errors.New("MongoDB reverse export has an incomplete native artifact chunk sequence")
	}
	slices.SortFunc(chunks, func(a, b artifactChunk) int { return cmp.Compare(a.ID.Sequence, b.ID.Sequence) })
	hash := sha256.New()
	var size int64
	for i, chunk := range chunks {
		length := len(chunk.Data)
		if chunk.ID.Sequence != int64(i) || chunk.RunID != blob.ID.RunID || length == 0 || length > runstore.ArtifactChunkBytes ||
			i < len(chunks)-1 && length != runstore.ArtifactChunkBytes || digestBytes(chunk.Data) != chunk.Digest {
			return errors.New("MongoDB reverse export has changed or reordered native artifact bytes")
		}
		hash.Write(chunk.Data)
		size += int64(length)
		if err := codec.add("run_artifact_blob_chunks", map[string]any{"run_id": blob.ID.RunID, "blob_id": blob.ID.BlobID,
			"sequence": chunk.ID.Sequence, "data": chunk.Data}); err != nil {
			return err
		}
	}
	if size != blob.Size || hex.EncodeToString(hash.Sum(nil)) != blob.Digest {
		return errors.New("MongoDB reverse export has changed native artifact content")
	}
	return codec.add("run_artifact_blobs", map[string]any{"run_id": blob.ID.RunID, "id": blob.ID.BlobID, "size": size, "digest": blob.Digest})
}
