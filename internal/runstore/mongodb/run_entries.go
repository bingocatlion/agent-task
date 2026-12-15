// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"unicode/utf8"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type entryCounts struct{ nodes, events, artifacts int }

func (r *RunsRepo) writeRunEntries(ctx context.Context, snapshot runSnapshot, current domain.Run, run *domain.Run) (entryCounts, error) {
	entries := r.db.Collection(runEntries)
	nodes, err := upsertNodes(ctx, entries, run.ID, snapshot.NodeCount, run.Nodes)
	if err != nil {
		return entryCounts{}, err
	}
	events, err := appendEvents(ctx, entries, run.ID, snapshot.EventCount, run.Events)
	if err != nil {
		return entryCounts{}, err
	}
	if err := r.projectRunNotifications(ctx, snapshot, *run, events); err != nil {
		return entryCounts{}, err
	}
	artifacts, err := r.appendArtifacts(ctx, entries, run.ID, snapshot.ArtifactCount, run.Artifacts)
	if err != nil {
		return entryCounts{}, err
	}
	run.LogSequence, err = appendObservations(ctx, entries, run.ID, logEntry, current.LogSequence, run.Logs, func(log domain.LogRecord) (int64, string) {
		return log.Sequence, log.ID
	})
	if err != nil {
		return entryCounts{}, err
	}
	run.TelemetrySequence, err = appendObservations(ctx, entries, run.ID, telemetryEntry, current.TelemetrySequence, run.Telemetry, func(event domain.TelemetryEvent) (int64, string) {
		return event.Sequence, event.ID
	})
	return entryCounts{nodes: nodes, events: events, artifacts: artifacts}, err
}

func encodeNode(id, key string, position int64, node *domain.NodeRun) (runEntry, error) {
	entry, err := encodeEntry(id, nodeEntry, position, key, node)
	if err != nil {
		return runEntry{}, err
	}
	entry.StreamNode, err = streamNodePayload(node)
	return entry, err
}

func upsertNodes(ctx context.Context, coll *mongo.Collection, id string, count int, nodes map[string]*domain.NodeRun) (int, error) {
	if len(nodes) == 0 {
		return count, nil
	}
	rows, err := coll.Find(ctx, runKindFilter(id, nodeEntry))
	if err != nil {
		return count, err
	}
	var existing []runEntry
	if err := rows.All(ctx, &existing); err != nil {
		return count, err
	}
	if len(existing) != count {
		return count, fmt.Errorf("incomplete node projection on run %q", id)
	}
	current := make(map[string]runEntry, len(existing))
	for _, row := range existing {
		current[row.Key] = row
	}
	updates := make([]mongo.WriteModel, 0, len(nodes))
	for _, key := range slices.Sorted(maps.Keys(nodes)) {
		if nodes[key] == nil {
			continue
		}
		row, exists := current[key]
		position := row.Position
		if !exists {
			position = int64(count)
		}
		next, err := encodeNode(id, key, position, nodes[key])
		if err != nil {
			return count, err
		}
		if !exists {
			updates = append(updates, mongo.NewInsertOneModel().SetDocument(next))
			count++
		} else if !bytes.Equal(row.Payload, next.Payload) {
			filter := append(runKindFilter(id, nodeEntry), bson.E{Key: "position", Value: row.Position})
			fields := bson.D{{Key: "payload", Value: next.Payload}, {Key: "stream_node", Value: next.StreamNode}}
			updates = append(updates, mongo.NewUpdateOneModel().SetFilter(filter).SetUpdate(setFields(fields)))
		}
	}
	if len(updates) == 0 {
		return count, nil
	}
	_, err = coll.BulkWrite(ctx, updates)
	return count, err
}

func appendEvents(ctx context.Context, coll *mongo.Collection, id string, count int, events []domain.RunEvent) (int, error) {
	if events == nil {
		return count, nil
	}
	if len(events) < count {
		return count, runstore.ErrRunDecisionStale
	}
	if count > 0 {
		var last runEntry
		filter := append(runKindFilter(id, eventEntry), bson.E{Key: "position", Value: int64(count - 1)})
		if err := coll.FindOne(ctx, filter).Decode(&last); err != nil {
			return count, fmt.Errorf("read end of event projection: %w", err)
		}
		oldID := last.Key
		if oldID == "" {
			// Version 1 stored the ID only inside the event payload.
			var old domain.RunEvent
			if err := json.Unmarshal(last.Payload, &old); err != nil {
				return count, err
			}
			oldID = old.ID
		}
		if oldID != events[count-1].ID {
			return count, runstore.ErrRunDecisionStale
		}
	}
	newRows := make([]runEntry, 0, len(events)-count)
	for i, event := range events[count:] {
		row, err := encodeEntry(id, eventEntry, int64(count+i), event.ID, event)
		if err != nil {
			return count, err
		}
		newRows = append(newRows, row)
	}
	return len(events), insertEntries(ctx, coll, newRows)
}

func (r *RunsRepo) appendArtifacts(ctx context.Context, coll *mongo.Collection, id string, count int, artifacts []domain.Artifact) (int, error) {
	if len(artifacts) == 0 {
		return count, nil
	}
	opts := options.Find().SetProjection(bson.D{{Key: "key", Value: 1}})
	rows, err := coll.Find(ctx, runKindFilter(id, artifactEntry), opts)
	if err != nil {
		return count, err
	}
	var keys []runEntry
	if err := rows.All(ctx, &keys); err != nil {
		return count, err
	}
	if len(keys) != count {
		return count, fmt.Errorf("incomplete artifact projection on run %q", id)
	}
	saved := make(map[string]bool, len(keys))
	for _, row := range keys {
		saved[row.Key] = true
	}
	var newRows []runEntry
	for _, artifact := range artifacts {
		if artifact.ID == "" {
			artifact.ID = fmt.Sprintf("%s-%s-%d-%s", id, artifact.NodeID, artifact.Attempt, artifact.Name)
		}
		if saved[artifact.ID] {
			continue
		}
		if artifact.RunID != "" && artifact.RunID != id {
			return count, errors.New("artifact belongs to a different MongoDB run")
		}
		artifact.RunID = id
		body, err := r.prepareArtifact(ctx, &artifact)
		if err != nil {
			return count, err
		}
		row, err := encodeEntry(id, artifactEntry, int64(count+len(newRows)), artifact.ID, artifact)
		if err != nil {
			return count, err
		}
		row.Body, row.BlobID = body, artifact.BlobID
		newRows = append(newRows, row)
		saved[artifact.ID] = true
	}
	return count + len(newRows), insertEntries(ctx, coll, newRows)
}

func (r *RunsRepo) prepareArtifact(ctx context.Context, artifact *domain.Artifact) ([]byte, error) {
	body := []byte(artifact.Content)
	artifact.Content = ""
	if artifact.BlobID != "" {
		blob, err := r.ArtifactBlob(ctx, artifact.RunID, artifact.BlobID)
		if err != nil {
			return nil, err
		}
		if (artifact.SHA256 != "" && artifact.SHA256 != blob.SHA256) ||
			(artifact.Size != 0 && artifact.Size != blob.Size) {
			return nil, errors.New("artifact metadata does not match its published blob")
		}
		artifact.Size, artifact.SHA256 = blob.Size, blob.SHA256
		return nil, nil
	}
	if len(body) > domain.MaxInlineRunnerArtifactBytes || !utf8.Valid(body) {
		manifest, err := r.storeArtifactBytes(ctx, artifactBlobID{RunID: artifact.RunID, BlobID: artifact.ID}, body)
		if err != nil {
			return nil, err
		}
		if manifest.Size != int64(len(body)) || manifest.Digest != digestBytes(body) {
			return nil, errors.New("artifact body conflicts with an existing blob")
		}
		artifact.Size, artifact.SHA256, artifact.BlobID = manifest.Size, manifest.Digest, manifest.ID.BlobID
		return nil, nil
	}
	artifact.Size, artifact.SHA256 = int64(len(body)), digestBytes(body)
	return body, nil
}

func appendObservations[T any](ctx context.Context, coll *mongo.Collection, id, kind string, cursor int64,
	items []T, identity func(T) (int64, string),
) (int64, error) {
	next := cursor
	newRows := make([]runEntry, 0, len(items))
	for _, item := range items {
		sequence, key := identity(item)
		if sequence <= cursor {
			continue
		}
		row, err := encodeEntry(id, kind, sequence, key, item)
		if err != nil {
			return cursor, err
		}
		newRows = append(newRows, row)
		next = max(sequence, next)
	}
	return next, insertEntries(ctx, coll, newRows)
}

func encodeEntry(id, kind string, position int64, key string, value any) (runEntry, error) {
	data, err := json.Marshal(value)
	return runEntry{RunID: id, Kind: kind, Position: position, Key: key, Payload: data, Timeline: timelineFor(value)}, err
}

func insertEntries(ctx context.Context, coll *mongo.Collection, entries []runEntry) error {
	if len(entries) == 0 {
		return nil
	}
	_, err := coll.InsertMany(ctx, entries)
	return err
}

func runKindFilter(id, kind string) bson.D {
	return bson.D{{Key: "run_id", Value: id}, {Key: "kind", Value: kind}}
}
