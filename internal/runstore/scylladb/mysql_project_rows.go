// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	mySQLProofKind        = "proof"
	maxMySQLProofRowBytes = 8 << 20
	maxMySQLProofBytes    = 32 << 20
)

func (target *mySQLScyllaTarget) rowTable() string {
	return qualifiedTable(target.candidate.Administrator.Keyspace, mySQLStageRowsTable)
}

func (target *mySQLScyllaTarget) stageProofRows(ctx context.Context, batch gocql.UUID, rows []executionstorage.MySQLMongoProofRow) error {
	return target.stageVersionedProofRows(ctx, batch, executionstorage.MySQLMongoProjectExportVersion, rows)
}

func (target *mySQLScyllaTarget) stageVersionedProofRows(ctx context.Context, batch gocql.UUID, version int, rows []executionstorage.MySQLMongoProofRow) error {
	return visitMySQLStageProofRows(version, rows, func(kind string, position int64, id string, data []byte) error {
		return target.stageRow(ctx, batch, kind, position, id, data)
	})
}

func visitMySQLStageProofRows(version int, rows []executionstorage.MySQLMongoProofRow,
	visit func(kind string, position int64, id string, data []byte) error,
) error {
	for i, row := range rows {
		coordinate, err := json.Marshal([2]string{row.Kind, row.ID})
		if err != nil {
			return err
		}
		if err := visit(mySQLProofKind, int64(i), string(coordinate), row.Encoded); err != nil {
			return err
		}
		if row.Kind == "log" || row.Kind == "telemetry" {
			runID, position, payload, err := decodeMySQLTimelineProof(version, row)
			if err != nil {
				return err
			}
			kind := mySQLTimelineKind(version, row.Kind, runID)
			if err := visit(kind, position, runID, payload); err != nil {
				return err
			}
		}
	}
	return nil
}

// Version 2 export proof frames the original Run ID before row-local IDs.
func mySQLProofRunCoordinate(id string) (string, string, bool) {
	length, value, ok := strings.Cut(id, ":")
	n, err := strconv.Atoi(length)
	if !ok || err != nil || n <= 0 || n > len(value) || strconv.Itoa(n) != length || !validMySQLRunID(value[:n]) {
		return "", "", false
	}
	return value[:n], value[n:], true
}

// decodeMySQLTimelineProof requires both v2 coordinates to name the same
// original Run. V1 retains its original position and payload tuple.
func decodeMySQLTimelineProof(version int, row executionstorage.MySQLMongoProofRow) (string, int64, []byte, error) {
	runID := row.ID
	var position int64
	var payload []byte
	var err error
	if version == executionstorage.MySQLMongoIssueDispatchExportVersion {
		id, suffix, valid := mySQLProofRunCoordinate(row.ID)
		var encodedRun string
		err = mySQLTuple(row.Encoded, &encodedRun, &position, &payload)
		if !valid || id != suffix || encodedRun != id {
			return "", 0, nil, errMySQLRunImportInvalid
		}
		runID = id
	} else {
		err = mySQLTuple(row.Encoded, &position, &payload)
	}
	if err != nil || position <= 0 || len(payload) == 0 {
		return "", 0, nil, errMySQLRunImportInvalid
	}
	return runID, position, payload, nil
}

func mySQLTimelineKind(version int, kind, runID string) string {
	if version == executionstorage.MySQLMongoIssueDispatchExportVersion {
		return kind + ":" + runID
	}
	return kind
}

func (target *mySQLScyllaTarget) stageRow(ctx context.Context, batch gocql.UUID, kind string, position int64,
	id string, data []byte,
) error {
	table := target.rowTable()
	digest := artifactDigest(data)
	query := "INSERT INTO " + table + " (batch_id,kind,position,source_id,data,digest) VALUES (?,?,?,?,?,?) IF NOT EXISTS"
	return target.insertExact(ctx, query, func(ctx context.Context) (bool, error) {
		var storedID, storedDigest string
		var storedData []byte
		read := "SELECT source_id,data,digest FROM " + table + " WHERE batch_id=? AND kind=? AND position=?"
		err := target.runs.query(ctx, read, batch, kind, position).Consistency(gocql.LocalSerial).Scan(&storedID, &storedData, &storedDigest)
		return storedID == id && storedDigest == digest && bytes.Equal(storedData, data), err
	}, batch, kind, position, id, data, digest)
}

func (target *mySQLScyllaTarget) readProofRows(ctx context.Context, batch gocql.UUID, count int) ([]executionstorage.MySQLMongoProofRow, error) {
	if count <= 0 || count > mySQLStageMaxRows {
		return nil, errMySQLRunImportInvalid
	}
	query := "SELECT position,source_id,data,digest FROM " + target.rowTable() +
		" WHERE batch_id=? AND kind=? ORDER BY position ASC LIMIT ?"
	rows := target.runs.query(ctx, query, batch, mySQLProofKind, count+1).Consistency(gocql.LocalQuorum).PageSize(32).Iter()
	var position int64
	var id, digest string
	var data []byte
	out := make([]executionstorage.MySQLMongoProofRow, 0, count)
	var totalBytes int
	for rows.Scan(&position, &id, &data, &digest) {
		var coordinate [2]string
		totalBytes += len(data)
		if len(out) == count || len(data) > maxMySQLProofRowBytes || totalBytes > maxMySQLProofBytes ||
			position != int64(len(out)) || json.Unmarshal([]byte(id), &coordinate) != nil ||
			coordinate[0] == "" || artifactDigest(data) != digest {
			return nil, errors.Join(errMySQLRunImportInvalid, rows.Close())
		}
		out = append(out, executionstorage.MySQLMongoProofRow{Kind: coordinate[0], ID: coordinate[1], Encoded: bytes.Clone(data)})
	}
	if err := rows.Close(); err != nil || len(out) != count {
		return nil, errMySQLRunImportInvalid
	}
	return out, nil
}

func (target *mySQLScyllaTarget) verifyTimelineRows(ctx context.Context, batch gocql.UUID, version int, run domain.Run,
	proof []executionstorage.MySQLMongoProofRow,
) error {
	for _, kind := range []string{"log", "telemetry"} {
		expected := make(map[int64][]byte)
		for _, row := range proof {
			if row.Kind != kind {
				continue
			}
			id, position, payload, err := decodeMySQLTimelineProof(version, row)
			if err != nil || id != run.ID || expected[position] != nil ||
				!validMySQLTimelinePayload(kind, run, position, payload) {
				return errMySQLRunImportInvalid
			}
			expected[position] = payload
		}
		query := "SELECT position,source_id,data,digest FROM " + target.rowTable() + " WHERE batch_id=? AND kind=? LIMIT ?"
		rows := target.runs.query(ctx, query, batch, mySQLTimelineKind(version, kind, run.ID), len(expected)+1).Consistency(gocql.LocalQuorum).PageSize(32).Iter()
		var position int64
		var sourceID, digest string
		var data []byte
		for rows.Scan(&position, &sourceID, &data, &digest) {
			if sourceID != run.ID || expected[position] == nil || !bytes.Equal(expected[position], data) || digest != artifactDigest(data) {
				return errors.Join(errMySQLRunImportInvalid, rows.Close())
			}
			delete(expected, position)
		}
		if err := rows.Close(); err != nil || len(expected) != 0 {
			return errMySQLRunImportInvalid
		}
	}
	return nil
}

func validMySQLTimelinePayload(kind string, run domain.Run, position int64, payload []byte) bool {
	if position <= 0 || len(payload) == 0 {
		return false
	}
	if kind == "log" {
		var log domain.LogRecord
		return position <= run.LogSequence && json.Unmarshal(payload, &log) == nil && log.Sequence == position &&
			(log.Context.RunID == "" || log.Context.RunID == run.ID) &&
			(log.Context.ProjectID == "" || log.Context.ProjectID == run.ExecutionContext.ProjectID)
	}
	var event domain.TelemetryEvent
	return kind == "telemetry" && position <= run.TelemetrySequence &&
		json.Unmarshal(payload, &event) == nil && event.Sequence == position &&
		(event.RunID == "" || event.RunID == run.ID) &&
		(event.Context.RunID == "" || event.Context.RunID == run.ID) &&
		(event.Context.ProjectID == "" || event.Context.ProjectID == run.ExecutionContext.ProjectID)
}

func (target *mySQLScyllaTarget) artifactStore() ArtifactsRepo {
	keyspace := target.candidate.Administrator.Keyspace
	return ArtifactsRepo{runs: target.runs, blobs: qualifiedTable(keyspace, artifactBlobTable), chunks: qualifiedTable(keyspace, artifactChunkTable)}
}

func (target *mySQLScyllaTarget) stageArtifact(ctx context.Context, runID string, item mySQLStageArtifact) error {
	artifacts := target.artifactStore()
	for sequence, data := range item.Chunks {
		digest := artifactDigest(data)
		query := "INSERT INTO " + artifacts.chunks + " (upload_id,sequence,data,digest) VALUES (?,?,?,?) IF NOT EXISTS"
		if err := target.insertExact(ctx, query, func(ctx context.Context) (bool, error) {
			var stored []byte
			var savedDigest string
			read := "SELECT data,digest FROM " + artifacts.chunks + " WHERE upload_id=? AND sequence=?"
			err := target.runs.query(ctx, read, item.Upload, sequence).Consistency(gocql.LocalSerial).Scan(&stored, &savedDigest)
			return bytes.Equal(data, stored) && savedDigest == digest, err
		}, item.Upload, sequence, data, digest); err != nil {
			return err
		}
	}
	query := "INSERT INTO " + artifacts.blobs + " (artifact_key,run_id,blob_id,upload_id,size,chunks,digest) VALUES (?,?,?,?,?,?,?) IF NOT EXISTS"
	return target.insertExact(ctx, query, func(ctx context.Context) (bool, error) {
		row, err := artifacts.manifestAt(ctx, item.Key, runID, item.BlobID, gocql.LocalSerial)
		return row.upload == item.Upload && row.size == item.Size && row.chunks == len(item.Chunks) && row.digest == item.SHA256, err
	}, item.Key, runID, item.BlobID, item.Upload, item.Size, len(item.Chunks), item.SHA256)
}

func (target *mySQLScyllaTarget) verifyArtifact(ctx context.Context, intent MySQLScyllaProjectMigration,
	runID string, artifact domain.Artifact,
) (artifactManifest, error) {
	store := target.artifactStore()
	key := artifactAddress(runID, artifact.BlobID)
	if artifact.BlobID == "" {
		key = mySQLInlineArtifactAddress(runID, artifact.ID)
	}
	row, err := store.manifestAt(ctx, key, runID, artifact.BlobID, gocql.LocalQuorum)
	expectedUpload := mySQLStageUUID(intent.batchUUID().String(), intent.SourceSHA256, "artifact", key)
	if err != nil || row.upload != expectedUpload || row.size != artifact.Size || row.digest != artifact.SHA256 {
		return artifactManifest{}, errMySQLRunImportInvalid
	}
	query := "SELECT sequence,data,digest FROM " + store.chunks + " WHERE upload_id=? ORDER BY sequence ASC LIMIT ?"
	rows := target.runs.query(ctx, query, row.upload, row.chunks+1).Consistency(gocql.LocalQuorum).PageSize(2).Iter()
	var sequence, count int
	var part []byte
	var digest string
	whole := sha256.New()
	for rows.Scan(&sequence, &part, &digest) {
		size := min(int64(runstore.ArtifactChunkBytes), row.size-int64(count)*runstore.ArtifactChunkBytes)
		if sequence != count || count >= row.chunks || int64(len(part)) != size || artifactDigest(part) != digest {
			return artifactManifest{}, errors.Join(errMySQLRunImportInvalid, rows.Close())
		}
		_, _ = whole.Write(part)
		count++
	}
	if err := rows.Close(); err != nil || count != row.chunks || hex.EncodeToString(whole.Sum(nil)) != row.digest {
		return artifactManifest{}, errMySQLRunImportInvalid
	}
	return row, nil
}
