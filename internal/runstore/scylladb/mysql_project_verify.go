// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func (target *mySQLScyllaTarget) digestNative(ctx context.Context, receipt MySQLScyllaProjectReceipt,
	proof []executionstorage.MySQLMongoProofRow,
) (map[string]string, string, error) {
	intent := receipt.MySQLScyllaProjectMigration
	sha := sha256.New()
	writer := json.NewEncoder(sha)
	if err := writer.Encode([]any{"mysql-scylladb-native-v1", intent}); err != nil {
		return nil, "", err
	}
	manifest := make(map[string]string)
	var root domain.Run
	var counts executionstorage.MySQLMongoProjectCounts
	for _, entry := range proof {
		switch entry.Kind {
		case "dispatch":
			command, err := target.verifyDispatch(ctx, entry, intent)
			if err != nil {
				return nil, "", err
			}
			if _, exists := manifest[command.address]; exists {
				return nil, "", errMySQLRunImportInvalid
			}
			graph, header, err := target.readGraphBytes(ctx, command.address)
			if err != nil {
				return nil, "", err
			}
			digest := mySQLDispatchIdentityDigest(command)
			manifest[command.address] = digest
			if err := writer.Encode([]any{command.address, digest, artifactDigest(graph), artifactDigest(header)}); err != nil {
				return nil, "", err
			}
			switch command.state {
			case commandActive:
				if root.ID != "" || command.run.ID != receipt.OriginalRunID {
					return nil, "", errMySQLRunImportInvalid
				}
				expected, err := encodeRunHeader(command.run)
				if err != nil || !bytes.Equal(expected, header) {
					return nil, "", errMySQLRunImportInvalid
				}
				if err := target.verifyRunIndexes(ctx, command); err != nil {
					return nil, "", err
				}
				root = command.run
				counts.PresentDispatches++
			case commandDeleted:
				counts.DeletedDispatches++
			case commandSealed:
				counts.SealedDispatches++
			}
		case "project":
			var project executionstorage.MySQLMigrationProjectEvidence
			var raw []byte
			if mySQLTuple(entry.Encoded, &project, &raw) != nil {
				return nil, "", errMySQLRunImportInvalid
			}
			counts.ProjectMembers = len(project.Members)
		case "workflow":
			counts.WorkflowIDs++
		case "workflow_revision":
			counts.WorkflowRevisions++
		case "node":
			counts.Nodes++
		case "event":
			counts.Events++
		case "log":
			counts.Logs++
		case "telemetry":
			counts.Telemetry++
		case "artifact":
			counts.Artifacts++
		}
	}
	if root.ID == "" || counts != receipt.Counts || counts.Nodes != len(root.Nodes) || counts.Events != len(root.Events) ||
		counts.Artifacts != len(root.Artifacts) {
		return nil, "", errMySQLRunImportInvalid
	}
	if err := target.verifyTimelineRows(ctx, intent.batchUUID(), root, proof); err != nil {
		return nil, "", err
	}
	for _, item := range root.Artifacts {
		row, err := target.verifyArtifact(ctx, intent, root.ID, item)
		if err != nil {
			return nil, "", err
		}
		if err := writer.Encode([]any{item.ID, row.blobID, row.upload.String(), row.size, row.chunks, row.digest}); err != nil {
			return nil, "", err
		}
	}
	return manifest, hex.EncodeToString(sha.Sum(nil)), nil
}

func (target *mySQLScyllaTarget) verifyDispatch(ctx context.Context, entry executionstorage.MySQLMongoProofRow,
	intent MySQLScyllaProjectMigration,
) (runCommand, error) {
	var original executionstorage.MySQLMongoDispatch
	if mySQLTuple(entry.Encoded, &original) != nil || original.Key != entry.ID {
		return runCommand{}, errMySQLRunImportInvalid
	}
	id, err := RunIDForDispatch(intent.ProjectID, original.Key)
	if err != nil {
		return runCommand{}, err
	}
	address, err := commandAddress(id)
	if err != nil {
		return runCommand{}, err
	}
	command, err := target.runs.readCommand(ctx, address)
	if err != nil {
		return runCommand{}, err
	}
	origin := command.mySQLOrigin
	batch := intent.batchUUID()
	if origin == nil || origin.BatchID != batch || origin.SourceIdentitySHA256 != intent.SourceIdentitySHA256 ||
		origin.SourceSHA256 != intent.SourceSHA256 || command.projectID != intent.ProjectID || command.key != original.Key ||
		origin.OriginalRunID != original.RunID || !time.Unix(0, origin.CreatedAtNS).Equal(original.CreatedAt) ||
		command.fingerprint != original.Fingerprint ||
		command.operation != mySQLStageUUID(batch.String(), intent.SourceSHA256, "dispatch", original.Key) ||
		original.Disposition == "present" && command.state != commandActive ||
		original.Disposition == "sealed" && command.state != commandSealed ||
		original.Disposition == "deleted" && command.state != commandDeleted ||
		original.Disposition != "present" && original.Disposition != "sealed" && original.Disposition != "deleted" {
		return runCommand{}, errMySQLRunImportInvalid
	}
	if original.RunID != "" {
		alias, err := target.runs.readMySQLRunAlias(ctx, original.RunID)
		if err != nil || !alias.matches(command, original.RunID) {
			return runCommand{}, errMySQLRunImportInvalid
		}
	}
	return command, nil
}

func (target *mySQLScyllaTarget) verifyRunIndexes(ctx context.Context, command runCommand) error {
	r := target.runs
	created, dated := runCreatedAtNS(command.run)
	shard, valid := runIndexShard(command.address, runIndexGlobalShards)
	if !dated || !valid {
		return errMySQLRunImportInvalid
	}
	for _, partition := range []runIndexPartition{
		{scope: runIndexProjectPrefix + command.projectID, shard: shard % runIndexProjectShards},
		{scope: runIndexGlobal, shard: shard},
	} {
		month := runIndexMonth(created)
		var gotMonth int
		query := "SELECT month FROM " + r.indexBuckets + " WHERE scope=? AND shard=? AND month=?"
		if err := r.query(ctx, query, partition.scope, partition.shard, month).Consistency(gocql.LocalQuorum).Scan(&gotMonth); err != nil || gotMonth != month {
			return errors.New("ScyllaDB MySQL run index lost its original time bucket")
		}
		var gotAddress string
		query = "SELECT command_id FROM " + r.index + " WHERE scope=? AND shard=? AND month=? AND created_at_ns=? AND command_id=?"
		if err := r.query(ctx, query, partition.scope, partition.shard, month, created, command.address).
			Consistency(gocql.LocalQuorum).Scan(&gotAddress); err != nil || gotAddress != command.address {
			return errors.New("ScyllaDB MySQL run index lost its original command address")
		}
	}
	return nil
}
