// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func (target *mySQLScyllaTarget) digestNative(ctx context.Context, receipt MySQLScyllaProjectReceipt,
	proof []executionstorage.MySQLMongoProofRow,
) (map[string]string, string, error) {
	intent := receipt.MySQLScyllaProjectMigration
	v2 := receipt.Version == executionstorage.MySQLMongoIssueDispatchExportVersion
	sha := sha256.New()
	writer := json.NewEncoder(sha)
	if v2 {
		if err := writer.Encode([]any{"mysql-scylladb-native-v2", intent, receipt.NativeIssueDispatchSHA256}); err != nil {
			return nil, "", err
		}
	} else if err := writer.Encode([]any{"mysql-scylladb-native-v1", intent}); err != nil {
		return nil, "", err
	}
	manifest := make(map[string]string)
	roots := make(map[string]domain.Run)
	var counts executionstorage.MySQLMongoProjectCounts
	saveCommand := func(command runCommand) error {
		if _, exists := manifest[command.address]; exists {
			return errMySQLRunImportInvalid
		}
		graph, header, err := target.readGraphBytes(ctx, command.address)
		if err != nil {
			return err
		}
		digest := mySQLDispatchIdentityDigest(command)
		manifest[command.address] = digest
		if err := writer.Encode([]any{command.address, digest, artifactDigest(graph), artifactDigest(header)}); err != nil {
			return err
		}
		if command.state == commandActive {
			if _, exists := roots[command.run.ID]; exists {
				return errMySQLRunImportInvalid
			}
			expected, err := encodeRunHeader(command.run)
			if err != nil || !bytes.Equal(expected, header) {
				return errMySQLRunImportInvalid
			}
			if err := target.verifyRunIndexes(ctx, command); err != nil {
				return err
			}
			roots[command.run.ID] = command.run
		} else if len(graph) != 0 || len(header) != 0 {
			return errMySQLRunImportInvalid
		}
		return nil
	}
	var rootIDs []string
	seenRoots := make(map[string]bool)
	timeline := make(map[string][]executionstorage.MySQLMongoProofRow)
	nodeCounts, eventCounts, artifactCounts := make(map[string]int), make(map[string]int), make(map[string]int)
	for _, entry := range proof {
		runID := receipt.OriginalRunID
		if v2 {
			switch entry.Kind {
			case "run", "node", "event", "log", "telemetry", "artifact", "artifact_chunk":
				id, suffix, ok := mySQLProofRunCoordinate(entry.ID)
				if !ok || (entry.Kind == "run" || entry.Kind == "log" || entry.Kind == "telemetry") && suffix != id ||
					entry.Kind != "run" && !seenRoots[id] {
					return nil, "", errMySQLRunImportInvalid
				}
				runID = id
			}
		}
		switch entry.Kind {
		case "dispatch":
			command, err := target.verifyDispatch(ctx, entry, intent, receipt.Version)
			if err != nil {
				return nil, "", err
			}
			if err := saveCommand(command); err != nil {
				return nil, "", err
			}
			switch command.state {
			case commandActive:
				counts.PresentDispatches++
			case commandDeleted:
				counts.DeletedDispatches++
			case commandSealed:
				counts.SealedDispatches++
			}
		case "run":
			if !v2 {
				continue
			}
			if seenRoots[runID] || len(rootIDs) == 0 && runID != receipt.OriginalRunID {
				return nil, "", errMySQLRunImportInvalid
			}
			seenRoots[runID] = true
			rootIDs = append(rootIDs, runID)
			if _, exists := roots[runID]; !exists {
				command, err := target.verifyUnkeyedMySQLRun(ctx, intent, runID)
				if err != nil {
					return nil, "", err
				}
				if err := saveCommand(command); err != nil {
					return nil, "", err
				}
			}
			counts.RootRuns++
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
			nodeCounts[runID]++
			counts.Nodes++
		case "event":
			eventCounts[runID]++
			counts.Events++
		case "log":
			timeline[runID] = append(timeline[runID], entry)
			counts.Logs++
		case "telemetry":
			timeline[runID] = append(timeline[runID], entry)
			counts.Telemetry++
		case "artifact":
			artifactCounts[runID]++
			counts.Artifacts++
		case "issue_dispatch_attempt":
			counts.IssueDispatchAttempts++
		case "issue_dispatch_task":
			counts.IssueDispatchTasks++
		}
	}
	if !v2 {
		rootIDs = []string{receipt.OriginalRunID}
	}
	// Report history belongs to the immutable source proof. It is checked
	// against the approved digest and typed coverage before native readback.
	nativeCounts := receipt.Counts
	if receipt.ReportHistory {
		nativeCounts.MRHistoryRows = 0
		nativeCounts.MRRepositoryAnchors = 0
		nativeCounts.InsightHistoryRows = 0
		nativeCounts.IssueRosterRows = 0
	}
	if counts != nativeCounts || len(roots) != len(rootIDs) || !slices.IsSorted(rootIDs) {
		return nil, "", errMySQLRunImportInvalid
	}
	for _, id := range rootIDs {
		root, exists := roots[id]
		if !exists || nodeCounts[id] != len(root.Nodes) || eventCounts[id] != len(root.Events) || artifactCounts[id] != len(root.Artifacts) {
			return nil, "", errMySQLRunImportInvalid
		}
		if err := target.verifyTimelineRows(ctx, intent.batchUUID(), receipt.Version, root, timeline[id]); err != nil {
			return nil, "", err
		}
		for _, item := range root.Artifacts {
			row, err := target.verifyArtifact(ctx, intent, root.ID, item)
			if err != nil {
				return nil, "", err
			}
			fields := []any{item.ID, row.blobID, row.upload.String(), row.size, row.chunks, row.digest}
			if v2 {
				fields = append([]any{root.ID}, fields...)
			}
			if err := writer.Encode(fields); err != nil {
				return nil, "", err
			}
		}
	}
	return manifest, hex.EncodeToString(sha.Sum(nil)), nil
}

func (target *mySQLScyllaTarget) verifyStageIssueDispatch(ctx context.Context, receipt MySQLScyllaProjectReceipt,
	proof []executionstorage.MySQLMongoProofRow,
) error {
	digest, err := target.verifyMySQLIssueDispatchLedger(ctx, receipt, proof)
	if err != nil {
		return err
	}
	if digest != receipt.NativeIssueDispatchSHA256 {
		return errors.New("ScyllaDB original Issue dispatch ledger changed after staging")
	}
	return nil
}

func (target *mySQLScyllaTarget) verifyUnkeyedMySQLRun(ctx context.Context, intent MySQLScyllaProjectMigration,
	id string,
) (runCommand, error) {
	command, err := target.runs.readCommand(ctx, mySQLUnkeyedRunAddress(intent.ProjectID, id))
	if err != nil {
		return runCommand{}, err
	}
	batch := intent.batchUUID()
	origin := command.mySQLOrigin
	ns, valid := exactMySQLHistoryTime(command.run.CreatedAt)
	if origin == nil || !origin.Unkeyed || origin.Version != mySQLProjectOriginVersion || origin.OriginalRunID != id ||
		origin.BatchID != batch || origin.SourceIdentitySHA256 != intent.SourceIdentitySHA256 || origin.SourceSHA256 != intent.SourceSHA256 ||
		command.projectID != intent.ProjectID || command.operation != mySQLStageUUID(batch.String(), intent.SourceSHA256, "unkeyed-run", id) ||
		!valid || origin.CreatedAtNS != ns {
		return runCommand{}, errMySQLRunImportInvalid
	}
	alias, err := target.runs.readMySQLRunAlias(ctx, id)
	if err != nil || !alias.matches(command, id) {
		return runCommand{}, errMySQLRunImportInvalid
	}
	return command, nil
}

func (target *mySQLScyllaTarget) verifyDispatch(ctx context.Context, entry executionstorage.MySQLMongoProofRow,
	intent MySQLScyllaProjectMigration, version int,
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
	if origin == nil || origin.Unkeyed || origin.Version != version || origin.BatchID != batch || origin.SourceIdentitySHA256 != intent.SourceIdentitySHA256 ||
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
