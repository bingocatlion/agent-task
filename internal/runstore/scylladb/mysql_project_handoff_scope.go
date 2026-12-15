// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func (target *mySQLScyllaTarget) verifyHandoffProjection(ctx context.Context, intent MySQLScyllaProjectMigration,
	snapshot executionstorage.MySQLMongoProjectSnapshot,
) error {
	projection, err := projectMySQLScyllaStage(intent, snapshot)
	if err != nil {
		return err
	}
	// The stage receipt alone does not establish provenance for mutable
	// native graph bytes. Rebuild those bytes from the original export.
	for _, command := range projection.commands {
		actualGraph, actualHeader, err := target.readGraphBytes(ctx, command.address)
		if err != nil {
			return err
		}
		if command.state != commandActive {
			if len(actualGraph) != 0 || len(actualHeader) != 0 {
				return errors.New("ScyllaDB terminal dispatch contains an unexpected native graph")
			}
			continue
		}
		graph, err := encodeRunGraphProjection(command.run, true)
		if err != nil {
			return err
		}
		header, err := encodeRunHeader(command.run)
		if err != nil || !bytes.Equal(actualGraph, graph) || !bytes.Equal(actualHeader, header) {
			return errors.New("ScyllaDB native Run graph differs from the original frozen export")
		}
	}
	counts := snapshot.Plan.Counts
	expected := map[string]int{
		projectTable: 1, accountsTable: 0, workflowTable: counts.WorkflowIDs + counts.WorkflowRevisions,
		runCommandTable:      len(projection.commands),
		mySQLStageClaimTable: 1, mySQLRunPublicationTable: 1,
		mySQLStageRowsTable: len(snapshot.ProofRows) + counts.Logs + counts.Telemetry,
		artifactBlobTable:   len(projection.artifacts), artifactChunkTable: 0,
	}
	for _, account := range snapshot.Accounts {
		if account.Exists {
			expected[accountsTable]++
		}
	}
	if snapshot.IssueID != "" {
		expected[issueContentTable] = 1
	}
	if snapshot.Plan.Version == executionstorage.MySQLMongoIssueDispatchExportVersion {
		for _, anchor := range snapshot.IssueDispatchAnchors {
			if anchor.Exists {
				var issue domain.Issue
				if err := json.Unmarshal(anchor.Payload, &issue); err != nil {
					return errMySQLRunImportInvalid
				}
				expected[issueContentTable]++
				expected[issueIndexTable] += 2
				if issue.Number > 0 {
					expected[issueCounterTable] = 1
				}
			}
		}
	}
	buckets := make(map[runIndexPartition]bool)
	for _, command := range projection.commands {
		if command.mySQLOrigin.OriginalRunID != "" {
			expected[mySQLRunAliasTable]++
		}
		if command.state == commandActive {
			shard, valid := runIndexShard(command.address, runIndexGlobalShards)
			ns, dated := runCreatedAtNS(command.run)
			if !valid || !dated {
				return errMySQLRunImportInvalid
			}
			month := runIndexMonth(ns)
			expected[runIndexTable] += 2
			buckets[runIndexPartition{scope: runIndexGlobal, shard: shard, month: month}] = true
			buckets[runIndexPartition{scope: runIndexProjectPrefix + intent.ProjectID, shard: shard % runIndexProjectShards, month: month}] = true
		}
	}
	expected[runIndexBucketsTable] = len(buckets)
	for _, artifact := range projection.artifacts {
		expected[artifactChunkTable] += len(artifact.Chunks)
	}
	for _, release := range releaseTables {
		for _, table := range release {
			if table.name == catalogHistoryTable || table.name == mySQLHandoffTable {
				// The separate audited ledger and terminal LWT have their
				// own consistency and exact-identity checks.
				continue
			}
			if err := target.checkHandoffTableCount(ctx, table, expected[table.name]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (target *mySQLScyllaTarget) checkHandoffTableCount(ctx context.Context, table catalogTable, want int) error {
	var firstKey string
	for name, column := range table.columns {
		if column.kind == "partition_key" && column.position == 0 {
			firstKey = name
			break
		}
	}
	if firstKey == "" {
		return errors.New("could not enumerate the bounded ScyllaDB handoff catalog")
	}
	query := "SELECT " + firstKey + " FROM " + qualifiedTable(target.candidate.Administrator.Keyspace, table.name) + " LIMIT ?"
	rows := target.runs.query(ctx, query, want+1).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
	count := 0
	for row := map[string]any{}; rows.MapScan(row); row = map[string]any{} {
		count++
	}
	if err := rows.Close(); err != nil || count != want {
		return fmt.Errorf("ScyllaDB candidate table %s differs from the one-project handoff scope", table.name)
	}
	return nil
}
