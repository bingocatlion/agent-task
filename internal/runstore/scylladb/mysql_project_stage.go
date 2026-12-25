// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const mySQLScyllaStageKind = "mysql-scylladb-project-stage"

var mySQLStageBatchPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

type MySQLScyllaProjectMigration struct {
	BatchID              string `json:"batchId"`
	ProjectID            string `json:"projectId"`
	SourceIdentitySHA256 string `json:"sourceIdentitySha256"`
	SourceSHA256         string `json:"sourceSha256"`
	TargetIdentitySHA256 string `json:"targetIdentitySha256"`
	ReportHistory        bool   `json:"reportHistory,omitempty"`
}

type MySQLScyllaProjectReceipt struct {
	Kind    string `json:"kind"`
	Version int    `json:"version"`
	MySQLScyllaProjectMigration
	OriginalRunID             string                                   `json:"originalRunId"`
	Counts                    executionstorage.MySQLMongoProjectCounts `json:"counts"`
	ProofRowCount             int                                      `json:"proofRowCount"`
	NativeSHA256              string                                   `json:"nativeSha256"`
	NativeIssueDispatchSHA256 string                                   `json:"nativeIssueDispatchSha256,omitempty"`
	CompletedAt               time.Time                                `json:"completedAt"`
	TargetWriteAuthorized     bool                                     `json:"targetWriteAuthorized"`
}

func (receipt MySQLScyllaProjectReceipt) validExportVersion() bool {
	switch receipt.Version {
	case executionstorage.MySQLMongoProjectExportVersion:
		return validMySQLRunID(receipt.OriginalRunID) && receipt.NativeIssueDispatchSHA256 == "" &&
			receipt.Counts.RootRuns == 0 && receipt.Counts.IssueDispatchAttempts == 0 && receipt.Counts.IssueDispatchTasks == 0
	case executionstorage.MySQLMongoIssueDispatchExportVersion:
		return validMySQLHistorySHA256(receipt.NativeIssueDispatchSHA256) && receipt.Counts.RootRuns >= 0 &&
			receipt.Counts.IssueDispatchAttempts > 0 && receipt.Counts.IssueDispatchTasks >= 0 &&
			(receipt.Counts.RootRuns == 0 && receipt.OriginalRunID == "" || receipt.Counts.RootRuns > 0 && validMySQLRunID(receipt.OriginalRunID))
	default:
		return false
	}
}

var errMySQLStageConflict = errors.New("ScyllaDB candidate already has a conflicting MySQL import identity or data row")

// MySQLScyllaReportExportHistory is the archive profile shared by planning
// and staging. A disabled profile preserves the original project export.
func MySQLScyllaReportExportHistory(enabled bool) executionstorage.MySQLMongoOfflineHistory {
	return executionstorage.MySQLMongoOfflineHistory{
		MRRepositoryAnchors: enabled,
		Insight:             enabled,
		IssueReportHistory:  enabled,
	}
}

func (receipt MySQLScyllaProjectReceipt) verifyReportHistory(rows []executionstorage.MySQLMongoProofRow) error {
	if !receipt.ReportHistory {
		return nil
	}
	_, err := receipt.readReportHistory(rows)
	return err
}

func (receipt MySQLScyllaProjectReceipt) readReportHistory(rows []executionstorage.MySQLMongoProofRow) (executionstorage.MySQLMongoProjectHistory, error) {
	var zero executionstorage.MySQLMongoProjectHistory
	if !receipt.ReportHistory {
		return zero, errors.New("ScyllaDB stage does not contain a verified report archive")
	}
	history, err := executionstorage.ReadMySQLMongoProjectHistory(executionstorage.MySQLMongoHistoryProof{
		ProjectID:               receipt.ProjectID,
		ProjectVersion:          receipt.Version,
		SourceSHA256:            receipt.SourceSHA256,
		MRVersion:               executionstorage.MySQLMongoMRRepositoryAnchorsVersion,
		MRRowCount:              receipt.Counts.MRHistoryRows,
		MRRepositoryAnchorCount: receipt.Counts.MRRepositoryAnchors,
		InsightVersion:          executionstorage.MySQLMongoInsightHistoryVersion,
		InsightRowCount:         receipt.Counts.InsightHistoryRows,
		IssueRosterVersion:      executionstorage.MySQLMongoIssueReportHistoryVersion,
		IssueRosterRowCount:     receipt.Counts.IssueRosterRows,
	}, rows)
	if err != nil {
		return zero, fmt.Errorf("verify ScyllaDB MySQL report history: %w", err)
	}
	for _, row := range rows {
		exists := true
		switch row.Kind {
		case "issue_scope":
			var projectID string
			if mySQLTuple(row.Encoded, &projectID) != nil || projectID != receipt.ProjectID {
				return zero, errMySQLScyllaAnchors
			}
		case "issue_dispatch_anchor":
			var anchor executionstorage.MySQLIssueDispatchAnchor
			var payload []byte
			if mySQLTuple(row.Encoded, &anchor, &payload) != nil || anchor.ID != row.ID {
				return zero, errMySQLScyllaAnchors
			}
			exists = anchor.Exists
		default:
			continue
		}
		if _, found := slices.BinarySearch(history.IssueIDs, row.ID); found != exists {
			return zero, errors.New("ScyllaDB report history Issue roster differs from the frozen Issue scope")
		}
	}
	return history, nil
}

// Validate checks the exact batch and approved digests before opening either database.
func (intent MySQLScyllaProjectMigration) Validate() error {
	if !mySQLStageBatchPattern.MatchString(intent.BatchID) || !validProjectID(intent.ProjectID) ||
		!validMySQLHistorySHA256(intent.SourceIdentitySHA256) || !validMySQLHistorySHA256(intent.SourceSHA256) ||
		!validMySQLHistorySHA256(intent.TargetIdentitySHA256) {
		return errors.New("ScyllaDB import requires one exact project, batch, and approved source and candidate digests")
	}
	return nil
}

// StageMySQLScyllaProject opens the source only for an unpublished candidate.
// The opener is owned and closed by this operation.
func StageMySQLScyllaProject(ctx context.Context, candidate MySQLScyllaCandidate, password string, intent MySQLScyllaProjectMigration,
	openSource func(context.Context) (*sql.DB, error),
) (MySQLScyllaProjectReceipt, error) {
	if err := intent.Validate(); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	target, err := openMySQLScyllaTarget(ctx, candidate, intent.TargetIdentitySHA256, password, true)
	if err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	defer target.close()
	if receipt, err := target.verifyPublished(ctx, intent); err != nil || receipt.Kind != "" {
		return receipt, err
	}
	if _, err := target.checkClaim(ctx, intent); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	if openSource == nil {
		return MySQLScyllaProjectReceipt{}, errors.New("ScyllaDB staging requires a frozen MySQL source")
	}
	source, err := openSource(ctx)
	if err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	if source == nil {
		return MySQLScyllaProjectReceipt{}, errors.New("ScyllaDB migration source opener returned no MySQL connection")
	}
	defer source.Close()
	var receipt MySQLScyllaProjectReceipt
	err = executionstorage.WithFrozenMySQLMongoProjectExportWithHistory(ctx, source, intent.ProjectID,
		intent.SourceIdentitySHA256, intent.SourceSHA256, MySQLScyllaReportExportHistory(intent.ReportHistory), func(snapshot executionstorage.MySQLMongoProjectSnapshot,
			checkSource func(context.Context) error,
		) error {
			receipt, err = target.stage(ctx, intent, snapshot, checkSource)
			return err
		})
	return receipt, err
}

// VerifyMySQLScyllaProject recomputes proof and native state from the exact
// candidate using the independent SELECT-only login.
func VerifyMySQLScyllaProject(ctx context.Context, candidate MySQLScyllaCandidate, password string,
	intent MySQLScyllaProjectMigration,
) (MySQLScyllaProjectReceipt, error) {
	if err := intent.Validate(); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	target, err := openMySQLScyllaTarget(ctx, candidate, intent.TargetIdentitySHA256, password, false)
	if err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	defer target.close()
	receipt, err := target.verifyPublished(ctx, intent)
	if err == nil && receipt.Kind == "" {
		return MySQLScyllaProjectReceipt{}, errors.New("ScyllaDB import publication has not been committed")
	}
	return receipt, err
}

func (target *mySQLScyllaTarget) stage(ctx context.Context, intent MySQLScyllaProjectMigration,
	source executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error,
) (MySQLScyllaProjectReceipt, error) {
	projection, err := projectMySQLScyllaStage(intent, source)
	if err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	receipt := MySQLScyllaProjectReceipt{Kind: mySQLScyllaStageKind, Version: source.Plan.Version, MySQLScyllaProjectMigration: intent,
		OriginalRunID: projection.root.ID, Counts: source.Plan.Counts, ProofRowCount: len(source.ProofRows)}
	if err := receipt.verifyReportHistory(source.ProofRows); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	if source.Plan.Version == executionstorage.MySQLMongoIssueDispatchExportVersion {
		audit, err := AuditCatalog(ctx, target.runs.session, target.candidate.Administrator.Keyspace)
		if err != nil || audit.Version != audit.TargetVersion || !hasMySQLIssueDispatchCatalog(audit) {
			return MySQLScyllaProjectReceipt{}, errors.New("ScyllaDB Issue dispatch staging requires the audited v26 execution catalog")
		}
	}
	if err := target.verifyAnchors(ctx, intent.ProjectID, source.ProofRows); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	if err := checkSource(ctx); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	if err := target.checkOffline(ctx); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	if err := target.prepareClaim(ctx, intent); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	if receipt, err := target.verifyPublished(ctx, intent); err != nil || receipt.Kind != "" {
		return receipt, err
	}
	if err := target.checkOffline(ctx); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	if err := checkSource(ctx); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	if source.Plan.Version == executionstorage.MySQLMongoIssueDispatchExportVersion {
		if err := target.writeMySQLIssueDispatchLedger(ctx, source, intent); err != nil {
			return MySQLScyllaProjectReceipt{}, err
		}
	}
	if err := target.writeProjection(ctx, projection); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	batch := intent.batchUUID()
	if err := target.stageVersionedProofRows(ctx, batch, source.Plan.Version, source.ProofRows); err != nil {
		return MySQLScyllaProjectReceipt{}, fmt.Errorf("stage the original MySQL proof rows: %w", err)
	}
	proof, err := target.readProofRows(ctx, batch, len(source.ProofRows))
	if err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	digest, err := executionstorage.HashMySQLMongoProjectRowsForVersion(source.Plan.Version, proof)
	if err != nil || digest != intent.SourceSHA256 {
		return MySQLScyllaProjectReceipt{}, errors.New("ScyllaDB staged source proof differs from the approved MySQL digest")
	}
	if err := target.verifyAnchors(ctx, intent.ProjectID, proof); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	receipt.NativeIssueDispatchSHA256, err = target.verifyMySQLIssueDispatchLedger(ctx, receipt, proof)
	if err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	if !receipt.validExportVersion() {
		return MySQLScyllaProjectReceipt{}, errMySQLRunImportInvalid
	}
	manifest, nativeDigest, err := target.digestNative(ctx, receipt, proof)
	if err != nil {
		return MySQLScyllaProjectReceipt{}, fmt.Errorf("verify the staged native ScyllaDB Run projection: %w", err)
	}
	receipt.NativeSHA256 = nativeDigest
	if err := target.checkOffline(ctx); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	if err := checkSource(ctx); err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	receipt.CompletedAt = time.Now().UTC()
	return target.publish(ctx, receipt, manifest)
}

func (target *mySQLScyllaTarget) checkClaim(ctx context.Context, intent MySQLScyllaProjectMigration) (bool, error) {
	var raw []byte
	query := "SELECT intent FROM " + qualifiedTable(target.candidate.Administrator.Keyspace, mySQLStageClaimTable) + " WHERE scope=?"
	err := target.runs.query(ctx, query, mySQLStageScope).Consistency(gocql.LocalSerial).Scan(&raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return false, nil
	}
	var stored MySQLScyllaProjectMigration
	if err != nil || json.Unmarshal(raw, &stored) != nil || stored != intent {
		return false, errMySQLStageConflict
	}
	return true, nil
}

func (target *mySQLScyllaTarget) prepareClaim(ctx context.Context, intent MySQLScyllaProjectMigration) error {
	if !target.write {
		return errors.New("ScyllaDB import claim requires the dedicated staging role")
	}
	found, err := target.checkClaim(ctx, intent)
	if err != nil || found {
		return err
	}
	existing, err := target.runs.ListExecutionRunHeaders(ctx, nil, 0)
	if err != nil || len(existing) != 0 {
		return errors.New("ScyllaDB import requires a candidate without published execution runs")
	}
	payload, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	query := "INSERT INTO " + qualifiedTable(target.candidate.Administrator.Keyspace, mySQLStageClaimTable) +
		" (scope,intent) VALUES (?,?) IF NOT EXISTS"
	return target.insertExact(ctx, query, func(ctx context.Context) (bool, error) {
		return target.checkClaim(ctx, intent)
	}, mySQLStageScope, payload)
}

// An unacknowledged LWT is only resolved by serial readback of the exact
// intended value. A new invocation may safely retry with the same claim.
func (target *mySQLScyllaTarget) insertExact(ctx context.Context, query string,
	read func(context.Context) (bool, error), args ...any,
) error {
	if applied, err := target.runs.cas(ctx, query, args...); err == nil && applied {
		return nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	exact, err := read(proof)
	if err == nil && exact {
		return nil
	}
	return errors.Join(errMySQLStageConflict, err)
}

func (target *mySQLScyllaTarget) publish(ctx context.Context, receipt MySQLScyllaProjectReceipt,
	manifest map[string]string,
) (MySQLScyllaProjectReceipt, error) {
	intent := receipt.MySQLScyllaProjectMigration
	encoded, err := json.Marshal(receipt)
	if err != nil {
		return MySQLScyllaProjectReceipt{}, err
	}
	dispatches, err := json.Marshal(manifest)
	if err != nil || len(dispatches) > maxRunGraphBytes {
		return MySQLScyllaProjectReceipt{}, errMySQLRunImportInvalid
	}
	query := "INSERT INTO " + target.runs.mySQLRunPublications +
		" (project_id,batch_id,source_identity_sha256,source_sha256,dispatch_manifest,receipt) VALUES (?,?,?,?,?,?) IF NOT EXISTS"
	applied, err := target.runs.cas(ctx, query, intent.ProjectID, intent.batchUUID(), intent.SourceIdentitySHA256,
		intent.SourceSHA256, dispatches, encoded)
	if applied && err == nil {
		return receipt, nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
	defer stop()
	prior, verifyErr := target.verifyPublished(proof, intent)
	if verifyErr == nil && prior.Kind != "" {
		return prior, nil
	}
	return MySQLScyllaProjectReceipt{}, errors.Join(ErrRunCommitUnknown, verifyErr)
}

// readPublishedProof verifies the publication, claim and immutable export
// evidence independently of the runtime's mutable business tables.
func (target *mySQLScyllaTarget) readPublishedProof(ctx context.Context, intent MySQLScyllaProjectMigration) (
	MySQLScyllaProjectReceipt, []executionstorage.MySQLMongoProofRow, []byte, error,
) {
	var raw, storedManifest []byte
	var batch gocql.UUID
	var sourceIdentity, sourceDigest string
	query := "SELECT batch_id,source_identity_sha256,source_sha256,dispatch_manifest,receipt FROM " + target.runs.mySQLRunPublications +
		" WHERE project_id=?"
	err := target.runs.query(ctx, query, intent.ProjectID).Consistency(gocql.LocalSerial).
		Scan(&batch, &sourceIdentity, &sourceDigest, &storedManifest, &raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return MySQLScyllaProjectReceipt{}, nil, nil, nil
	}
	var receipt MySQLScyllaProjectReceipt
	if err != nil || batch != intent.batchUUID() || sourceIdentity != intent.SourceIdentitySHA256 || sourceDigest != intent.SourceSHA256 ||
		len(raw) > maxRunGraphBytes || len(storedManifest) > maxRunGraphBytes || json.Unmarshal(raw, &receipt) != nil ||
		receipt.Kind != mySQLScyllaStageKind || !receipt.validExportVersion() || receipt.MySQLScyllaProjectMigration != intent ||
		receipt.TargetWriteAuthorized || receipt.CompletedAt.IsZero() ||
		!validMySQLHistorySHA256(receipt.NativeSHA256) || receipt.ProofRowCount <= 0 || receipt.ProofRowCount > mySQLStageMaxRows {
		return MySQLScyllaProjectReceipt{}, nil, nil, errMySQLStageConflict
	}
	claimed, err := target.checkClaim(ctx, intent)
	if err != nil || !claimed {
		return MySQLScyllaProjectReceipt{}, nil, nil, errMySQLStageConflict
	}
	proof, err := target.readProofRows(ctx, batch, receipt.ProofRowCount)
	if err != nil {
		return MySQLScyllaProjectReceipt{}, nil, nil, err
	}
	proofSHA, err := executionstorage.HashMySQLMongoProjectRowsForVersion(receipt.Version, proof)
	if err != nil || proofSHA != intent.SourceSHA256 {
		return MySQLScyllaProjectReceipt{}, nil, nil, errors.New("ScyllaDB MySQL source proof changed after staging")
	}
	if err := receipt.verifyReportHistory(proof); err != nil {
		return MySQLScyllaProjectReceipt{}, nil, nil, err
	}
	return receipt, proof, storedManifest, nil
}

func (target *mySQLScyllaTarget) verifyPublished(ctx context.Context, intent MySQLScyllaProjectMigration) (MySQLScyllaProjectReceipt, error) {
	receipt, _, err := target.verifyPublishedWithProof(ctx, intent)
	return receipt, err
}

func (target *mySQLScyllaTarget) verifyPublishedWithProof(ctx context.Context, intent MySQLScyllaProjectMigration) (
	MySQLScyllaProjectReceipt, []executionstorage.MySQLMongoProofRow, error,
) {
	receipt, proof, storedManifest, err := target.readPublishedProof(ctx, intent)
	if err != nil || receipt.Kind == "" {
		return receipt, nil, err
	}
	if err := target.verifyAnchors(ctx, intent.ProjectID, proof); err != nil {
		return MySQLScyllaProjectReceipt{}, nil, err
	}
	if err := target.verifyStageIssueDispatch(ctx, receipt, proof); err != nil {
		return MySQLScyllaProjectReceipt{}, nil, err
	}
	manifest, nativeDigest, err := target.digestNative(ctx, receipt, proof)
	if err != nil {
		return MySQLScyllaProjectReceipt{}, nil, err
	}
	expected, err := json.Marshal(manifest)
	if err != nil || !bytes.Equal(expected, storedManifest) || nativeDigest != receipt.NativeSHA256 {
		return MySQLScyllaProjectReceipt{}, nil, errors.New("ScyllaDB native import history changed after staging")
	}
	if err := target.checkOffline(ctx); err != nil {
		return MySQLScyllaProjectReceipt{}, nil, err
	}
	return receipt, proof, nil
}

func (target *mySQLScyllaTarget) writeProjection(ctx context.Context, projection mySQLStageProjection) error {
	for _, command := range projection.commands {
		if err := target.stageCommand(ctx, command); err != nil {
			return err
		}
		if command.mySQLOrigin.OriginalRunID != "" {
			if err := target.stageAlias(ctx, command); err != nil {
				return err
			}
		}
		if err := target.runs.stageRunIndex(ctx, command); err != nil {
			return err
		}
	}
	for _, item := range projection.artifacts {
		if err := target.stageArtifact(ctx, item.RunID, item); err != nil {
			return err
		}
	}
	return nil
}

func (target *mySQLScyllaTarget) stageCommand(ctx context.Context, command runCommand) error {
	origin, err := json.Marshal(command.mySQLOrigin)
	if err != nil {
		return err
	}
	var payload, header []byte
	if command.state == commandActive {
		payload, err = encodeRunGraphProjection(command.run, true)
		if err != nil {
			return err
		}
		header, err = encodeRunHeader(command.run)
		if err != nil {
			return err
		}
	}
	query := "INSERT INTO " + target.runs.table + " (command_id,project_id,dispatch_key,fingerprint,command_state,command_version," +
		"operation_id,run_status,lease_generation,run_payload,run_header,mysql_dispatch_origin) VALUES (?,?,?,?,?,?,?,?,?,?,?,?) IF NOT EXISTS"
	if err := target.insertExact(ctx, query, func(ctx context.Context) (bool, error) {
		stored, err := target.runs.readCommand(ctx, command.address)
		if err != nil {
			return false, err
		}
		return stored.mySQLOrigin != nil && mySQLDispatchIdentityDigest(stored) == mySQLDispatchIdentityDigest(command), nil
	}, command.address, command.projectID, command.key, command.fingerprint, command.state, command.version,
		command.operation, command.run.Status, int64(command.run.Generation), payload, header, origin); err != nil {
		return err
	}
	actualGraph, actualHeader, err := target.readGraphBytes(ctx, command.address)
	if err != nil || !bytes.Equal(payload, actualGraph) || !bytes.Equal(header, actualHeader) {
		return errors.New("ScyllaDB retained MySQL graph or header differs from the staged projection")
	}
	return nil
}

func (target *mySQLScyllaTarget) readGraphBytes(ctx context.Context, address string) (graph, header []byte, err error) {
	query := "SELECT run_payload,run_header FROM " + target.runs.table + " WHERE command_id=?"
	err = target.runs.query(ctx, query, address).Consistency(gocql.LocalSerial).Scan(&graph, &header)
	if err != nil {
		err = catalogFailure(ctx, "could not read back ScyllaDB MySQL graph")
	}
	return
}

func (target *mySQLScyllaTarget) stageAlias(ctx context.Context, command runCommand) error {
	origin := command.mySQLOrigin
	query := "INSERT INTO " + target.runs.mySQLRunAliases + " (run_id,command_id,batch_id,operation_id) VALUES (?,?,?,?) IF NOT EXISTS"
	return target.insertExact(ctx, query, func(ctx context.Context) (bool, error) {
		alias, err := target.runs.readMySQLRunAlias(ctx, origin.OriginalRunID)
		return alias.matches(command, origin.OriginalRunID), err
	}, origin.OriginalRunID, command.address, origin.BatchID, command.operation)
}
