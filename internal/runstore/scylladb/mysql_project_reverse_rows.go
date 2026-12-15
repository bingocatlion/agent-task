// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"agentflow/internal/executionstorage"
)

const scyllaMySQLReverseFormat = executionstorage.ScyllaMySQLReverseDigestFormat
const scyllaReverseMaxNativeBytes = 256 << 20

type ScyllaMySQLReversePlan struct {
	Kind                        string         `json:"kind"`
	Version                     int            `json:"version"`
	Format                      string         `json:"format"`
	Keyspace                    string         `json:"keyspace"`
	CatalogVersion              int            `json:"catalogVersion"`
	ProjectID                   string         `json:"projectId"`
	ForwardBatchID              string         `json:"forwardBatchId"`
	OriginalMySQLIdentitySHA256 string         `json:"originalMySqlIdentitySha256"`
	OriginalMySQLSHA256         string         `json:"originalMySqlSha256"`
	AuthorizationSHA256         string         `json:"authorizationSha256"`
	FenceSHA256                 string         `json:"fenceSha256"`
	NativeSnapshotSHA256        string         `json:"nativeSnapshotSha256"`
	NativeEvidenceSHA256        string         `json:"nativeEvidenceSha256"`
	OriginalRunID               string         `json:"originalRunId"`
	NewRunIDs                   []string       `json:"newRunIds"`
	SourceSHA256                string         `json:"sourceSha256"`
	MySQLRows                   map[string]int `json:"mysqlRows"`
	RequiredNativeRows          map[string]int `json:"requiredNativeRows"`
	ProjectedDateTimeCells      map[string]int `json:"projectedDateTimeCells"`
	RequiredMySQLTextWidths     map[string]int `json:"requiredMySqlTextWidths"`
	ObservedIdentityWidths      map[string]int `json:"observedIdentityWidths"`
	GeneratedIdentityWidths     map[string]int `json:"generatedIdentityWidths"`
	RequiredMySQLDateTimeScale  int            `json:"requiredMySqlDateTimeScale"`
	RequiresReconciliation      bool           `json:"requiresReconciliation"`
}

// ScyllaMySQLReverseRows couples a typed MySQL history projection with the
// full native wire evidence. It is an export, with no standalone MySQL import
// contract. The two sections must remain together so later reconciliation can
// preserve Runner authority, operation history and nanosecond values.
// Native rows can contain sensitive execution and account data.
type ScyllaMySQLReverseRows struct {
	Plan           ScyllaMySQLReversePlan
	MySQLRows      []executionstorage.MySQLReverseStageRow
	RequiredNative []ScyllaMySQLReverseNativeRow
}

type ScyllaMySQLReverseNativeRow executionstorage.ScyllaMySQLNativeRow

type scyllaReverseRowCapture func(string, []string, []reverseSourceCell) error

func (row ScyllaMySQLReverseNativeRow) cell(column string) []byte {
	if i := slices.Index(row.Columns, `"`+column+`"`); i >= 0 {
		return row.Cells[i]
	}
	return nil
}

func (row ScyllaMySQLReverseNativeRow) text(column string) string { return string(row.cell(column)) }

func (row ScyllaMySQLReverseNativeRow) number(column string) int64 {
	switch raw := row.cell(column); len(raw) {
	case 8:
		return int64(binary.BigEndian.Uint64(raw))
	case 4:
		return int64(int32(binary.BigEndian.Uint32(raw)))
	default:
		return -1
	}
}

type scyllaReverseArchive struct {
	byTable map[string][]ScyllaMySQLReverseNativeRow
	bytes   int
}

func (archive *scyllaReverseArchive) capture(table string, columns []string, cells []reverseSourceCell) error {
	if !scyllaReverseSupportedTable(table) {
		return fmt.Errorf("ScyllaDB reverse history has unsupported records in %s", table)
	}
	values := make([][]byte, len(cells))
	for i, cell := range cells {
		if len(cell.data) > scyllaReverseMaxNativeBytes-archive.bytes {
			return errors.New("ScyllaDB reverse native evidence exceeds its bounded export size")
		}
		archive.bytes += len(cell.data)
		values[i] = slices.Clone(cell.data)
	}
	archive.byTable[table] = append(archive.byTable[table], ScyllaMySQLReverseNativeRow{Table: table, Columns: columns, Cells: values})
	return nil
}

func scyllaReverseSupportedTable(table string) bool {
	switch table {
	case catalogHistoryTable, mySQLHandoffTable, mySQLStageClaimTable, mySQLStageRowsTable, mySQLRunPublicationTable,
		mySQLRunAliasTable, accountsTable, projectTable, workflowTable, issueContentTable, runCommandTable,
		runIndexTable, runIndexBucketsTable, artifactBlobTable, artifactChunkTable, fixedAdmissionQueueTable,
		runnerRegistryTable, runnerSessionTable, runnerByScopeTable, taskAuthorityTable, taskQueueTable,
		taskByRunTable, taskCatalogTable, taskActiveTable:
		return true
	default:
		return false
	}
}

func (archive scyllaReverseArchive) ordered() ([]ScyllaMySQLReverseNativeRow, map[string]int) {
	counts := make(map[string]int, len(archive.byTable))
	var all []ScyllaMySQLReverseNativeRow
	for table, rows := range archive.byTable {
		counts[table] = len(rows)
		all = append(all, rows...)
	}
	sort.Slice(all, func(i, j int) bool {
		if first := strings.Compare(all[i].Table, all[j].Table); first != 0 {
			return first < 0
		}
		return slices.CompareFunc(all[i].Cells, all[j].Cells, func(a, b []byte) int {
			if a == nil && b != nil {
				return -1
			}
			if a != nil && b == nil {
				return 1
			}
			return bytes.Compare(a, b)
		}) < 0
	})
	return all, counts
}

func reverseGeneratedWidths(rework bool) map[string]int {
	widths := make(map[string]int)
	runWidth := len(runIDPrefix) + commandDigest.EncodedLen(sha256.Size)
	for _, field := range []string{"runs.id", "run_dispatch_keys.run_id", "run_nodes.run_id", "run_events.run_id",
		"run_logs.run_id", "run_telemetry.run_id", "run_artifacts.run_id", "run_artifact_blobs.run_id", "run_artifact_blob_chunks.run_id"} {
		widths[field] = runWidth
	}
	digestWidth := sha256.Size * 2
	// Runner output uses the bare digest. A native approval prefixes its
	// digest before both the blob key and the public artifact ID are made.
	blobWidth := len(fixedNativeApprovalBlobPrefix) + digestWidth
	widths["run_artifacts.id"] = len("artifact-sc-") + blobWidth
	widths["run_artifacts.blob_id"] = blobWidth
	widths["run_artifact_blobs.id"] = blobWidth
	widths["run_artifact_blob_chunks.blob_id"] = blobWidth
	widths["run_events.event_id"] = len("node.succeeded:"+fixedNativeScriptTaskPrefix) + digestWidth
	widths["runner_tasks.id"] = len(fixedNativeCleanupTaskPrefix) + digestWidth
	if rework {
		widths["runner_tasks.id"] = max(widths["runner_tasks.id"], len(fixedNativeReworkTaskPrefix)+digestWidth)
		widths["run_events.event_id"] = max(widths["run_events.event_id"], len("node.succeeded:"+fixedNativeReworkTaskPrefix)+digestWidth)
	}
	widths["runner_task_events.task_id"] = widths["runner_tasks.id"]
	return widths
}

func PlanScyllaMySQLReverse(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, fenceSHA256 string,
) (ScyllaMySQLReversePlan, error) {
	result, err := readScyllaMySQLReverseRows(ctx, candidate, readerPassword, mysql, intent, authorization, fenceSHA256)
	return result.Plan, err
}

func ReadScyllaMySQLReverseRows(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, fenceSHA256, sourceSHA256 string,
) (ScyllaMySQLReverseRows, error) {
	if !validMySQLHistorySHA256(sourceSHA256) {
		return ScyllaMySQLReverseRows{}, errors.New("ScyllaDB reverse rows require the exact source SHA-256 from the reverse plan")
	}
	result, err := readScyllaMySQLReverseRows(ctx, candidate, readerPassword, mysql, intent, authorization, fenceSHA256)
	if err != nil {
		return ScyllaMySQLReverseRows{}, err
	}
	if result.Plan.SourceSHA256 != sourceSHA256 {
		return ScyllaMySQLReverseRows{}, errors.New("ScyllaDB reverse typed rows and required native evidence differ from the supplied source SHA-256")
	}
	return result, nil
}

func readScyllaMySQLReverseRows(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, fenceSHA256 string,
) (ScyllaMySQLReverseRows, error) {
	var result ScyllaMySQLReverseRows
	err := withScyllaMySQLReverseRows(ctx, candidate, readerPassword, mysql, intent, authorization, fenceSHA256,
		func(_ string, input ScyllaMySQLReverseRows, recheck func(context.Context) error) error {
			result = input
			return recheck(ctx)
		})
	if err != nil {
		return ScyllaMySQLReverseRows{}, err
	}
	return result, nil
}

func withScyllaMySQLReverseRows(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, fenceSHA256 string,
	consume func(string, ScyllaMySQLReverseRows, func(context.Context) error) error,
) error {
	if err := intent.validateCandidate(candidate); err != nil {
		return err
	}
	if mysql == nil || !validMySQLHistorySHA256(authorization) || !validMySQLHistorySHA256(fenceSHA256) {
		return errors.New("ScyllaDB reverse export requires original frozen MySQL and exact authorization and fence receipts")
	}
	target, err := openMySQLScyllaHandoff(ctx, candidate, readerPassword, intent.Stage.TargetIdentitySHA256)
	if err != nil {
		return err
	}
	defer target.close()
	target.handoff = &mySQLScyllaHandoffRoles{runtime: intent.RuntimeRole, retiredRuntime: true}
	return target.withReverseRows(ctx, mysql, intent, authorization, fenceSHA256, consume)
}

func (target *mySQLScyllaTarget) withReverseRows(ctx context.Context, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, fenceSHA256 string,
	consume func(string, ScyllaMySQLReverseRows, func(context.Context) error) error,
) error {
	return executionstorage.WithMySQLMongoReverseBaselineIdentity(ctx, mysql, intent.sourceBinding(),
		func(uuid string, original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow, checkSource func(context.Context) error) error {
			fence, err := target.sealOrVerifyReverseSource(ctx, intent, authorization, fenceSHA256, false, checkSource)
			if err != nil {
				return err
			}
			result, err := target.collectScyllaReverseRows(ctx, fence, fenceSHA256, original, baseline)
			if err != nil {
				return err
			}
			return consume(uuid, result, func(ctx context.Context) error {
				_, err := target.sealOrVerifyReverseSource(ctx, intent, authorization, fenceSHA256, false, checkSource)
				return err
			})
		})
}

func (target *mySQLScyllaTarget) collectScyllaReverseRows(ctx context.Context, fence MySQLScyllaReverseSourceReceipt, fenceSHA256 string,
	original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
) (ScyllaMySQLReverseRows, error) {
	var zero ScyllaMySQLReverseRows
	stage, proof, saved, err := target.checkStageReceipt(ctx, fence.Handoff)
	if err != nil {
		return zero, err
	}
	if stage.OriginalRunID != original.Plan.OriginalRunID || !slices.EqualFunc(proof, original.ProofRows, func(a, b executionstorage.MySQLMongoProofRow) bool {
		return a.Kind == b.Kind && a.ID == b.ID && bytes.Equal(a.Encoded, b.Encoded)
	}) {
		return zero, errors.New("ScyllaDB reverse export could not prove the exact original MySQL history")
	}
	if err := target.verifyAnchors(ctx, fence.Handoff.Stage.ProjectID, proof); err != nil {
		return zero, err
	}
	manifest, native, err := target.digestNative(ctx, stage, proof)
	if err != nil || native != stage.NativeSHA256 {
		return zero, errors.New("ScyllaDB reverse export found altered imported history")
	}
	expected, err := json.Marshal(manifest)
	if err != nil || !bytes.Equal(expected, saved) {
		return zero, errors.New("ScyllaDB reverse export found altered imported dispatch identities")
	}
	tables, err := reverseSourceTables()
	if err != nil {
		return zero, err
	}
	archive := scyllaReverseArchive{byTable: make(map[string][]ScyllaMySQLReverseNativeRow)}
	scan, err := target.digestReverseSnapshot(ctx, tables, archive.capture)
	if err != nil {
		return zero, err
	}
	if scan.digest != fence.NativeSnapshotSHA256 || scan.rows != fence.Rows {
		return zero, errors.New("ScyllaDB reverse export input changed from the sealed native source")
	}
	codec := newScyllaReverseCodec(target, original, archive, baseline)
	if err := codec.collect(ctx, manifest); err != nil {
		return zero, err
	}
	archiveRows, archiveCounts := archive.ordered()
	plan := ScyllaMySQLReversePlan{Kind: "scylladb-mysql-reverse-plan", Format: scyllaMySQLReverseFormat, Version: 1,
		Keyspace: fence.Keyspace, CatalogVersion: fence.CatalogVersion, ProjectID: stage.ProjectID, ForwardBatchID: stage.BatchID,
		OriginalMySQLIdentitySHA256: stage.SourceIdentitySHA256, OriginalMySQLSHA256: stage.SourceSHA256,
		AuthorizationSHA256: fence.AuthorizationSHA256, FenceSHA256: fenceSHA256, NativeSnapshotSHA256: fence.NativeSnapshotSHA256,
		OriginalRunID: stage.OriginalRunID, NewRunIDs: codec.runIDs, RequiredNativeRows: archiveCounts, ProjectedDateTimeCells: codec.projection, RequiredMySQLTextWidths: codec.widening,
		ObservedIdentityWidths: codec.widths, GeneratedIdentityWidths: reverseGeneratedWidths(codec.hasRework), RequiredMySQLDateTimeScale: 6,
		RequiresReconciliation: true}
	plan.NativeEvidenceSHA256, err = executionstorage.HashScyllaMySQLNativeRows(scyllaReverseNativeInput(archiveRows))
	if err != nil {
		return zero, err
	}
	sourceProof := intentCandidateSourceProof(fence.Handoff, plan.Keyspace, plan.AuthorizationSHA256, fenceSHA256, "", plan.NativeEvidenceSHA256)
	plan.SourceSHA256, plan.MySQLRows, codec.rows, err = executionstorage.BindMySQLReverseStageRows(sourceProof.DigestBinding(plan.NativeSnapshotSHA256), codec.rows)
	if err != nil {
		return zero, err
	}
	return ScyllaMySQLReverseRows{Plan: plan, MySQLRows: codec.rows, RequiredNative: archiveRows}, nil
}
