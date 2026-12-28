// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"slices"
)

const scyllaMySQLRetainedExecutionHistoryKind = "scylladb-mysql-retained-execution-history"

var errScyllaMySQLRetainedHistory = errors.New("MySQL target does not match the retained predecessor and materialized execution history")

type ScyllaMySQLRetainedExecutionHistory struct {
	Audit       ScyllaMySQLPostWriteAudit `json:"-"`
	Rows        []MySQLReverseStageRow    `json:"-"`
	Checkpoints bool                      `json:"-"`
}

type ScyllaMySQLRetainedExecutionHistoryReceipt struct {
	Kind                    string         `json:"kind"`
	Version                 int            `json:"version"`
	CandidateIdentitySHA256 string         `json:"candidateIdentitySha256"`
	PredecessorAuditSHA256  string         `json:"predecessorAuditSha256"`
	PredecessorRowsSHA256   string         `json:"predecessorRowsSha256"`
	MaterializationSHA256   string         `json:"materializationSha256"`
	TargetRowsSHA256        string         `json:"targetRowsSha256"`
	PredecessorRows         map[string]int `json:"predecessorRows"`
	TargetRows              map[string]int `json:"targetRows"`
}

func scyllaMySQLRetainedExecutionRelations(checkpoints bool) []mysqlReverseRelation {
	relations := slices.Clone(scyllaMySQLFamilyMaterializationRelations)
	relations = append(relations, mysqlReverseRelationsFor([]reverseManifestRelation{reverseIssueDispatchManifestRelation})...)
	if checkpoints {
		relations = append(relations, scyllaCheckpointRelations...)
	}
	return relations
}

// The source rows and Runner reconciliation have already been independently
// verified under this pinned predecessor transaction. Runner registrations
// and credentials do not belong to the execution history proof.
func readScyllaMySQLRetainedExecutionHistory(ctx context.Context, tx *sql.Tx, audit ScyllaMySQLPostWriteAudit,
	baseline []MySQLReverseStageRow, checkpoints bool,
) (ScyllaMySQLRetainedExecutionHistory, error) {
	result := ScyllaMySQLRetainedExecutionHistory{Audit: audit, Checkpoints: checkpoints}
	relations := scyllaMySQLRetainedExecutionRelations(checkpoints)
	names := make(map[string]bool, len(relations))
	for _, relation := range relations {
		names[relation.name] = true
	}
	bytes := 0
	appendRow := func(row MySQLReverseStageRow) error {
		for _, cell := range row.Values {
			switch value := cell.(type) {
			case string:
				bytes += len(value)
			case []byte:
				bytes += len(value)
			case json.RawMessage:
				bytes += len(value)
			}
		}
		if len(result.Rows) == ScyllaMySQLReverseMaxNativeRows || bytes > ScyllaMySQLFamilyReturnArchiveLimit {
			return errors.New("MySQL retained execution history exceeds its bounded inventory")
		}
		result.Rows = append(result.Rows, row)
		return nil
	}
	for _, row := range baseline {
		if names[row.Table] {
			if err := appendRow(row); err != nil {
				return ScyllaMySQLRetainedExecutionHistory{}, err
			}
		}
	}
	for _, relation := range relations {
		switch relation.name {
		case "runner_tasks", "runner_task_events", ScyllaCheckpointHistory, ScyllaCheckpointChunks, ScyllaCheckpointCurrent:
			if err := visitMySQLReverseBaselineRelation(ctx, tx, relation, appendRow); err != nil {
				return ScyllaMySQLRetainedExecutionHistory{}, err
			}
		}
	}
	return result, nil
}

// VerifyScyllaMySQLRetainedExecutionHistory checks the already-applied cutover
// against a restored copy of the frozen predecessor's historical executions.
// It uses the same source locks and target read-only transaction as SQL 067.
func VerifyScyllaMySQLRetainedExecutionHistory(ctx context.Context, db *sql.DB, intent ScyllaMySQLFamilyReturnStageIntent,
	stageSHA, appliedSHA string, source ScyllaMySQLFamilyReturnSource,
) (ScyllaMySQLRetainedExecutionHistoryReceipt, error) {
	var receipt ScyllaMySQLRetainedExecutionHistoryReceipt
	if source == nil {
		return receipt, errScyllaMySQLRetainedHistory
	}
	var history ScyllaMySQLRetainedExecutionHistory
	err := WithVerifiedScyllaMySQLFamilyMaterialization(ctx, db, intent, stageSHA, appliedSHA, withScyllaMySQLRetainedHistory(source, &history),
		func(ctx context.Context, tx *sql.Tx, applied ScyllaMySQLFamilyMaterializationReceipt, materialized []MySQLReverseStageRow) error {
			var err error
			receipt, err = verifyScyllaMySQLRetainedExecutionRows(ctx, tx, intent.Candidate, appliedSHA, history, materialized, applied.PredecessorSHA256 != "")
			return err
		})
	if err != nil || receipt.Kind == "" {
		return ScyllaMySQLRetainedExecutionHistoryReceipt{}, errors.Join(errScyllaMySQLRetainedHistory, err)
	}
	return receipt, nil
}

func withScyllaMySQLRetainedHistory(source ScyllaMySQLFamilyReturnSource, history *ScyllaMySQLRetainedExecutionHistory) ScyllaMySQLFamilyReturnSource {
	return func(ctx context.Context, use func(ScyllaMySQLFamilyReturnSourceEvidence, func(context.Context) error) error) error {
		return source(ctx, func(evidence ScyllaMySQLFamilyReturnSourceEvidence, recheck func(context.Context) error) error {
			var err error
			*history, err = readBoundScyllaMySQLRetainedHistory(ctx, evidence)
			if err != nil {
				return err
			}
			evidence.ReadRetainedHistory = func(context.Context) (ScyllaMySQLRetainedExecutionHistory, error) { return *history, nil }
			return use(evidence, recheck)
		})
	}
}

func readBoundScyllaMySQLRetainedHistory(ctx context.Context, evidence ScyllaMySQLFamilyReturnSourceEvidence) (ScyllaMySQLRetainedExecutionHistory, error) {
	if evidence.ReadRetainedHistory == nil {
		return ScyllaMySQLRetainedExecutionHistory{}, errScyllaMySQLRetainedHistory
	}
	history, err := evidence.ReadRetainedHistory(ctx)
	if err != nil {
		return ScyllaMySQLRetainedExecutionHistory{}, err
	}
	if history.Audit.Binding.CandidateServerUUID != evidence.ReturnedServerUUID || !migrationDigestPattern.MatchString(history.Audit.AuditSHA256) {
		return ScyllaMySQLRetainedExecutionHistory{}, errScyllaMySQLRetainedHistory
	}
	return history, nil
}

func verifyScyllaMySQLRetainedExecutionRows(ctx context.Context, tx *sql.Tx, candidate MySQLReverseCandidate, appliedSHA string,
	history ScyllaMySQLRetainedExecutionHistory, materialized []MySQLReverseStageRow, protected bool,
) (ScyllaMySQLRetainedExecutionHistoryReceipt, error) {
	var zero ScyllaMySQLRetainedExecutionHistoryReceipt
	relations := scyllaMySQLRetainedExecutionRelations(history.Checkpoints)
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
		return zero, err
	}
	identity := mysqlReverseCandidateIdentity(candidate)
	binding := []string{scyllaMySQLRetainedExecutionHistoryKind, identity, history.Audit.AuditSHA256, appliedSHA}
	prior, priorCounts, _, err := bindMySQLReverseStageRows(relations, binding, history.Rows)
	if err != nil {
		return zero, err
	}
	owned, shared, err := partitionScyllaMySQLRetainedRows(relations, history.Rows, materialized)
	if err != nil {
		return zero, err
	}
	// Earlier SQL 067 receipts own all projected keys. They cannot safely
	// share a predecessor key because rollback would remove the old row.
	if !protected && len(shared) != 0 {
		return zero, errors.New("MySQL materialization has predecessor keys but no protected ownership proof")
	}
	combined, expected, _, err := bindMySQLReverseStageRows(relations, append(binding, prior), slices.Concat(history.Rows, owned))
	if err != nil {
		return zero, err
	}
	observed, counts, err := digestMySQLReverseBoundRows(ctx, tx, relations, append(binding, prior))
	if err != nil || observed != combined || !maps.Equal(counts, expected) {
		return zero, errors.Join(errScyllaMySQLRetainedHistory, err)
	}
	return ScyllaMySQLRetainedExecutionHistoryReceipt{Kind: scyllaMySQLRetainedExecutionHistoryKind, Version: 1,
		CandidateIdentitySHA256: identity, PredecessorAuditSHA256: history.Audit.AuditSHA256, PredecessorRowsSHA256: prior,
		MaterializationSHA256: appliedSHA, TargetRowsSHA256: observed, PredecessorRows: priorCounts, TargetRows: counts}, nil
}
