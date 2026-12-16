// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const scyllaRuntimeRestorePreparedKind = "sql065-restore-prepared"

type scyllaRuntimeRestorePreparation struct {
	Version               int                                       `json:"version"`
	Binding               executionstorage.ScyllaMySQLReturnBinding `json:"binding"`
	AuthoritySHA256       string                                    `json:"authoritySha256"`
	AuditSHA256           string                                    `json:"auditSha256"`
	SourceBindingSHA256   string                                    `json:"sourceBindingSha256"`
	PlanSHA256            string                                    `json:"planSha256"`
	NativeBaselineSHA256  string                                    `json:"nativeBaselineSha256"`
	NativeRowsSHA256      string                                    `json:"nativeRowsSha256"`
	ArchivedHistorySHA256 string                                    `json:"archivedHistorySha256,omitempty"`
	Restorer              string                                    `json:"restorer"`
}

type scyllaRuntimeRestoreJournal struct {
	project string
	batch   gocql.UUID
	body    []byte
	sha     string
}

func newScyllaRuntimeRestoreJournal(plan MySQLScyllaRuntimeRestorePlan, restorer string) (scyllaRuntimeRestoreJournal, error) {
	var zero scyllaRuntimeRestoreJournal
	proof := plan.Binding.Source
	migration := MySQLScyllaProjectMigration{BatchID: plan.BatchID, ProjectID: proof.ProjectID,
		SourceIdentitySHA256: plan.Binding.CandidateIdentitySHA256, SourceSHA256: plan.CandidateRowsSHA256,
		TargetIdentitySHA256: proof.ScyllaCandidateSHA256}
	if migration.Validate() != nil || !mySQLStageRolePattern.MatchString(restorer) {
		return zero, errScyllaRuntimeRestorePlan
	}
	body, err := json.Marshal(scyllaRuntimeRestorePreparation{Version: 1, Binding: plan.Binding,
		AuthoritySHA256: plan.AuthoritySHA256, AuditSHA256: plan.AuditSHA256, SourceBindingSHA256: plan.SourceBindingSHA256,
		PlanSHA256: plan.PlanSHA256, NativeBaselineSHA256: plan.NativeBaselineSHA256, NativeRowsSHA256: plan.NativeRowsSHA256,
		ArchivedHistorySHA256: plan.ArchivedHistorySHA256, Restorer: restorer})
	if err != nil {
		return zero, err
	}
	return scyllaRuntimeRestoreJournal{project: proof.ProjectID, batch: migration.batchUUID(), body: body, sha: artifactDigest(body)}, nil
}

func (journal scyllaRuntimeRestoreJournal) prepare(ctx context.Context, target *mySQLScyllaTarget) error {
	return target.stageRow(ctx, journal.batch, scyllaRuntimeRestorePreparedKind, 0, journal.project, journal.body)
}

// scan accepts only the exact approved preparation record. Every other
// physical row still goes through the independently authenticated union scan.
func (journal scyllaRuntimeRestoreJournal) scan(ctx context.Context, inventory *scyllaRuntimeRestoreNativeInventory,
	auditor *mySQLScyllaTarget, plan MySQLScyllaRuntimeRestorePlan, requirePrepared bool, capture scyllaReverseRowCapture,
) (map[string]gocql.UUID, error) {
	return journal.scanPublication(ctx, inventory, auditor, plan, requirePrepared, nil, false, capture)
}

func (journal scyllaRuntimeRestoreJournal) scanPublication(ctx context.Context, inventory *scyllaRuntimeRestoreNativeInventory,
	auditor *mySQLScyllaTarget, plan MySQLScyllaRuntimeRestorePlan, requirePrepared bool, publication *MySQLScyllaRuntimeRestorePublication,
	requirePublished bool, capture scyllaReverseRowCapture,
) (map[string]gocql.UUID, error) {
	prepared, published := false, false
	physical, err := inventory.scanRuntimeNativeRows(ctx, auditor, plan, func(table string, columns []string, cells []reverseSourceCell) error {
		if table != mySQLStageRowsTable {
			return capture(table, columns, cells)
		}
		row := ScyllaMySQLReverseNativeRow{Table: table, Columns: columns, Cells: make([][]byte, len(cells))}
		for index, cell := range cells {
			row.Cells[index] = cell.data
		}
		found, err := journal.match(row)
		if err != nil || found && prepared {
			return errors.New("SQL 065 native restore found a conflicting preparation record")
		}
		if found {
			prepared = true
			return nil
		}
		if publication != nil {
			found, err := publication.match(row)
			if err != nil || found && published {
				return errors.New("SQL 065 native restore found a conflicting publication record")
			}
			if found {
				published = true
				return nil
			}
		}
		return capture(table, columns, cells)
	})
	if err != nil {
		return nil, err
	}
	if requirePrepared && !prepared {
		return nil, errors.New("SQL 065 native readback is missing the approved historical restore preparation")
	}
	if requirePublished && !published {
		return nil, errors.New("SQL 065 native readback is missing the approved historical publication")
	}
	return physical, nil
}

func (journal scyllaRuntimeRestoreJournal) match(row ScyllaMySQLReverseNativeRow) (bool, error) {
	if row.Table != mySQLStageRowsTable || row.text("kind") != scyllaRuntimeRestorePreparedKind {
		return false, nil
	}
	if !bytes.Equal(row.cell("batch_id"), journal.batch[:]) || len(row.cell("position")) != 8 || row.number("position") != 0 ||
		row.text("source_id") != journal.project || row.text("digest") != journal.sha || !bytes.Equal(row.cell("data"), journal.body) {
		return false, errScyllaRuntimeRestorePlan
	}
	return true, nil
}
