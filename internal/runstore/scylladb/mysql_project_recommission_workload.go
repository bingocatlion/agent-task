// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/executionstorage"
)

// MySQLScyllaRecommissionWorkload identifies one independently staged fixed
// Runner dispatch whose queued or settled evidence may extend the sealed data.
type MySQLScyllaRecommissionWorkload struct {
	RunID       string
	Fingerprint string
}

func (workload MySQLScyllaRecommissionWorkload) Validate() error {
	if _, err := commandAddress(workload.RunID); err != nil || !validMySQLHistorySHA256(workload.Fingerprint) {
		return errors.New("ScyllaDB recommissioned Worker workload requires the exact native Run ID and dispatch fingerprint")
	}
	return nil
}

type scyllaRecommissionWorkloadRows struct {
	byTable     map[string][]ScyllaMySQLReverseNativeRow
	headBefore  *ScyllaMySQLReverseNativeRow
	headAfter   *ScyllaMySQLReverseNativeRow
	runnerAfter *ScyllaMySQLReverseNativeRow
	added       int
}

func (target *mySQLScyllaTarget) scanWorkerActivationHistory(ctx context.Context, project string,
	baseline *scyllaRecommissionBaseline, workload *MySQLScyllaRecommissionWorkload,
) (reverseSourceSnapshot, error) {
	var zero reverseSourceSnapshot
	scan := baseline.scan()
	delta := scyllaRecommissionWorkloadRows{byTable: make(map[string][]ScyllaMySQLReverseNativeRow)}
	snapshot, err := target.digestReverseSnapshotForFormat(ctx, catalogMySQLIssueDispatchVersion,
		executionstorage.ScyllaMySQLReverseNativeIssueFormat, baseline.tables, func(table string, columns []string, cells []reverseSourceCell) error {
			if workload == nil {
				known, err := scan.match(table, columns, cells)
				if err == nil && !known {
					return errors.New("ScyllaDB Worker activation found an unexpected native row before first startup")
				}
				return err
			}
			return delta.capture(scan, table, columns, cells)
		})
	if err != nil {
		return zero, err
	}
	if err := scan.finish(); err != nil {
		return zero, err
	}
	if workload != nil {
		command, err := target.validateRecommissionWorkloadRun(ctx, project, *workload, delta, baseline)
		if err != nil {
			return zero, err
		}
		if err := target.validateRecommissionWorkloadIndexes(ctx, command, delta, baseline); err != nil {
			return zero, err
		}
	}
	return snapshot, nil
}

func (delta *scyllaRecommissionWorkloadRows) capture(scan *scyllaRecommissionScan, table string, columns []string, cells []reverseSourceCell) error {
	key, err := scan.baseline.coordinate(table, columns, cells)
	if err != nil {
		return err
	}
	before, existed := scan.baseline.rows[key]
	if existed && table != fixedAdmissionQueueTable && table != runnerRegistryTable {
		_, err := scan.match(table, columns, cells)
		return err
	}
	row := ScyllaMySQLReverseNativeRow{Table: table, Columns: columns, Cells: make([][]byte, len(cells))}
	for i, cell := range cells {
		row.Cells[i] = cell.data
	}
	// A full scan can encounter presence before the Run. Hold the exact
	// changed row for validation against the pinned command, without changing
	// either the archived expectation or the live snapshot digest.
	if existed && table == runnerRegistryTable && !sameRecommissionCells(row, before) {
		if delta.runnerAfter != nil {
			return errors.New("ScyllaDB recommissioned workload changed multiple Runner registrations")
		}
		after := cloneRecommissionRow(row)
		delta.runnerAfter = &after
		_, err := scan.match(table, columns, recommissionCells(before))
		return err
	}
	if existed && table == fixedAdmissionQueueTable && row.number("kind") == fixedAdmissionHeadKind && !sameRecommissionCells(row, before) {
		if delta.headAfter != nil {
			return errors.New("ScyllaDB recommissioned workload changed multiple archived Runner queue heads")
		}
		after := cloneRecommissionRow(row)
		delta.headBefore, delta.headAfter = &before, &after
		_, err := scan.match(table, columns, recommissionCells(before))
		return err
	}
	if _, err := scan.match(table, columns, cells); err != nil || existed {
		return err
	}
	switch table {
	case runCommandTable, runIndexTable, runIndexBucketsTable, fixedAdmissionQueueTable, taskAuthorityTable, taskByRunTable, taskCatalogTable:
	default:
		return errors.New("ScyllaDB recommissioned workload found a row outside its native fixed Runner scope")
	}
	const maximumWorkloadAppend = 32 // One Run, its admissions, tasks and index projections.
	if delta.added >= maximumWorkloadAppend {
		return errors.New("ScyllaDB recommissioned workload exceeds the bounded native history size")
	}
	delta.added++
	delta.byTable[table] = append(delta.byTable[table], cloneRecommissionRow(row))
	return nil
}
