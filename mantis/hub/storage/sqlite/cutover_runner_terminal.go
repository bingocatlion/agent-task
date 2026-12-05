// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

const cutoverRunnerTerminalKind = "'" + storage.RunnerTerminalReceiptKind + "'"
const cutoverRunnerTerminalPrincipal = "'" + storage.RunnerTerminalReceiptPrincipal + "'"
const cutoverRunnerTerminalAssociation = "d.project=r.project AND d.request_id=r.request_id"

func runnerTerminalCutoverReceiptTable(ctx context.Context, db *sql.DB, tenant string) (storage.CutoverTable, bool, error) {
	rows, err := db.QueryContext(ctx, `SELECT r.principal,r.fingerprint,r.credential_fingerprint,r.body,
		COALESCE(d.task_id,''),COALESCE(d.attempt,0),COALESCE(d.dispatch_key,''),COALESCE(d.run_id,''),COALESCE(d.status,''),
		COALESCE(d.release_pending,0) FROM command_receipts r LEFT JOIN dispatches d ON `+cutoverRunnerTerminalAssociation+
		` WHERE r.kind=`+cutoverRunnerTerminalKind)
	if err != nil {
		return storage.CutoverTable{}, false, err
	}
	defer func() { _ = rows.Close() }()
	var found bool
	for rows.Next() {
		var principal string
		var receipt storage.Receipt
		var d storage.Dispatch
		if err := rows.Scan(&principal, &receipt.Fingerprint, &receipt.CredentialFingerprint, &receipt.Body,
			&d.TaskID, &d.Attempt, &d.Key, &d.RunID, &d.Status, &d.ReleasePending); err != nil {
			return storage.CutoverTable{}, false, err
		}
		if principal != storage.RunnerTerminalReceiptPrincipal {
			return storage.CutoverTable{}, false, errors.New("invalid Runner terminal receipt principal")
		}
		if _, err := storage.RestoreRunnerTerminalReceipt(d, receipt); err != nil {
			return storage.CutoverTable{}, false, err
		}
		found = found || !d.ReleasePending
	}
	if err := rows.Err(); err != nil || !found {
		return storage.CutoverTable{}, false, err
	}
	table := cutoverFilteredCommandReceipts(db, tenant, "runner_terminal_receipts", `kind=`+cutoverRunnerTerminalKind+`
		AND EXISTS(SELECT 1 FROM dispatches d WHERE d.project=command_receipts.project AND d.request_id=command_receipts.request_id
		AND `+settledCutoverDispatch+`)`)
	return table, true, nil
}

func runnerTerminalCutoverProjection(projections []cutoverProjection) []cutoverProjection {
	copy := slices.Clone(projections)
	for i := range copy {
		if copy[i].target == "runner_dispatches" {
			copy[i].columns += " result_evidence_sha256"
			copy[i].query = strings.Replace(copy[i].query, "FROM dispatches WHERE", `,
				(SELECT unhex(r.fingerprint) FROM command_receipts r WHERE r.project=dispatches.project
				AND r.request_id=dispatches.request_id AND r.kind=`+cutoverRunnerTerminalKind+
				` AND r.principal=`+cutoverRunnerTerminalPrincipal+`) FROM dispatches WHERE`, 1)
			break
		}
	}
	return copy
}
